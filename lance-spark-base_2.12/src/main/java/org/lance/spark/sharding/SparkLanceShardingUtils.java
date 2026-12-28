/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.lance.spark.sharding;

import org.lance.Dataset;
import org.lance.index.scalar.ZoneStats;
import org.lance.memwal.InitializeMemWalParams;
import org.lance.memwal.MemWalIndexDetails;
import org.lance.memwal.ShardingField;
import org.lance.memwal.ShardingSpec;
import org.lance.schema.LanceField;
import org.lance.schema.LanceSchema;
import org.lance.spark.read.ZoneValues;
import org.lance.spark.utils.BucketHashUtil;

import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.catalyst.expressions.GenericInternalRow;
import org.apache.spark.sql.connector.expressions.BucketTransform;
import org.apache.spark.sql.connector.expressions.Expression;
import org.apache.spark.sql.connector.expressions.Expressions;
import org.apache.spark.sql.connector.expressions.IdentityTransform;
import org.apache.spark.sql.connector.expressions.NamedReference;
import org.apache.spark.sql.connector.expressions.NullOrdering;
import org.apache.spark.sql.connector.expressions.SortDirection;
import org.apache.spark.sql.connector.expressions.SortOrder;
import org.apache.spark.sql.connector.expressions.Transform;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.unsafe.types.UTF8String;
import scala.collection.JavaConverters;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/** Spark-facing helpers for Lance MemWAL sharding specs. */
public final class SparkLanceShardingUtils {
  private static final int DEFAULT_SPEC_ID = 0;

  private SparkLanceShardingUtils() {}

  public static boolean isEmpty(ShardingSpec spec) {
    return spec == null || spec.fields().isEmpty();
  }

  public static ShardingSpec firstShardingSpec(Dataset dataset) {
    Optional<MemWalIndexDetails> details = dataset.memWalIndexDetails();
    if (details.isPresent() && !details.get().shardingSpecs().isEmpty()) {
      return details.get().shardingSpecs().get(0);
    }
    return null;
  }

  public static ShardingSpec fromSparkTransforms(Transform[] transforms) {
    return fromSparkTransforms(transforms, null);
  }

  /**
   * Converts the partition transforms of a create or replace statement to a sharding spec. Every
   * create and replace entry calls this before it commits anything, so more than one key or a
   * transform other than bucket and identity fails the statement before the table is created or its
   * data is replaced.
   */
  public static ShardingSpec fromSparkTransforms(Transform[] transforms, LanceSchema schema) {
    if (transforms == null || transforms.length == 0) {
      return null;
    }
    if (transforms.length > 1) {
      throw new UnsupportedOperationException(
          "Lance MemWAL sharding supports one Spark sharding field, got: " + transforms.length);
    }

    List<ShardingField> fields = new ArrayList<>();
    for (Transform transform : transforms) {
      fields.add(fromSparkTransform(transform, schema));
    }
    return new ShardingSpec(DEFAULT_SPEC_ID, fields);
  }

  public static void initializeMemWal(Dataset dataset, ShardingSpec spec) {
    if (isEmpty(spec) || dataset.memWalIndexDetails().isPresent()) {
      return;
    }

    LanceSchema schema = dataset.getLanceSchema();
    ShardingField field = spec.fields().get(0);
    String transform = field.transform().orElse(null);
    String column = columnName(field, schema);
    InitializeMemWalParams params = new InitializeMemWalParams();
    if ("bucket".equals(transform)) {
      params.withBucketSharding(column, numBuckets(field));
    } else if ("identity".equals(transform)) {
      params.withIdentitySharding(column);
    } else {
      throw new UnsupportedOperationException(
          "Unsupported MemWAL sharding transform: " + transform);
    }
    dataset.initializeMemWal(params);
  }

  public static List<ShardingField> fields(ShardingSpec spec) {
    return isEmpty(spec) ? Collections.emptyList() : spec.fields();
  }

  public static NamedReference toClusteringRef(ShardingField field, LanceSchema schema) {
    return Expressions.column(quotedFieldPath(field, schema));
  }

  public static SortOrder toSortOrder(ShardingField field, LanceSchema schema) {
    return Expressions.sort(
        toClusteringRef(field, schema), SortDirection.ASCENDING, NullOrdering.NULLS_FIRST);
  }

  /** The field as a partition key, in the form {@code PARTITIONED BY} declares it. */
  public static Transform toSparkTransform(ShardingField field, LanceSchema schema) {
    String transform = field.transform().orElse(null);
    if ("bucket".equals(transform)) {
      return Expressions.bucket(numBuckets(field), quotedFieldPath(field, schema));
    } else if ("identity".equals(transform)) {
      return Expressions.identity(quotedFieldPath(field, schema));
    }
    throw new UnsupportedOperationException("Unsupported sharding transform: " + transform);
  }

  public static Expression toSparkExpression(ShardingField field, LanceSchema schema) {
    String transform = field.transform().orElse(null);
    if ("bucket".equals(transform)) {
      return Expressions.bucket(numBuckets(field), quotedFieldPath(field, schema));
    } else if ("identity".equals(transform)) {
      return toClusteringRef(field, schema);
    }
    throw new UnsupportedOperationException("Unsupported sharding transform: " + transform);
  }

  /**
   * Detects a partition key for every live fragment.
   *
   * <p>Only stats for live fragments participate. Every live fragment must be covered and all of
   * its zones must resolve to one key; otherwise the scan cannot safely advertise key-grouped
   * partitioning.
   *
   * <p>Zones are grouped by fragment in one pass, so the cost is linear in the number of zones. A
   * per-fragment scan of the whole zone list costs fragments times zones, which for hundreds of
   * thousands of fragments keeps the driver planning for hours.
   *
   * <p>A bucket key hashes the zonemap value as a value of {@code columnType}, as the bucket
   * function does when Spark shuffles another table to match this one's partitions.
   */
  public static Optional<Map<Integer, Object>> detectFragmentKeys(
      ShardingField field,
      LanceSchema schema,
      DataType columnType,
      List<ZoneStats> zones,
      Set<Integer> liveFragmentIds) {
    return detectFragmentKeys(field, schema, columnType, zones, liveFragmentIds, true);
  }

  /**
   * Like {@link #detectFragmentKeys}, but gives a bucket field's column value, in the form of the
   * zonemap bounds, instead of its bucket.
   */
  public static Optional<Map<Integer, Object>> detectFragmentValues(
      ShardingField field,
      LanceSchema schema,
      List<ZoneStats> zones,
      Set<Integer> liveFragmentIds) {
    return detectFragmentKeys(field, schema, null, zones, liveFragmentIds, false);
  }

  private static Optional<Map<Integer, Object>> detectFragmentKeys(
      ShardingField field,
      LanceSchema schema,
      DataType columnType,
      List<ZoneStats> zones,
      Set<Integer> liveFragmentIds,
      boolean hashBuckets) {
    columnName(field, schema);
    Objects.requireNonNull(liveFragmentIds, "liveFragmentIds");
    if (liveFragmentIds.isEmpty()) {
      return Optional.empty();
    }

    Map<Integer, List<ZoneStats>> zonesByFragment = new HashMap<>();
    for (ZoneStats zone : zones) {
      if (liveFragmentIds.contains(zone.getFragmentId())) {
        zonesByFragment.computeIfAbsent(zone.getFragmentId(), id -> new ArrayList<>()).add(zone);
      }
    }
    if (!zonesByFragment.keySet().equals(liveFragmentIds)) {
      return Optional.empty();
    }

    Map<Integer, Object> result = new HashMap<>();
    for (Map.Entry<Integer, List<ZoneStats>> fragment : zonesByFragment.entrySet()) {
      Optional<Object> key =
          fragmentKeyFromZones(field, schema, columnType, fragment.getValue(), hashBuckets);
      if (!key.isPresent()) {
        return Optional.empty();
      }
      result.put(fragment.getKey(), key.get());
    }
    return Optional.of(result);
  }

  public static InternalRow partitionKeyRow(Object value) {
    Object sparkValue = value instanceof String ? UTF8String.fromString((String) value) : value;
    return new GenericInternalRow(new Object[] {sparkValue});
  }

  public static String columnName(ShardingField field, LanceSchema schema) {
    if (!field.sourceIds().isEmpty()) {
      if (schema == null) {
        throw new IllegalArgumentException(
            "MemWAL sharding field "
                + field.fieldId()
                + " requires Lance schema to resolve source field ids");
      }
      String resolved = columnNameByFieldId(schema.fields(), field.sourceIds().get(0));
      if (resolved != null && !resolved.trim().isEmpty()) {
        return resolved;
      }
      throw new IllegalArgumentException(
          "MemWAL sharding field "
              + field.fieldId()
              + " references missing Lance field id "
              + field.sourceIds().get(0));
    }
    String column = field.parameters().get("column");
    if (column != null && !column.trim().isEmpty()) {
      if (schema != null) {
        LanceField resolved = fieldByColumnName(schema.fields(), column);
        if (resolved == null) {
          throw new IllegalArgumentException("Missing Lance field for sharding column: " + column);
        }
        String canonical = columnNameByFieldId(schema.fields(), resolved.getId());
        if (canonical != null && !canonical.trim().isEmpty()) {
          return canonical;
        }
      }
      return column;
    }
    throw new IllegalArgumentException(
        "MemWAL sharding field " + field.fieldId() + " missing source column");
  }

  private static ShardingField fromSparkTransform(Transform transform, LanceSchema schema) {
    if (transform instanceof BucketTransform) {
      BucketTransform bucketTransform = (BucketTransform) transform;
      int numBuckets = (int) bucketTransform.numBuckets().value();
      if (numBuckets <= 0) {
        throw new IllegalArgumentException(
            "Number of buckets must be positive, got: " + numBuckets);
      }
      List<NamedReference> columns = JavaConverters.seqAsJavaList(bucketTransform.columns());
      if (columns.size() > 1) {
        throw new UnsupportedOperationException(
            "Lance only supports bucketing on a single column, got: " + columns);
      }
      String column = String.join(".", columns.get(0).fieldNames());
      Map<String, String> parameters = new HashMap<>();
      parameters.put("column", column);
      parameters.put("num_buckets", Integer.toString(numBuckets));
      String fieldId = "bucket(" + numBuckets + ", " + column + ")";
      return new ShardingField(
          fieldId, sourceIds(column, schema), "bucket", fieldId, "int32", parameters);
    } else if (transform instanceof IdentityTransform) {
      IdentityTransform identityTransform = (IdentityTransform) transform;
      String column = String.join(".", identityTransform.ref().fieldNames());
      Map<String, String> parameters = new HashMap<>();
      parameters.put("column", column);
      String fieldId = "identity(" + column + ")";
      return new ShardingField(
          fieldId, sourceIds(column, schema), "identity", fieldId, "utf8", parameters);
    }
    throw new UnsupportedOperationException(
        "Unsupported Spark sharding input: "
            + transform.describe()
            + ". Lance supports bucket(N, col) and identity(col).");
  }

  /** The key all of one fragment's zones resolve to, if they resolve to exactly one. */
  private static Optional<Object> fragmentKeyFromZones(
      ShardingField field,
      LanceSchema schema,
      DataType columnType,
      List<ZoneStats> fragmentZones,
      boolean hashBuckets) {
    Comparable<?> value = null;
    for (ZoneStats zone : fragmentZones) {
      Comparable<?> min = zone.getMin();
      Comparable<?> max = zone.getMax();
      // A zone that also holds NULLs holds two keys, whatever its min and max are.
      if (min == null || max == null || !min.equals(max) || zone.getNullCount() > 0) {
        return Optional.empty();
      }
      if (value != null && !value.equals(min)) {
        return Optional.empty();
      }
      value = min;
    }
    if (value == null) {
      return Optional.empty();
    }
    if ("bucket".equals(field.transform().orElse(null))) {
      return Optional.of(
          hashBuckets
              ? BucketHashUtil.computeBucketIdFromValue(
                  ZoneValues.toSpark(value, columnType), numBuckets(field))
              : value);
    }
    if ("identity".equals(field.transform().orElse(null))) {
      return Optional.of(value);
    }
    throw new UnsupportedOperationException(
        "Unsupported sharding transform: " + field.transform().orElse(null));
  }

  private static int numBuckets(ShardingField field) {
    String value = field.parameters().get("num_buckets");
    if (value == null || value.trim().isEmpty()) {
      throw new IllegalArgumentException(
          "MemWAL sharding field " + field.fieldId() + " missing parameter num_buckets");
    }
    return Integer.parseInt(value);
  }

  /**
   * The sharding column as a quoted multipart identifier, so Spark resolves {@code parent.child} to
   * the nested field and a top-level name containing dots or spaces to that single column.
   */
  private static String quotedFieldPath(ShardingField field, LanceSchema schema) {
    List<String> path = fieldPath(field, schema);
    List<String> quoted = new ArrayList<>(path.size());
    for (String name : path) {
      quoted.add("`" + name.replace("`", "``") + "`");
    }
    return String.join(".", quoted);
  }

  private static List<String> fieldPath(ShardingField field, LanceSchema schema) {
    String column = columnName(field, schema);
    if (schema != null) {
      LanceField resolved = fieldByColumnName(schema.fields(), column);
      if (resolved != null) {
        List<String> path = fieldPathById(schema.fields(), resolved.getId());
        if (path != null) {
          return path;
        }
      }
    }
    return Arrays.asList(column.split("\\."));
  }

  private static List<String> fieldPathById(List<LanceField> fields, int fieldId) {
    for (LanceField field : fields) {
      if (field.getId() == fieldId) {
        return new ArrayList<>(Collections.singletonList(field.getName()));
      }
      List<String> childPath = fieldPathById(field.getChildren(), fieldId);
      if (childPath != null) {
        childPath.add(0, field.getName());
        return childPath;
      }
    }
    return null;
  }

  private static List<Integer> sourceIds(String column, LanceSchema schema) {
    if (schema == null) {
      return Collections.emptyList();
    }
    LanceField field = fieldByColumnName(schema.fields(), column);
    if (field == null) {
      throw new IllegalArgumentException("Missing Lance field for sharding column: " + column);
    }
    return Collections.singletonList(field.getId());
  }

  private static LanceField fieldByColumnName(List<LanceField> fields, String column) {
    for (LanceField field : fields) {
      LanceField match = fieldByColumnName(field, column, "");
      if (match != null) {
        return match;
      }
    }
    return null;
  }

  private static LanceField fieldByColumnName(LanceField field, String column, String prefix) {
    String fullName = prefix.isEmpty() ? field.getName() : prefix + "." + field.getName();
    if (fullName.equals(column)) {
      return field;
    }
    for (LanceField child : field.getChildren()) {
      LanceField match = fieldByColumnName(child, column, fullName);
      if (match != null) {
        return match;
      }
    }
    return null;
  }

  private static String columnNameByFieldId(List<LanceField> fields, int fieldId) {
    for (LanceField field : fields) {
      String name = columnNameByFieldId(field, fieldId, "");
      if (name != null) {
        return name;
      }
    }
    return null;
  }

  private static String columnNameByFieldId(LanceField field, int fieldId, String prefix) {
    String fullName = prefix.isEmpty() ? field.getName() : prefix + "." + field.getName();
    if (field.getId() == fieldId) {
      return fullName;
    }
    for (LanceField child : field.getChildren()) {
      String name = columnNameByFieldId(child, fieldId, fullName);
      if (name != null) {
        return name;
      }
    }
    return null;
  }
}
