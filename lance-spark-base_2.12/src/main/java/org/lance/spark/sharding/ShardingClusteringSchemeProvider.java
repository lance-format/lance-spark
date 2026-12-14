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
import org.lance.memwal.ShardingField;
import org.lance.memwal.ShardingSpec;
import org.lance.schema.LanceSchema;
import org.lance.spark.clustering.ClusteringDefinition;
import org.lance.spark.clustering.ClusteringScheme;
import org.lance.spark.clustering.ClusteringSchemeProvider;
import org.lance.spark.clustering.FragmentPartitions;
import org.lance.spark.clustering.TableContext;
import org.lance.spark.clustering.WriteKind;
import org.lance.spark.clustering.WriteLayout;
import org.lance.spark.read.ZoneStatsLoader;

import org.apache.spark.sql.connector.expressions.Expression;
import org.apache.spark.sql.connector.expressions.NamedReference;
import org.apache.spark.sql.connector.expressions.SortOrder;
import org.apache.spark.sql.connector.expressions.Transform;
import org.apache.spark.sql.types.StructType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * The built-in provider: the partition key of a table becomes its MemWAL sharding spec. Writes are
 * clustered by the key so that each fragment holds one key, and a scan reports those keys to Spark
 * for storage-partitioned joins.
 */
public final class ShardingClusteringSchemeProvider implements ClusteringSchemeProvider {
  private static final Logger LOG = LoggerFactory.getLogger(ShardingClusteringSchemeProvider.class);

  @Override
  public String name() {
    return "org.lance.spark.sharding";
  }

  @Override
  public ClusteringDefinition define(
      StructType schema, Transform[] partitioning, Map<String, String> properties) {
    return new Definition(SparkLanceShardingUtils.fromSparkTransforms(partitioning));
  }

  @Override
  public Optional<ClusteringScheme> load(TableContext table, Dataset snapshot) {
    ShardingSpec spec = SparkLanceShardingUtils.firstShardingSpec(snapshot);
    return SparkLanceShardingUtils.isEmpty(spec)
        ? Optional.empty()
        : Optional.of(new Scheme(spec, snapshot.getLanceSchema()));
  }

  private static WriteLayout layout(ShardingSpec spec, LanceSchema lanceSchema) {
    List<ShardingField> fields = SparkLanceShardingUtils.fields(spec);
    NamedReference[] clustering =
        fields.stream()
            .map(field -> SparkLanceShardingUtils.toClusteringRef(field, lanceSchema))
            .toArray(NamedReference[]::new);
    SortOrder[] ordering =
        fields.stream()
            .map(field -> SparkLanceShardingUtils.toSortOrder(field, lanceSchema))
            .toArray(SortOrder[]::new);
    return new WriteLayout(clustering, ordering, true, 0L, new ShardingFragmentKeyFunction(spec));
  }

  /** The sharding spec of a statement, which is not on the table yet. */
  private static final class Definition implements ClusteringDefinition {
    private final ShardingSpec spec;

    Definition(ShardingSpec spec) {
      this.spec = spec;
    }

    @Override
    public WriteLayout layoutForWrite(StructType writeSchema, Map<String, String> writeOptions) {
      return layout(spec, null);
    }

    @Override
    public Dataset register(TableContext table, Dataset current) {
      SparkLanceShardingUtils.initializeMemWal(current, spec);
      return current;
    }
  }

  /** The sharding spec of an existing table. */
  private static final class Scheme implements ClusteringScheme {
    private final ShardingSpec spec;
    private final LanceSchema lanceSchema;

    Scheme(ShardingSpec spec, LanceSchema lanceSchema) {
      this.spec = spec;
      this.lanceSchema = lanceSchema;
    }

    @Override
    public Transform[] partitionKeys() {
      return SparkLanceShardingUtils.fields(spec).stream()
          .map(field -> SparkLanceShardingUtils.toSparkTransform(field, lanceSchema))
          .toArray(Transform[]::new);
    }

    /** Appends are clustered by the sharding fields; row-level writes keep their own layout. */
    @Override
    public WriteLayout layoutForWrite(
        StructType writeSchema, WriteKind kind, Map<String, String> writeOptions) {
      return kind == WriteKind.INSERT ? layout(spec, lanceSchema) : null;
    }

    /**
     * Values of the first sharding field that every live fragment holds a single value of, by the
     * zonemap on its column.
     */
    @Override
    public FragmentPartitions fragmentPartitions(Dataset snapshot) {
      List<ShardingField> shardingFields = SparkLanceShardingUtils.fields(spec);
      List<String> columns = new ArrayList<>(shardingFields.size());
      for (ShardingField field : shardingFields) {
        columns.add(SparkLanceShardingUtils.columnName(field, lanceSchema));
      }
      Map<String, List<ZoneStats>> zonemapStats =
          ZoneStatsLoader.load(snapshot, new HashSet<>(columns));
      Set<Integer> liveFragmentIds = new HashSet<>();
      for (int fragmentId : snapshot.getFragmentStatistics().getIds()) {
        liveFragmentIds.add(fragmentId);
      }

      List<FragmentPartitions.Field> fields = new ArrayList<>(shardingFields.size());
      boolean detected = false;
      for (int i = 0; i < shardingFields.size(); i++) {
        ShardingField field = shardingFields.get(i);
        String column = columns.get(i);
        Expression expression = null;
        Map<Integer, Object> values = Collections.emptyMap();
        if (!detected) {
          List<ZoneStats> colStats = zonemapStats.get(column);
          if (colStats == null || colStats.isEmpty()) {
            LOG.warn(
                "Sharding column '{}' (transform={}) has no zonemap stats;"
                    + " sharding detection disabled",
                column,
                field.transform().orElse(null));
          } else {
            Optional<Map<Integer, Object>> detectedValues =
                SparkLanceShardingUtils.detectFragmentValues(
                    field, lanceSchema, colStats, liveFragmentIds);
            if (detectedValues.isPresent()) {
              values = detectedValues.get();
              expression = SparkLanceShardingUtils.toSparkExpression(field, lanceSchema);
              detected = true;
              LOG.info(
                  "Detected Lance sharding field {}('{}') with {} fragments",
                  field.transform().orElse(null),
                  column,
                  values.size());
            }
          }
        }
        fields.add(new FragmentPartitions.Field(column, expression, values));
      }
      return new FragmentPartitions(fields);
    }
  }
}
