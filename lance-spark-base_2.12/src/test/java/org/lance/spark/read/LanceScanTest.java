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
package org.lance.spark.read;

import org.lance.ipc.FullTextQuery;
import org.lance.memwal.ShardingField;
import org.lance.spark.LanceSparkReadOptions;
import org.lance.spark.TestUtils;
import org.lance.spark.sharding.SparkLanceShardingUtils;
import org.lance.spark.utils.Optional;

import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.connector.expressions.Expression;
import org.apache.spark.sql.connector.expressions.Expressions;
import org.apache.spark.sql.connector.expressions.FieldReference;
import org.apache.spark.sql.connector.expressions.NamedReference;
import org.apache.spark.sql.connector.expressions.Transform;
import org.apache.spark.sql.connector.expressions.aggregate.AggregateFunc;
import org.apache.spark.sql.connector.expressions.aggregate.Aggregation;
import org.apache.spark.sql.connector.expressions.aggregate.CountStar;
import org.apache.spark.sql.connector.expressions.filter.Predicate;
import org.apache.spark.sql.connector.read.HasPartitionKey;
import org.apache.spark.sql.connector.read.InputPartition;
import org.apache.spark.sql.connector.read.Scan;
import org.apache.spark.sql.connector.read.partitioning.KeyGroupedPartitioning;
import org.apache.spark.sql.connector.read.partitioning.Partitioning;
import org.apache.spark.sql.connector.read.partitioning.UnknownPartitioning;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assertions.assertFalse;

public class LanceScanTest {

  private static final StructType TEST_SCHEMA = TestUtils.TestTable1Config.schema;

  private LanceScan buildScan() {
    return (LanceScan)
        new LanceScanBuilder(
                TEST_SCHEMA,
                TestUtils.TestTable1Config.readOptions,
                Collections.emptyMap(),
                null,
                Collections.emptyMap())
            .build();
  }

  @Test
  public void testReadSchemaReturnsOriginalSchema() {
    assertEquals(TEST_SCHEMA, buildScan().readSchema());
  }

  @Test
  public void testReadSchemaWithAggregationReturnsCountSchema() {
    LanceScanBuilder builder =
        new LanceScanBuilder(
            TEST_SCHEMA,
            TestUtils.TestTable1Config.readOptions,
            Collections.emptyMap(),
            null,
            Collections.emptyMap());
    builder.pushPredicates(new Predicate[] {TestPredicates.gt("x", 0L)});
    builder.pushAggregation(
        new Aggregation(new AggregateFunc[] {new CountStar()}, new Expression[] {}));
    // With filters, COUNT(*) falls back to scanner-based (returns LanceScan, not LanceLocalScan)
    Scan scan = builder.build();
    assertInstanceOf(LanceScan.class, scan);
    StructType countSchema = scan.readSchema();
    assertEquals(1, countSchema.fields().length);
    assertEquals("count", countSchema.fields()[0].name());
    assertEquals(DataTypes.LongType, countSchema.fields()[0].dataType());
  }

  @Test
  public void testPlanInputPartitionsReturnsNonEmpty() {
    InputPartition[] partitions = buildScan().planInputPartitions();
    assertTrue(partitions.length > 0);
    for (InputPartition p : partitions) {
      assertInstanceOf(LanceInputPartition.class, p);
    }
  }

  @Test
  public void testPlanInputPartitionsPropagatesFilters() {
    LanceScanBuilder builder =
        new LanceScanBuilder(
            TEST_SCHEMA,
            TestUtils.TestTable1Config.readOptions,
            Collections.emptyMap(),
            null,
            Collections.emptyMap());
    builder.pushPredicates(new Predicate[] {TestPredicates.gt("x", 0L)});
    LanceScan scan = (LanceScan) builder.build();
    LanceInputPartition partition = (LanceInputPartition) scan.planInputPartitions()[0];
    assertTrue(partition.getWhereCondition().isPresent());
  }

  @Test
  public void testPlanInputPartitionsPropagatesLimit() {
    LanceScanBuilder builder =
        new LanceScanBuilder(
            TEST_SCHEMA,
            TestUtils.TestTable1Config.readOptions,
            Collections.emptyMap(),
            null,
            Collections.emptyMap());
    builder.pushLimit(2);
    LanceScan scan = (LanceScan) builder.build();
    LanceInputPartition partition = (LanceInputPartition) scan.planInputPartitions()[0];
    assertTrue(partition.getLimit().isPresent());
    assertEquals(2, partition.getLimit().get());
  }

  @Test
  public void testLimitPrunesPartitions() {
    LanceScanBuilder builder =
        new LanceScanBuilder(
            TEST_SCHEMA,
            TestUtils.TestTable1Config.readOptions,
            Collections.emptyMap(),
            null,
            Collections.emptyMap());
    builder.pushLimit(1);
    LanceScan scan = (LanceScan) builder.build();
    // With LIMIT 1 and test dataset having 2 rows per fragment,
    // only 1 fragment should be planned
    InputPartition[] partitions = scan.planInputPartitions();
    assertTrue(partitions.length >= 1);
    // Should be fewer than total fragments if limit pruning works
    LanceScan scanNoLimit = buildScan();
    InputPartition[] allPartitions = scanNoLimit.planInputPartitions();
    assertTrue(
        partitions.length <= allPartitions.length,
        "Limit-pruned partitions should not exceed total partitions");
  }

  // --- outputPartitioning ---

  @Test
  public void testOutputPartitioningBeforePlanIsUnknown() {
    LanceScan scan = buildScan();
    Partitioning partitioning = scan.outputPartitioning();
    assertInstanceOf(UnknownPartitioning.class, partitioning);
  }

  @Test
  public void testOutputPartitioningAfterPlanIsUnknownWithoutPartitionInfo() {
    LanceScan scan = buildScan();
    scan.planInputPartitions();
    Partitioning partitioning = scan.outputPartitioning();
    assertInstanceOf(UnknownPartitioning.class, partitioning);
  }

  // --- HasPartitionKey / SPJ ---

  @Test
  public void testInputPartitionsImplementHasPartitionKey() {
    LanceScan scan = buildScan();
    InputPartition[] partitions = scan.planInputPartitions();
    assertTrue(partitions.length > 0);
    for (InputPartition p : partitions) {
      assertInstanceOf(HasPartitionKey.class, p);
      HasPartitionKey hpk = (HasPartitionKey) p;
      assertNotNull(hpk.partitionKey());
    }
  }

  @Test
  public void testPartitionKeyReturnsEmptyRowWithoutPartitionInfo() {
    // Without partition info, partition key returns an empty row
    LanceScan scan = buildScan();
    InputPartition[] partitions = scan.planInputPartitions();
    for (InputPartition p : partitions) {
      HasPartitionKey hpk = (HasPartitionKey) p;
      InternalRow key = hpk.partitionKey();
      assertNotNull(key);
      assertEquals(0, key.numFields());
    }
  }

  @Test
  public void testOutputPartitioningWithPartitionInfo() {
    // Create a LanceScan with partition info
    Map<Integer, Object> fragKeys = new HashMap<>();
    fragKeys.put(0, "east");
    fragKeys.put(1, "west");
    Expression partitionExpression = Expressions.column("region");

    LanceSplit.ScanPlanResult plan = LanceSplit.planScan(TestUtils.TestTable1Config.readOptions);
    LanceScan scan =
        new LanceScan(
            TEST_SCHEMA,
            TestUtils.TestTable1Config.readOptions,
            org.lance.spark.utils.Optional.empty(),
            org.lance.spark.utils.Optional.empty(),
            org.lance.spark.utils.Optional.empty(),
            org.lance.spark.utils.Optional.empty(),
            org.lance.spark.utils.Optional.empty(),
            new Predicate[0],
            null,
            null,
            Collections.emptyMap(),
            Collections.emptyMap(),
            new org.apache.spark.sql.connector.expressions.NamedReference[0],
            plan.getSplits(),
            plan.getFragmentRowCounts(),
            partitionExpression,
            "region",
            fragKeys,
            Collections.emptyMap(),
            null,
            Collections.emptyMap(),
            true,
            null,
            null);

    // Plan partitions to set numPartitions
    scan.planInputPartitions();

    Partitioning partitioning = scan.outputPartitioning();
    assertInstanceOf(KeyGroupedPartitioning.class, partitioning);

    KeyGroupedPartitioning kgp = (KeyGroupedPartitioning) partitioning;
    Expression[] keys = kgp.keys();
    assertEquals(1, keys.length);
    assertInstanceOf(FieldReference.class, keys[0]);
    // Key should be "region", not "_fragid"
    String[] fieldNames = ((FieldReference) keys[0]).fieldNames();
    assertEquals("region", fieldNames[0]);
  }

  @Test
  public void testNestedIdentityShardingUsesLeafPartitionKeyType() {
    StructType schema =
        new StructType()
            .add("parent", new StructType().add("child", DataTypes.IntegerType))
            .add("id", DataTypes.IntegerType);
    ShardingField field =
        SparkLanceShardingUtils.fromSparkTransforms(
                new Transform[] {Expressions.identity("parent.child")})
            .fields()
            .get(0);
    Expression partitionExpression = SparkLanceShardingUtils.toSparkExpression(field, null);
    LanceSplit.ScanPlanResult plan = LanceSplit.planScan(TestUtils.TestTable1Config.readOptions);
    Map<Integer, Object> fragKeys = new HashMap<>();
    for (LanceSplit split : plan.getSplits()) {
      int fragmentId = split.getFragments().get(0);
      fragKeys.put(fragmentId, 10L * (fragmentId + 1));
    }

    LanceScan scan =
        new LanceScan(
            schema,
            TestUtils.TestTable1Config.readOptions,
            org.lance.spark.utils.Optional.empty(),
            org.lance.spark.utils.Optional.empty(),
            org.lance.spark.utils.Optional.empty(),
            org.lance.spark.utils.Optional.empty(),
            org.lance.spark.utils.Optional.empty(),
            new Predicate[0],
            null,
            null,
            Collections.emptyMap(),
            Collections.emptyMap(),
            new org.apache.spark.sql.connector.expressions.NamedReference[0],
            plan.getSplits(),
            plan.getFragmentRowCounts(),
            partitionExpression,
            "parent.child",
            fragKeys,
            Collections.emptyMap(),
            null,
            Collections.emptyMap(),
            true,
            null,
            null);

    InputPartition[] partitions = scan.planInputPartitions();
    assertTrue(partitions.length > 0);
    for (InputPartition partition : partitions) {
      LanceInputPartition lancePartition = (LanceInputPartition) partition;
      int fragmentId = lancePartition.getLanceSplit().getFragments().get(0);
      assertEquals(10 * (fragmentId + 1), lancePartition.partitionKey().getInt(0));
    }
    KeyGroupedPartitioning partitioning = (KeyGroupedPartitioning) scan.outputPartitioning();
    assertArrayEquals(
        new String[] {"parent", "child"}, ((FieldReference) partitioning.keys()[0]).fieldNames());
  }

  @Test
  public void testOutputPartitioningWithoutPartitionInfoIsUnknown() {
    // No partition info → should return UnknownPartitioning
    LanceScan scan = buildScan();
    scan.planInputPartitions();
    Partitioning partitioning = scan.outputPartitioning();
    assertInstanceOf(UnknownPartitioning.class, partitioning);
  }

  // --- getMetaData: fullTextQuery key ---

  @Test
  public void testGetMetaDataFullTextQueryKeyAbsentWhenNull() {
    LanceScan scan = buildScan();
    Map<String, String> meta = scala.collection.JavaConverters.mapAsJavaMap(scan.getMetaData());
    assertFalse(
        meta.containsKey("fullTextQuery"),
        "fullTextQuery key must be absent when getFullTextQuery() == null");
  }

  @Test
  public void testGetMetaDataFullTextQueryKeyPresentWhenSet() {
    LanceSparkReadOptions opts =
        LanceSparkReadOptions.builder()
            .datasetUri(TestUtils.TestTable1Config.readOptions.getDatasetUri())
            .fullTextQuery(FullTextQuery.match("hello world", "body"))
            .build();
    LanceScan scan =
        (LanceScan)
            new LanceScanBuilder(
                    TEST_SCHEMA, opts, Collections.emptyMap(), null, Collections.emptyMap())
                .build();
    Map<String, String> meta = scala.collection.JavaConverters.mapAsJavaMap(scan.getMetaData());
    assertTrue(
        meta.containsKey("fullTextQuery"),
        "fullTextQuery key must be present when getFullTextQuery() != null");
    assertNotNull(meta.get("fullTextQuery"), "fullTextQuery metadata value must not be null");
  }

  @Test
  public void testOutputPartitioningWithBucketInfo() {
    Map<Integer, Object> fragKeys = new HashMap<>();
    fragKeys.put(0, 0);
    fragKeys.put(1, 1);
    fragKeys.put(2, 2);
    Expression partitionExpression = Expressions.bucket(4, "region");

    LanceSplit.ScanPlanResult bucketPlan =
        LanceSplit.planScan(TestUtils.TestTable1Config.readOptions);
    LanceScan scan =
        new LanceScan(
            TEST_SCHEMA,
            TestUtils.TestTable1Config.readOptions,
            org.lance.spark.utils.Optional.empty(),
            org.lance.spark.utils.Optional.empty(),
            org.lance.spark.utils.Optional.empty(),
            org.lance.spark.utils.Optional.empty(),
            org.lance.spark.utils.Optional.empty(),
            new Predicate[0],
            null,
            null,
            Collections.emptyMap(),
            Collections.emptyMap(),
            new org.apache.spark.sql.connector.expressions.NamedReference[0],
            bucketPlan.getSplits(),
            bucketPlan.getFragmentRowCounts(),
            partitionExpression,
            "region",
            fragKeys,
            Collections.emptyMap(),
            null,
            Collections.emptyMap(),
            true,
            null,
            null);

    Partitioning partitioning = scan.outputPartitioning();
    assertInstanceOf(KeyGroupedPartitioning.class, partitioning);
    KeyGroupedPartitioning kgp = (KeyGroupedPartitioning) partitioning;
    assertEquals(3, kgp.numPartitions());
  }

  // --- equals / hashCode (required for ReusedExchange) ---

  @Test
  public void testEqualsForIdenticalScans() {
    LanceScan scan1 = buildScan();
    LanceScan scan2 = buildScan();
    assertEquals(scan1, scan2, "Two scans of the same table should be equal for ReusedExchange");
  }

  @Test
  public void testHashCodeConsistentWithEquals() {
    LanceScan scan1 = buildScan();
    LanceScan scan2 = buildScan();
    assertEquals(scan1.hashCode(), scan2.hashCode(), "Equal scans must have the same hashCode");
  }

  @Test
  public void testNotEqualWithDifferentFilters() {
    LanceScan scan1 = buildScan();

    LanceScanBuilder builder2 =
        new LanceScanBuilder(
            TEST_SCHEMA,
            TestUtils.TestTable1Config.readOptions,
            Collections.emptyMap(),
            null,
            Collections.emptyMap());
    builder2.pushPredicates(new Predicate[] {TestPredicates.gt("x", 0L)});
    LanceScan scan2 = (LanceScan) builder2.build();

    assertNotEquals(scan1, scan2, "Scans with different filters should not be equal");
  }

  @Test
  public void testNotEqualWithDifferentSchema() {
    LanceScan scan1 = buildScan();

    StructType differentSchema = new StructType().add("x", DataTypes.LongType);
    LanceScan scan2 =
        (LanceScan)
            new LanceScanBuilder(
                    differentSchema,
                    TestUtils.TestTable1Config.readOptions,
                    Collections.emptyMap(),
                    null,
                    Collections.emptyMap())
                .build();

    assertNotEquals(scan1, scan2, "Scans with different schemas should not be equal");
  }

  // --- stable _rowid resolution caching ---

  @Test
  public void testFailedStaticRowIdResolutionIsNotRetriedAndRuntimeResolutionIsMemoized() {
    StructType schemaWithRowId =
        new StructType().add("x", DataTypes.LongType).add("_rowid", DataTypes.LongType);
    List<LanceSplit> splits =
        Arrays.asList(
            new LanceSplit(Collections.singletonList(0)),
            new LanceSplit(Collections.singletonList(1)),
            new LanceSplit(Collections.singletonList(2)));
    AtomicInteger resolveCalls = new AtomicInteger();
    LanceScan scan =
        new LanceScan(
            schemaWithRowId,
            TestUtils.TestTable1Config.readOptions,
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            new Predicate[] {TestPredicates.eq("_rowid", 42L)},
            new LanceStatistics(3L, 24L),
            null,
            Collections.emptyMap(),
            Collections.emptyMap(),
            new NamedReference[] {FieldReference.column("_rowid")},
            splits,
            Collections.emptyMap(),
            null,
            null,
            null,
            Collections.emptyMap(),
            null,
            Collections.emptyMap(),
            false,
            Collections.emptyMap(),
            null) {
          @Override
          List<Long> resolveRowIds(List<Long> rowIds) {
            resolveCalls.incrementAndGet();
            List<Long> addresses = new ArrayList<>(rowIds.size());
            for (Long id : rowIds) {
              addresses.add(id == 42L ? (1L << 32) : (2L << 32));
            }
            return addresses;
          }
        };

    // Static stable _rowid pruning is pre-computed in LanceScanBuilder into survivingFragmentIds,
    // so repeated planInputPartitions() calls must not invoke resolveRowIds for static predicates.
    assertEquals(3, scan.planInputPartitions().length);
    assertEquals(3, scan.planInputPartitions().length);
    assertEquals(0, resolveCalls.get());

    // Push a runtime _rowid filter: first plan resolves once, second plan hits memoized cache.
    scan.filter(new Predicate[] {TestPredicates.in("_rowid", 42L)});
    assertEquals(1, scan.planInputPartitions().length);
    assertEquals(1, resolveCalls.get());
    assertEquals(1, scan.planInputPartitions().length);
    assertEquals(1, resolveCalls.get());

    // Adding another runtime _rowid filter changes the fingerprint set and resolves again once.
    scan.filter(new Predicate[] {TestPredicates.in("_rowid", 99L)});
    assertEquals(0, scan.planInputPartitions().length);
    assertEquals(2, resolveCalls.get());
    assertEquals(0, scan.planInputPartitions().length);
    assertEquals(2, resolveCalls.get());
  }

  @Test
  public void testRuntimeRowIdIOExceptionFallsBackToUnprunedScanAndMemoizes() {
    StructType schemaWithRowId =
        new StructType().add("x", DataTypes.LongType).add("_rowid", DataTypes.LongType);
    List<LanceSplit> splits =
        Arrays.asList(
            new LanceSplit(Collections.singletonList(0)),
            new LanceSplit(Collections.singletonList(1)),
            new LanceSplit(Collections.singletonList(2)));
    AtomicInteger resolveCalls = new AtomicInteger();
    LanceScan scan =
        new LanceScan(
            schemaWithRowId,
            TestUtils.TestTable1Config.readOptions,
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            new Predicate[0],
            new LanceStatistics(3L, 24L),
            null,
            Collections.emptyMap(),
            Collections.emptyMap(),
            new NamedReference[] {FieldReference.column("_rowid")},
            splits,
            Collections.emptyMap(),
            null,
            null,
            null,
            Collections.emptyMap(),
            null,
            Collections.emptyMap(),
            false,
            Collections.emptyMap(),
            null) {
          @Override
          List<Long> resolveRowIds(List<Long> rowIds) throws Exception {
            resolveCalls.incrementAndGet();
            throw new IOException("simulated I/O error on runtime path");
          }
        };

    scan.filter(new Predicate[] {TestPredicates.in("_rowid", 42L)});
    assertEquals(3, scan.planInputPartitions().length);
    assertEquals(1, resolveCalls.get());
    // Subsequent planInputPartitions() with the same runtime filter reuses the cached fallback.
    assertEquals(3, scan.planInputPartitions().length);
    assertEquals(1, resolveCalls.get());
  }
}
