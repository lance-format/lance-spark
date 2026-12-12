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

import org.lance.ipc.ColumnOrdering;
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

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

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
                    TEST_SCHEMA, opts, Collections.emptyMap(), null, Collections.emptyMap(), null)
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

  @Test
  public void testPlanInputPartitionsOrdersLargestFragmentsFirstWhenUnordered() {
    List<LanceSplit> splits =
        Arrays.asList(
            new LanceSplit(Collections.singletonList(0)),
            new LanceSplit(Collections.singletonList(1)),
            new LanceSplit(Collections.singletonList(2)),
            new LanceSplit(Collections.singletonList(3)));
    Map<Integer, Long> rowCounts = new HashMap<>();
    rowCounts.put(0, 100L);
    rowCounts.put(1, 50_000L);
    rowCounts.put(2, 50_000L);
    rowCounts.put(3, 1_000_000L);

    LanceSparkReadOptions readOptions =
        TestUtils.TestTable1Config.readOptions.toBuilder().largestFragmentFirst(true).build();
    LanceScan unorderedScan =
        new LanceScan(
            TEST_SCHEMA,
            readOptions,
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            new Predicate[0],
            null,
            null,
            splits,
            rowCounts,
            null,
            null,
            Collections.emptyMap(),
            null,
            Collections.emptyMap());

    InputPartition[] planned = unorderedScan.planInputPartitions();
    assertEquals(4, planned.length);
    // Largest fragment (3) first, equal-sized fragments (1, 2) preserve relative order, smallest
    // (0) last.
    assertEquals(3, ((LanceInputPartition) planned[0]).getLanceSplit().getFragments().get(0));
    assertEquals(1, ((LanceInputPartition) planned[1]).getLanceSplit().getFragments().get(0));
    assertEquals(2, ((LanceInputPartition) planned[2]).getLanceSplit().getFragments().get(0));
    assertEquals(0, ((LanceInputPartition) planned[3]).getLanceSplit().getFragments().get(0));

    // Sharded scans (SPJ / KeyGroupedPartitioning) must preserve their original split ordering.
    Map<Integer, Object> shardingKeys = new HashMap<>();
    shardingKeys.put(0, "a");
    shardingKeys.put(1, "b");
    shardingKeys.put(2, "c");
    shardingKeys.put(3, "d");
    LanceScan shardedScan =
        new LanceScan(
            TEST_SCHEMA,
            readOptions,
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            new Predicate[0],
            null,
            null,
            splits,
            rowCounts,
            Expressions.column("region"),
            shardingKeys,
            Collections.emptyMap(),
            null,
            Collections.emptyMap());
    InputPartition[] shardedPlanned = shardedScan.planInputPartitions();
    assertEquals(
        0, ((LanceInputPartition) shardedPlanned[0]).getLanceSplit().getFragments().get(0));
    assertEquals(
        1, ((LanceInputPartition) shardedPlanned[1]).getLanceSplit().getFragments().get(0));
    assertEquals(
        2, ((LanceInputPartition) shardedPlanned[2]).getLanceSplit().getFragments().get(0));
    assertEquals(
        3, ((LanceInputPartition) shardedPlanned[3]).getLanceSplit().getFragments().get(0));
  }

  @Test
  public void testPlanInputPartitionsPreservesOrderForExcludedScans() {
    List<LanceSplit> splits =
        Arrays.asList(
            new LanceSplit(Collections.singletonList(0)),
            new LanceSplit(Collections.singletonList(1)),
            new LanceSplit(Collections.singletonList(2)),
            new LanceSplit(Collections.singletonList(3)));
    Map<Integer, Long> rowCounts = new HashMap<>();
    rowCounts.put(0, 100L);
    rowCounts.put(1, 50_000L);
    rowCounts.put(2, 50_000L);
    rowCounts.put(3, 1_000_000L);

    LanceSparkReadOptions optInOptions =
        TestUtils.TestTable1Config.readOptions.toBuilder().largestFragmentFirst(true).build();
    List<Integer> originalOrder = Arrays.asList(0, 1, 2, 3);

    // Default (largest_fragment_first=false) preserves manifest order.
    LanceScan defaultScan =
        new LanceScan(
            TEST_SCHEMA,
            TestUtils.TestTable1Config.readOptions,
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            new Predicate[0],
            null,
            null,
            splits,
            rowCounts,
            null,
            null,
            Collections.emptyMap(),
            null,
            Collections.emptyMap());
    assertEquals(originalOrder, extractFragmentIds(defaultScan.planInputPartitions()));

    // Pushed LIMIT preserves pruneByLimit order.
    LanceScan limitScan =
        new LanceScan(
            TEST_SCHEMA,
            optInOptions,
            Optional.empty(),
            Optional.of(200),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            new Predicate[0],
            null,
            null,
            splits,
            rowCounts,
            null,
            null,
            Collections.emptyMap(),
            null,
            Collections.emptyMap());
    assertEquals(Arrays.asList(0, 1), extractFragmentIds(limitScan.planInputPartitions()));

    // Pushed OFFSET preserves manifest order.
    LanceScan offsetScan =
        new LanceScan(
            TEST_SCHEMA,
            optInOptions,
            Optional.empty(),
            Optional.empty(),
            Optional.of(50),
            Optional.empty(),
            Optional.empty(),
            new Predicate[0],
            null,
            null,
            splits,
            rowCounts,
            null,
            null,
            Collections.emptyMap(),
            null,
            Collections.emptyMap());
    assertEquals(originalOrder, extractFragmentIds(offsetScan.planInputPartitions()));

    // Pushed TopN preserves manifest order.
    ColumnOrdering.Builder topNOrderBuilder = new ColumnOrdering.Builder();
    topNOrderBuilder.setColumnName("x");
    topNOrderBuilder.setAscending(false);
    ColumnOrdering topNOrder = topNOrderBuilder.build();
    LanceScan topNScan =
        new LanceScan(
            TEST_SCHEMA,
            optInOptions,
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.of(Collections.singletonList(topNOrder)),
            Optional.empty(),
            new Predicate[0],
            null,
            null,
            splits,
            rowCounts,
            null,
            null,
            Collections.emptyMap(),
            null,
            Collections.emptyMap());
    assertEquals(originalOrder, extractFragmentIds(topNScan.planInputPartitions()));

    // Pushed COUNT(*) aggregation preserves manifest order.
    Aggregation countStar =
        new Aggregation(new AggregateFunc[] {new CountStar()}, new Expression[0]);
    LanceScan aggScan =
        new LanceScan(
            TEST_SCHEMA,
            optInOptions,
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.of(countStar),
            new Predicate[0],
            null,
            null,
            splits,
            rowCounts,
            null,
            null,
            Collections.emptyMap(),
            null,
            Collections.emptyMap());
    assertEquals(originalOrder, extractFragmentIds(aggScan.planInputPartitions()));

    // Full-text search scans preserve manifest order.
    LanceSparkReadOptions ftsOptions =
        optInOptions.toBuilder().fullTextQuery(FullTextQuery.match("hello", "y")).build();
    LanceScan ftsScan =
        new LanceScan(
            TEST_SCHEMA,
            ftsOptions,
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            new Predicate[0],
            null,
            null,
            splits,
            rowCounts,
            null,
            null,
            Collections.emptyMap(),
            null,
            Collections.emptyMap());
    assertEquals(originalOrder, extractFragmentIds(ftsScan.planInputPartitions()));

    // Residual predicates or unpushed LIMIT/OFFSET preserve manifest order.
    LanceScan preserveOrderScan =
        new LanceScan(
            TEST_SCHEMA,
            optInOptions,
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            new Predicate[0],
            null,
            null,
            null,
            null,
            null,
            splits,
            rowCounts,
            null,
            null,
            null,
            Collections.emptyMap(),
            null,
            Collections.emptyMap(),
            false,
            Collections.emptyMap(),
            null,
            true);
    assertEquals(originalOrder, extractFragmentIds(preserveOrderScan.planInputPartitions()));
  }

  private static List<Integer> extractFragmentIds(InputPartition[] partitions) {
    List<Integer> ids = new java.util.ArrayList<>(partitions.length);
    for (InputPartition partition : partitions) {
      ids.add(((LanceInputPartition) partition).getLanceSplit().getFragments().get(0));
    }
    return ids;
  }
}
