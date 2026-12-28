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

import org.lance.spark.LanceRuntime;

import org.apache.arrow.c.ArrowArrayStream;
import org.apache.arrow.c.Data;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.DateMilliVector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.TimeMicroVector;
import org.apache.arrow.vector.TimeMilliVector;
import org.apache.arrow.vector.TimeNanoVector;
import org.apache.arrow.vector.TimeStampNanoTZVector;
import org.apache.arrow.vector.TimeStampSecTZVector;
import org.apache.arrow.vector.UInt1Vector;
import org.apache.arrow.vector.UInt2Vector;
import org.apache.arrow.vector.UInt4Vector;
import org.apache.arrow.vector.UInt8Vector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.ArrowStreamReader;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.apache.arrow.vector.types.DateUnit;
import org.apache.arrow.vector.types.TimeUnit;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.connector.expressions.filter.Predicate;
import org.apache.spark.sql.connector.read.partitioning.KeyGroupedPartitioning;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.function.Consumer;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.*;

/** End-to-end join-generated dynamic partition pruning tests. */
public abstract class BaseLanceRuntimeFilteringIntegrationTest {
  private static final int ROWS_PER_KEY = 3;

  @TempDir Path tempDir;

  protected SparkSession spark;
  protected String defaultCatalog;

  @BeforeEach
  public void setup() {
    defaultCatalog = "runtime_" + suffix();
    spark =
        SparkSession.builder()
            .appName("lance-runtime-filtering-test")
            .master("local[4]")
            .config(
                "spark.sql.extensions", "org.lance.spark.extensions.LanceSparkSessionExtensions")
            .config("spark.sql.adaptive.enabled", "false")
            .config("spark.sql.optimizer.dynamicPartitionPruning.enabled", "true")
            .config("spark.sql.optimizer.dynamicPartitionPruning.reuseBroadcastOnly", "false")
            .config("spark.sql.optimizer.dynamicPartitionPruning.fallbackFilterRatio", "10")
            .config("spark.sql.sources.v2.bucketing.enabled", "true")
            .config("spark.sql.autoBroadcastJoinThreshold", "-1")
            .getOrCreate();
    configureCatalog(defaultCatalog);
  }

  @AfterEach
  public void tearDown() {
    if (spark != null) {
      spark.stop();
    }
  }

  @Test
  public void testInnerJoinRuntimeFilteringPrunesAndPreservesDuplicateMultiplicity() {
    String fact = createFact(defaultCatalog, true, false);
    String dim = createDimension(defaultCatalog, false);
    Dataset<Row> factScan = spark.sql("SELECT k FROM " + fact);
    factScan.collectAsList();
    LanceScan standaloneScan = LanceScanTestHelper.extractLanceScan(factScan);
    assertNotNull(standaloneScan);
    assertArrayEquals(
        new String[] {"k"},
        Arrays.stream(standaloneScan.filterAttributes())
            .map(reference -> String.join(".", reference.fieldNames()))
            .toArray(String[]::new));

    Dataset<Row> joined =
        spark.sql(
            String.format(
                "SELECT f.id, d.label FROM %s f JOIN %s d ON f.k = d.k "
                    + "WHERE length(d.label) = 5",
                fact, dim));

    assertEquals(9, joined.collectAsList().size());
    assertRuntimePruned(joined);
  }

  /**
   * Spark's default path: AQE on, a broadcast hash join, and DPP that only reuses that broadcast.
   * The dimension is a non-Lance (Parquet) table, as when joining an Iceberg dimension. The hint
   * stands in for a fact table too large to broadcast: DPP needs the dimension's broadcast to
   * reuse.
   */
  @Test
  public void testRuntimeFilteringReusesBroadcastUnderAqeDefaults() {
    spark.conf().set("spark.sql.adaptive.enabled", "true");
    spark.conf().unset("spark.sql.optimizer.dynamicPartitionPruning.reuseBroadcastOnly");
    spark.conf().unset("spark.sql.optimizer.dynamicPartitionPruning.fallbackFilterRatio");
    spark.conf().unset("spark.sql.autoBroadcastJoinThreshold");
    String fact = createFact(defaultCatalog, true, false);
    String dimPath = tempDir.resolve("parquet_dim_" + suffix()).toString();
    spark.table(createDimension(defaultCatalog, false)).write().parquet(dimPath);
    spark.read().parquet(dimPath).createOrReplaceTempView("parquet_dim");

    Dataset<Row> joined =
        spark.sql(
            "SELECT /*+ BROADCAST(d) */ f.id, d.label FROM "
                + fact
                + " f JOIN parquet_dim d ON f.k = d.k WHERE length(d.label) = 5");

    assertEquals(9, joined.collectAsList().size());
    String plan = joined.queryExecution().executedPlan().toString();
    assertTrue(plan.contains("AdaptiveSparkPlan"), plan);
    assertTrue(plan.contains("BroadcastHashJoin"), plan);
    assertRuntimePruned(joined);
  }

  @Test
  public void testLeftSemiJoinRuntimeFiltering() {
    String fact = createFact(defaultCatalog, true, false);
    String dim = createDimension(defaultCatalog, false);

    Dataset<Row> joined =
        spark.sql(
            String.format(
                "SELECT f.id FROM %s f LEFT SEMI JOIN "
                    + "(SELECT * FROM %s WHERE length(label) = 5) d ON f.k = d.k",
                fact, dim));

    assertEquals(2L * ROWS_PER_KEY, joined.collectAsList().size());
    assertRuntimePruned(joined);
  }

  @Test
  public void testEligibleRightOuterJoinRuntimeFiltering() {
    String fact = createFact(defaultCatalog, true, false);
    String dim = createDimension(defaultCatalog, false);

    Dataset<Row> joined =
        spark.sql(
            String.format(
                "SELECT f.id, d.label FROM %s f RIGHT OUTER JOIN %s d "
                    + "ON f.k = d.k WHERE length(d.label) = 5",
                fact, dim));

    assertEquals(9, joined.collectAsList().size());
    assertRuntimePruned(joined);
  }

  @Test
  public void testEmptyBuildSideProducesNoLancePartitions() {
    String fact = createFact(defaultCatalog, true, false);
    String dim = createDimension(defaultCatalog, false);

    Dataset<Row> joined =
        spark.sql(
            String.format(
                "SELECT f.id FROM %s f JOIN %s d ON f.k = d.k " + "WHERE length(d.label) = 7",
                fact, dim));

    assertTrue(joined.collectAsList().isEmpty());
    Map<String, String> metadata = runtimeMetadata(joined);
    assertEquals("0", metadata.get("numPartitions"));
  }

  @Test
  public void testStaticAndRuntimeFiltersCompose() {
    String fact = createFact(defaultCatalog, true, false);
    String dim = createDimension(defaultCatalog, false);

    Dataset<Row> joined =
        spark.sql(
            String.format(
                "SELECT f.id FROM %s f JOIN %s d ON f.k = d.k "
                    + "WHERE length(d.label) = 5 AND f.id >= 30",
                fact, dim));

    assertEquals(ROWS_PER_KEY, joined.collectAsList().size());
    Map<String, String> metadata = runtimeMetadata(joined);
    assertNotEquals("Optional.empty", metadata.get("whereConditions"));
    assertNotEquals("[]", metadata.get("runtimeFilterColumns"));
  }

  @Test
  public void testUnindexedJoinColumnIsNotAdvertised() {
    String fact = createFact(defaultCatalog, false, false);
    String dim = createDimension(defaultCatalog, false);

    Dataset<Row> joined =
        spark.sql(
            String.format(
                "SELECT f.id FROM %s f JOIN %s d ON f.k = d.k " + "WHERE length(d.label) = 5",
                fact, dim));

    assertEquals(9, joined.collectAsList().size());
    assertFalse(LanceScanTestHelper.hasLanceRuntimeFilters(joined));
  }

  @Test
  public void testPushDownFiltersDisablesRuntimeRouting() {
    String catalog = "runtime_no_push_" + suffix();
    configureCatalog(catalog, "pushDownFilters", "false");
    String fact = createFact(catalog, true, false);
    String dim = createDimension(catalog, false);

    Dataset<Row> joined =
        spark.sql(
            String.format(
                "SELECT f.id FROM %s f JOIN %s d ON f.k = d.k " + "WHERE length(d.label) = 5",
                fact, dim));

    assertEquals(9, joined.collectAsList().size());
    assertFalse(LanceScanTestHelper.hasLanceRuntimeFilters(joined));
  }

  @Test
  public void testScalarIndexDisabledStillUsesZonemapRuntimePruning() {
    String catalog = "runtime_no_scalar_" + suffix();
    configureCatalog(catalog, "use_scalar_index", "false");
    String fact = createFact(catalog, true, false);
    String dim = createDimension(catalog, false);

    Dataset<Row> joined =
        spark.sql(
            String.format(
                "SELECT f.id FROM %s f JOIN %s d ON f.k = d.k " + "WHERE length(d.label) = 5",
                fact, dim));

    assertEquals(9, joined.collectAsList().size());
    assertRuntimePruned(joined);
  }

  @Test
  public void testRuntimeGuardrailRejectsWithoutChangingJoinResults() {
    String catalog = "runtime_guard_" + suffix();
    configureCatalog(catalog, "runtime_filter_max_keys", "1");
    String fact = createFact(catalog, true, false);
    String dim = createDimension(catalog, false);

    Dataset<Row> joined =
        spark.sql(
            String.format(
                "SELECT f.id FROM %s f JOIN %s d ON f.k = d.k " + "WHERE length(d.label) = 5",
                fact, dim));

    assertEquals(9, joined.collectAsList().size());
    Map<String, String> metadata = runtimeMetadata(joined);
    assertEquals("[]", metadata.get("runtimeFilterColumns"));
    assertEquals("1", metadata.get("rejectedRuntimeFilterCount"));
    assertEquals(metadata.get("originalFragmentCount"), metadata.get("numPartitions"));
  }

  @Test
  public void testProjectedOutAndUnsupportedColumnsAreNotAdvertised() {
    String fact = createFact(defaultCatalog, true, false);
    Dataset<Row> projected = spark.sql("SELECT payload FROM " + fact);
    projected.collectAsList();
    LanceScan projectedScan = LanceScanTestHelper.extractLanceScan(projected);
    assertNotNull(projectedScan);
    assertEquals(0, projectedScan.filterAttributes().length);

    String complex = defaultCatalog + ".default.complex_" + suffix();
    spark.sql(
        String.format(
            "CREATE TABLE %s (id INT, values ARRAY<INT>, nested STRUCT<a: INT>) USING lance",
            complex));
    spark.sql(
        String.format("INSERT INTO %s VALUES (1, array(1, 2), named_struct('a', 1))", complex));
    Dataset<Row> complexRead = spark.sql("SELECT * FROM " + complex);
    complexRead.collectAsList();
    LanceScan complexScan = LanceScanTestHelper.extractLanceScan(complexRead);
    assertNotNull(complexScan);
    assertEquals(0, complexScan.filterAttributes().length);
  }

  @Test
  public void testRowAddressIsAdvertisedWithoutAnIndex() {
    String fact = createFact(defaultCatalog, false, false);
    Dataset<Row> rowAddresses = spark.sql("SELECT _rowaddr FROM " + fact);
    rowAddresses.collectAsList();
    LanceScan scan = LanceScanTestHelper.extractLanceScan(rowAddresses);
    assertNotNull(scan);
    assertArrayEquals(
        new String[] {"_rowaddr"},
        Arrays.stream(scan.filterAttributes())
            .map(reference -> String.join(".", reference.fieldNames()))
            .toArray(String[]::new));
  }

  /**
   * An external (Parquet, standing in for Iceberg) table that captured Lance {@code _rowid} values
   * is joined back to the Lance table. Without stable row IDs, {@code _rowid} is the row address,
   * so fragments are pruned.
   */
  @Test
  public void testRowIdJoinPrunesFragmentsWithoutStableRowIds() {
    String fact = createFact(defaultCatalog, false, false, false);
    Dataset<Row> joined = joinOnCapturedRowIds(fact);

    assertEquals(
        Arrays.asList("30:v_3_0", "31:v_3_1", "32:v_3_2"),
        joined.collectAsList().stream()
            .map(row -> row.getInt(0) + ":" + row.getString(1))
            .sorted()
            .collect(Collectors.toList()));
    assertRuntimePruned(joined);
    long matchingFragments =
        spark
            .sql("SELECT DISTINCT shiftrightunsigned(_rowaddr, 32) FROM " + fact + " WHERE k = 3")
            .count();
    assertEquals(String.valueOf(matchingFragments), runtimeMetadata(joined).get("numPartitions"));
  }

  /**
   * With stable row IDs, {@code _rowid} is resolved to physical row addresses on the driver via
   * {@code Dataset.getRowAddresses}, so runtime joins prune fragments even after {@code DELETE} and
   * {@code OPTIMIZE} compact surviving rows into new fragments where {@code _rowid != _rowaddr}.
   */
  @Test
  public void testRowIdJoinPrunesFragmentsWithStableRowIds() {
    String fact = createFact(defaultCatalog, false, false, true);
    String capturedPath = tempDir.resolve("captured_stable_rowids_" + suffix()).toString();
    spark.sql("SELECT _rowid AS rid, id, k FROM " + fact).write().parquet(capturedPath);

    // Delete and compact so surviving rows move to new fragments while retaining their _rowid.
    spark.sql("DELETE FROM " + fact + " WHERE id = 32");
    spark.sql("OPTIMIZE " + fact + " WITH (target_rows_per_fragment = 5)");

    // Confirm _rowid != _rowaddr and multiple fragments remain.
    long diverged = spark.sql("SELECT * FROM " + fact + " WHERE _rowid != _rowaddr").count();
    assertTrue(diverged > 0, "Expected _rowid to differ from _rowaddr after mutation/compaction");
    long totalFragments =
        spark.sql("SELECT DISTINCT shiftrightunsigned(_rowaddr, 32) FROM " + fact).count();
    assertTrue(totalFragments >= 2, "Expected multiple fragments after OPTIMIZE");

    spark.conf().set("spark.sql.adaptive.enabled", "true");
    spark.conf().unset("spark.sql.optimizer.dynamicPartitionPruning.reuseBroadcastOnly");
    spark.conf().unset("spark.sql.optimizer.dynamicPartitionPruning.fallbackFilterRatio");
    spark.conf().unset("spark.sql.autoBroadcastJoinThreshold");
    spark.read().parquet(capturedPath).createOrReplaceTempView("captured_stable_rowids");

    Dataset<Row> joined =
        spark.sql(
            "SELECT /*+ BROADCAST(c) */ f.id, f.payload FROM "
                + fact
                + " f JOIN captured_stable_rowids c ON f._rowid = c.rid WHERE c.id = 30");

    assertEquals(
        Collections.singletonList("30:v_3_0"),
        joined.collectAsList().stream()
            .map(row -> row.getInt(0) + ":" + row.getString(1))
            .collect(Collectors.toList()));
    assertRuntimePruned(joined);
    Map<String, String> metadata = runtimeMetadata(joined);
    assertEquals("[_rowid]", metadata.get("runtimeFilterColumns"), metadata.toString());
    assertEquals("1", metadata.get("numPartitions"), metadata.toString());

    // Joining against only deleted row IDs resolves to zero fragments and zero rows.
    // Disable AQE so the empty BatchScan stays in the final plan (with AQE enabled, Spark folds
    // the 0-partition scan into LocalTableScan <empty>).
    spark.conf().set("spark.sql.adaptive.enabled", "false");
    spark.conf().set("spark.sql.optimizer.dynamicPartitionPruning.reuseBroadcastOnly", "false");
    spark.conf().set("spark.sql.optimizer.dynamicPartitionPruning.fallbackFilterRatio", "10");
    Dataset<Row> deletedJoin =
        spark.sql(
            "SELECT /*+ BROADCAST(c) */ f.id, f.payload FROM "
                + fact
                + " f JOIN captured_stable_rowids c ON f._rowid = c.rid WHERE c.id = 32");
    assertTrue(deletedJoin.collectAsList().isEmpty());
    Map<String, String> deletedMetadata = runtimeMetadata(deletedJoin);
    assertEquals(
        "[_rowid]", deletedMetadata.get("runtimeFilterColumns"), deletedMetadata.toString());
    assertEquals("0", deletedMetadata.get("numPartitions"), deletedMetadata.toString());
  }

  /**
   * Static {@code _rowid = x} and {@code _rowid IN (...)} predicates on a stable row ID table
   * resolve row IDs on the driver and prune fragments — including after {@code DELETE} and {@code
   * OPTIMIZE} rewrite physical row addresses — and prune to zero partitions for missing/deleted row
   * IDs. {@code _rowaddr} pruning on stable tables continues to work.
   */
  @Test
  public void testStaticRowIdAndRowAddrPruningWithStableRowIds() {
    String fact = createFact(defaultCatalog, false, false, true);
    long deletedRowId =
        spark.sql("SELECT _rowid FROM " + fact + " WHERE id = 20").first().getLong(0);

    // Delete and compact while keeping >= 3 fragments where _rowid != _rowaddr.
    spark.sql("DELETE FROM " + fact + " WHERE id = 20");
    spark.sql("OPTIMIZE " + fact + " WITH (target_rows_per_fragment = 4)");

    // Pick two rows in distinct fragments (where _rowid != _rowaddr).
    List<Row> rows =
        spark
            .sql(
                "SELECT id, _rowid, _rowaddr, shiftrightunsigned(_rowaddr, 32) AS frag, payload"
                    + " FROM "
                    + fact
                    + " ORDER BY frag, id")
            .collectAsList();
    Row first = rows.get(0);
    Row second =
        rows.stream()
            .filter(r -> r.getLong(3) != first.getLong(3))
            .findFirst()
            .orElseThrow(() -> new AssertionError("Expected at least 2 fragments"));
    long totalFragments = rows.stream().map(r -> r.getLong(3)).distinct().count();
    assertTrue(totalFragments >= 3, "Expected >= 3 fragments, got " + totalFragments);

    // Static _rowid = x (without projecting _rowid) prunes to 1 fragment.
    Dataset<Row> eqNoRowId =
        spark.sql("SELECT id, payload FROM " + fact + " WHERE _rowid = " + first.getLong(1));
    assertEquals(
        Collections.singletonList(RowFactory.create(first.getInt(0), first.getString(4))),
        eqNoRowId.collectAsList());
    Map<String, String> eqMeta = LanceScanTestHelper.extractLanceScanMetadata(eqNoRowId);
    assertNotNull(eqMeta);
    assertEquals("1", eqMeta.get("numPartitions"), eqMeta.toString());
    assertEquals(String.valueOf(totalFragments), eqMeta.get("originalFragmentCount"));

    // Static _rowid IN (...) across two fragments (with duplicate and missing/deleted IDs) prunes
    // to 2 fragments.
    long nonexistentRowId = 999_999_999L;
    Dataset<Row> inQuery =
        spark.sql(
            String.format(
                "SELECT id, _rowid FROM %s WHERE _rowid IN (%d, %d, %d, %d, %d) ORDER BY id",
                fact,
                first.getLong(1),
                second.getLong(1),
                first.getLong(1),
                deletedRowId,
                nonexistentRowId));
    List<Row> expectedIn =
        first.getInt(0) < second.getInt(0)
            ? Arrays.asList(
                RowFactory.create(first.getInt(0), first.getLong(1)),
                RowFactory.create(second.getInt(0), second.getLong(1)))
            : Arrays.asList(
                RowFactory.create(second.getInt(0), second.getLong(1)),
                RowFactory.create(first.getInt(0), first.getLong(1)));
    assertEquals(expectedIn, inQuery.collectAsList());
    Map<String, String> inMeta = LanceScanTestHelper.extractLanceScanMetadata(inQuery);
    assertNotNull(inMeta);
    assertEquals("2", inMeta.get("numPartitions"), inMeta.toString());

    // Static _rowid = <nonexistent> and _rowid IN (<deleted>, <nonexistent>) prune to 0 partitions.
    Dataset<Row> missingEq =
        spark.sql("SELECT id FROM " + fact + " WHERE _rowid = " + nonexistentRowId);
    assertTrue(missingEq.collectAsList().isEmpty());
    Map<String, String> missingEqMeta = LanceScanTestHelper.extractLanceScanMetadata(missingEq);
    assertNotNull(missingEqMeta);
    assertEquals("0", missingEqMeta.get("numPartitions"), missingEqMeta.toString());

    Dataset<Row> missingIn =
        spark.sql(
            String.format(
                "SELECT id FROM %s WHERE _rowid IN (%d, %d)",
                fact, deletedRowId, nonexistentRowId));
    assertTrue(missingIn.collectAsList().isEmpty());
    Map<String, String> missingInMeta = LanceScanTestHelper.extractLanceScanMetadata(missingIn);
    assertNotNull(missingInMeta);
    assertEquals("0", missingInMeta.get("numPartitions"), missingInMeta.toString());

    // Pushed COUNT(*) with all fragments pruned returns 0 (not NULL).
    assertEquals(
        Collections.singletonList(RowFactory.create(0L)),
        spark
            .sql("SELECT COUNT(*) FROM " + fact + " WHERE _rowid = " + nonexistentRowId)
            .collectAsList());

    // _rowaddr pruning on stable row ID table still works.
    Dataset<Row> rowAddrQuery =
        spark.sql("SELECT id FROM " + fact + " WHERE _rowaddr = " + second.getLong(2));
    assertEquals(
        Collections.singletonList(RowFactory.create(second.getInt(0))),
        rowAddrQuery.collectAsList());
    Map<String, String> rowAddrMeta = LanceScanTestHelper.extractLanceScanMetadata(rowAddrQuery);
    assertNotNull(rowAddrMeta);
    assertEquals("1", rowAddrMeta.get("numPartitions"), rowAddrMeta.toString());
  }

  /**
   * Row IDs are UInt64, so a negative captured key may be a valid ID of 2^63 or more. Lance leaves
   * the whole runtime predicate to Spark instead of dropping that key.
   */
  @Test
  public void testNegativeRowIdKeyLeavesRuntimeFilterToSpark() {
    String fact = createFact(defaultCatalog, false, false);
    Dataset<Row> joined = joinOnCapturedRowIds(fact, true);

    assertEquals(
        Arrays.asList("30:v_3_0", "31:v_3_1", "32:v_3_2"),
        joined.collectAsList().stream()
            .map(row -> row.getInt(0) + ":" + row.getString(1))
            .sorted()
            .collect(Collectors.toList()));
    Map<String, String> metadata = runtimeMetadata(joined);
    assertEquals("1", metadata.get("rejectedRuntimeFilterCount"), metadata.toString());
    assertEquals("[]", metadata.get("runtimeFilterColumns"));
    assertEquals(metadata.get("originalFragmentCount"), metadata.get("numPartitions"));
  }

  @Test
  public void testBtreeScalarIndexAdvertisesProjectedScalarColumn() {
    String table = defaultCatalog + ".default.btree_" + suffix();
    spark.sql(String.format("CREATE TABLE %s (k INT, payload STRING) USING lance", table));
    spark.sql(String.format("INSERT INTO %s VALUES (1, 'a'), (2, 'b'), (3, 'c')", table));
    spark.sql(String.format("ALTER TABLE %s CREATE INDEX k_idx USING btree (k)", table));

    Dataset<Row> read = spark.sql("SELECT k FROM " + table);
    read.collectAsList();
    LanceScan scan = LanceScanTestHelper.extractLanceScan(read);
    assertNotNull(scan);
    assertArrayEquals(
        new String[] {"k"},
        Arrays.stream(scan.filterAttributes())
            .map(reference -> String.join(".", reference.fieldNames()))
            .toArray(String[]::new));
  }

  @Test
  public void testQuotedTopLevelColumnNamesInOrdinaryAndRuntimeScans() {
    String table = defaultCatalog + ".default.quoted_" + suffix();
    String space = "a b";
    spark.sql(
        String.format(
            "CREATE TABLE %s (%s INT, payload STRING) USING lance", table, sqlIdentifier(space)));
    for (int key = 0; key < 5; key++) {
      spark.sql(String.format("INSERT INTO %s VALUES (%d, 'v_%d')", table, key, key));
    }
    spark.sql(
        String.format(
            "ALTER TABLE %s CREATE INDEX space_idx USING zonemap (%s)",
            table, sqlIdentifier(space)));
    Dataset<Row> ordinary =
        spark.sql(String.format("SELECT %s FROM %s", sqlIdentifier(space), table));
    assertEquals(5, ordinary.collectAsList().size());
    LanceScan ordinaryScan = LanceScanTestHelper.extractLanceScan(ordinary);
    assertNotNull(ordinaryScan);
    Set<String> attributes =
        Arrays.stream(ordinaryScan.filterAttributes())
            .map(reference -> reference.fieldNames()[0])
            .collect(Collectors.toSet());
    assertEquals(Set.of(space), attributes);

    String dim = createDimension(defaultCatalog, false);
    Dataset<Row> joined =
        spark.sql(
            String.format(
                "SELECT f.payload FROM %s f JOIN %s d ON f.%s = d.k " + "WHERE length(d.label) = 5",
                table, dim, sqlIdentifier(space)));
    assertEquals(3, joined.collectAsList().size());
    assertTrue(
        LanceScanTestHelper.hasLanceRuntimeFilters(joined),
        joined.queryExecution().executedPlan().toString());
    assertEquals("[" + space + "]", runtimeMetadata(joined).get("runtimeFilterColumns"));
  }

  @Test
  public void testPushedFilterOnAColumnNamedLikeAKeyword() {
    // Unquoted, the column name would read as the NULL literal and the filter would match nothing.
    String table = defaultCatalog + ".default.keyword_" + suffix();
    spark.sql("CREATE TABLE " + table + " (id INT, `null` INT) USING lance");
    spark.sql("INSERT INTO " + table + " VALUES (1, 1), (2, 2)");
    assertEquals(
        Collections.singletonList(RowFactory.create(1)),
        spark.sql("SELECT id FROM " + table + " WHERE `null` = 1").collectAsList());
  }

  @Test
  public void testIndexedFloatingPointColumnsAreNotRuntimeFilterEligible() {
    String fact = defaultCatalog + ".default.float_fact_" + suffix();
    spark.sql(
        String.format(
            "CREATE TABLE %s (id INT, f FLOAT, d DOUBLE, payload STRING) USING lance", fact));
    spark.sql(
        String.format(
            "INSERT INTO %s VALUES "
                + "(1, CAST(1.5 AS FLOAT), CAST(1.5 AS DOUBLE), 'one'),"
                + "(2, CAST(2.5 AS FLOAT), CAST(2.5 AS DOUBLE), 'two'),"
                + "(3, CAST(3.5 AS FLOAT), CAST(3.5 AS DOUBLE), 'three')",
            fact));
    spark.sql(String.format("ALTER TABLE %s CREATE INDEX f_idx USING zonemap (f)", fact));
    spark.sql(String.format("ALTER TABLE %s CREATE INDEX d_idx USING zonemap (d)", fact));

    Dataset<Row> ordinary = spark.sql("SELECT f, d FROM " + fact);
    ordinary.collectAsList();
    LanceScan scan = LanceScanTestHelper.extractLanceScan(ordinary);
    assertNotNull(scan);
    assertEquals(0, scan.filterAttributes().length);
    scan.filter(new Predicate[] {TestPredicates.in("d", 2.5d)});
    assertEquals(0, scan.pushedPredicates().length);

    Dataset<Row> staticFilter =
        spark.sql(
            String.format(
                "SELECT id FROM %s WHERE f = CAST(2.5 AS FLOAT) " + "AND d = CAST(2.5 AS DOUBLE)",
                fact));
    assertEquals(1, staticFilter.collectAsList().size());
    Map<String, String> staticMetadata = LanceScanTestHelper.extractLanceScanMetadata(staticFilter);
    assertNotNull(staticMetadata);
    assertNotEquals("Optional.empty", staticMetadata.get("whereConditions"));

    String dim = defaultCatalog + ".default.float_dim_" + suffix();
    spark.sql(String.format("CREATE TABLE %s (k DOUBLE, label STRING) USING lance", dim));
    spark.sql(
        String.format(
            "INSERT INTO %s VALUES "
                + "(CAST(2.5 AS DOUBLE), 'three'), (CAST(4.5 AS DOUBLE), 'four')",
            dim));
    Dataset<Row> joined =
        spark.sql(
            String.format(
                "SELECT f.id FROM %s f JOIN %s d ON f.d = d.k WHERE length(d.label) = 5",
                fact, dim));
    assertEquals(1, joined.collectAsList().size());
    assertFalse(LanceScanTestHelper.hasLanceRuntimeFilters(joined));
    LanceScan joinedScan = LanceScanTestHelper.extractLanceScan(joined);
    assertNotNull(joinedScan);
    assertEquals(0, joinedScan.pushedPredicates().length);
  }

  @Test
  public void testDecimalZonemapRuntimeFilterPreservesJoinRows() {
    // Lance reports no zonemap bounds for decimals; runtime pruning must keep those zones.
    String fact = defaultCatalog + ".default.decimal_fact_" + suffix();
    String dim = defaultCatalog + ".default.decimal_dim_" + suffix();
    spark.sql("CREATE TABLE " + fact + " (id INT, x DECIMAL(10,2)) USING lance");
    spark.sql("INSERT INTO " + fact + " VALUES (1, 1.23), (2, 4.56)");
    spark.sql("ALTER TABLE " + fact + " CREATE INDEX decimal_idx USING zonemap (x)");
    spark.sql("CREATE TABLE " + dim + " (x DECIMAL(10,2), label STRING) USING lance");
    spark.sql("INSERT INTO " + dim + " VALUES (1.23, 'match'), (7.89, 'other-long')");

    Dataset<Row> joined =
        spark.sql(
            "SELECT f.id FROM "
                + fact
                + " f JOIN "
                + dim
                + " d ON f.x = d.x "
                + "WHERE length(d.label) = 5");
    assertEquals(1, joined.collectAsList().size());
    assertTrue(LanceScanTestHelper.hasLanceRuntimeFilters(joined));
  }

  @Test
  public void testDecimalRuntimeKeyKeepsDigitsADoubleCannotHold() {
    // 9007199254740992.01 has 18 significant digits; as a double it is 9007199254740992, which
    // would match the other row instead.
    String fact = defaultCatalog + ".default.wide_decimal_fact_" + suffix();
    String dim = defaultCatalog + ".default.wide_decimal_dim_" + suffix();
    spark.sql("CREATE TABLE " + fact + " (id INT, x DECIMAL(22,2)) USING lance");
    spark.sql("INSERT INTO " + fact + " VALUES (1, 9007199254740992.00), (2, 9007199254740992.01)");
    spark.sql("ALTER TABLE " + fact + " CREATE INDEX x_idx USING zonemap (x)");
    spark.sql("CREATE TABLE " + dim + " (x DECIMAL(22,2), label STRING) USING lance");
    spark.sql(
        "INSERT INTO " + dim + " VALUES (9007199254740992.01, 'match'), (7.89, 'other-long')");

    Dataset<Row> joined =
        spark.sql(
            "SELECT f.id FROM "
                + fact
                + " f JOIN "
                + dim
                + " d ON f.x = d.x "
                + "WHERE length(d.label) = 5");
    assertEquals(Collections.singletonList(RowFactory.create(2)), joined.collectAsList());
    assertTrue(LanceScanTestHelper.hasLanceRuntimeFilters(joined));
  }

  @Test
  public void testSupplementaryCharacterZonemapRuntimeFilterPreservesJoinRows() {
    // Lance orders string bounds by code point, so U+1F600 is this zone's max, while Java's UTF-16
    // order puts it below U+FFFD.
    String fact = defaultCatalog + ".default.string_fact_" + suffix();
    String dim = defaultCatalog + ".default.string_dim_" + suffix();
    spark.sql("CREATE TABLE " + fact + " (id INT, s STRING) USING lance");
    // One fragment, so that one zone holds both values.
    spark.sql(
        "INSERT INTO "
            + fact
            + " SELECT /*+ COALESCE(1) */ * FROM VALUES (1, '\uFFFD'), (2, '\uD83D\uDE00')"
            + " AS v(id, s)");
    spark.sql("ALTER TABLE " + fact + " CREATE INDEX string_idx USING zonemap (s)");
    spark.sql("CREATE TABLE " + dim + " (s STRING, label STRING) USING lance");
    spark.sql("INSERT INTO " + dim + " VALUES ('\uFFFD', 'match'), ('zz', 'other-long')");

    Dataset<Row> joined =
        spark.sql(
            "SELECT f.id FROM "
                + fact
                + " f JOIN "
                + dim
                + " d ON f.s = d.s "
                + "WHERE length(d.label) = 5");
    assertEquals(1, joined.collectAsList().size());
    assertTrue(LanceScanTestHelper.hasLanceRuntimeFilters(joined));
  }

  @Test
  public void testRuntimeFilteringSkipsColumnsSparkReadsLossily() throws Exception {
    // Spark truncates nanosecond timestamps and Date64 values and reads UInt64 values of 2^63 or
    // more as negative longs, so Lance cannot match them exactly against Spark's join keys.
    String name = "lossy_" + suffix();
    long ts1Seconds = 1718451000L;
    long day1 = LocalDate.of(2024, 6, 15).toEpochDay();
    Schema schema =
        new Schema(
            Arrays.asList(
                new Field("id", FieldType.nullable(new ArrowType.Int(32, true)), null),
                new Field(
                    "ns",
                    FieldType.nullable(new ArrowType.Timestamp(TimeUnit.NANOSECOND, "UTC")),
                    null),
                new Field(
                    "d64", FieldType.nullable(new ArrowType.Date(DateUnit.MILLISECOND)), null),
                new Field("u64", FieldType.nullable(new ArrowType.Int(64, false)), null),
                new Field(
                    "sec",
                    FieldType.nullable(new ArrowType.Timestamp(TimeUnit.SECOND, "UTC")),
                    null)));
    writeArrowTable(
        tempDir.resolve(name + ".lance").toString(),
        schema,
        root -> {
          ((IntVector) root.getVector("id")).setSafe(0, 1);
          ((IntVector) root.getVector("id")).setSafe(1, 2);
          ((TimeStampNanoTZVector) root.getVector("ns"))
              .setSafe(0, ts1Seconds * 1_000_000_000L + 1);
          ((TimeStampNanoTZVector) root.getVector("ns")).setSafe(1, 1_000_000_001L);
          ((DateMilliVector) root.getVector("d64")).setSafe(0, day1 * 86_400_000L + 1);
          ((DateMilliVector) root.getVector("d64")).setSafe(1, 86_400_000L);
          ((UInt8Vector) root.getVector("u64")).setSafe(0, -1L);
          ((UInt8Vector) root.getVector("u64")).setSafe(1, 1L);
          ((TimeStampSecTZVector) root.getVector("sec")).setSafe(0, ts1Seconds);
          ((TimeStampSecTZVector) root.getVector("sec")).setSafe(1, 1L);
        });
    String fact = defaultCatalog + ".default." + name;
    for (String column : new String[] {"ns", "d64", "u64", "sec"}) {
      spark.sql(
          String.format(
              "ALTER TABLE %s CREATE INDEX %s_idx USING zonemap (%s)", fact, column, column));
    }
    String dim = defaultCatalog + ".default.lossy_dim_" + suffix();
    spark.sql(
        "CREATE TABLE " + dim + " (ts TIMESTAMP, dt DATE, u BIGINT, label STRING) USING lance");
    spark.sql(
        String.format(
            "INSERT INTO %s VALUES "
                + "(timestamp_seconds(%d), date_from_unix_date(%d), -1, 'match'), "
                + "(timestamp_seconds(5), date_from_unix_date(5), 5, 'other-long')",
            dim, ts1Seconds, day1));

    Dataset<Row> ordinary = spark.sql("SELECT ns, d64, u64, sec FROM " + fact);
    ordinary.collectAsList();
    LanceScan scan = LanceScanTestHelper.extractLanceScan(ordinary);
    assertNotNull(scan);
    assertArrayEquals(
        new String[] {"sec"},
        Arrays.stream(scan.filterAttributes())
            .map(attribute -> String.join(".", attribute.fieldNames()))
            .toArray());

    String[][] joins = {{"ns", "ts"}, {"d64", "dt"}, {"u64", "u"}, {"sec", "ts"}};
    for (String[] join : joins) {
      Dataset<Row> joined =
          spark.sql(
              String.format(
                  "SELECT f.id FROM %s f JOIN %s d ON f.%s = d.%s WHERE length(d.label) = 5",
                  fact, dim, join[0], join[1]));
      assertEquals(
          Collections.singletonList(RowFactory.create(1)), joined.collectAsList(), join[0]);
    }
  }

  @Test
  public void testRuntimeFilteringSkipsTimeColumns() throws Exception {
    // Below Spark 4.1, Arrow Time reads as LongType nanoseconds, and Lance cannot compare that
    // Int64 key with a Time32 or Time64 column. Spark 4.1+ reads it as TIME, off by default.
    spark.conf().set("spark.sql.timeType.enabled", "true");
    Schema schema =
        new Schema(
            Arrays.asList(
                new Field("id", FieldType.nullable(new ArrowType.Int(32, true)), null),
                new Field(
                    "ms", FieldType.nullable(new ArrowType.Time(TimeUnit.MILLISECOND, 32)), null),
                new Field(
                    "us", FieldType.nullable(new ArrowType.Time(TimeUnit.MICROSECOND, 64)), null),
                new Field(
                    "ns", FieldType.nullable(new ArrowType.Time(TimeUnit.NANOSECOND, 64)), null),
                new Field("label", FieldType.nullable(new ArrowType.Utf8()), null)));
    long fourHoursMs = 4 * 3_600_000L;
    long oneHourMs = 3_600_000L;
    String fact = "time_" + suffix();
    String dim = "time_dim_" + suffix();
    writeArrowTable(
        tempDir.resolve(fact + ".lance").toString(), schema, timeRows(fourHoursMs, oneHourMs));
    writeArrowTable(
        tempDir.resolve(dim + ".lance").toString(), schema, timeRows(fourHoursMs, 2 * oneHourMs));
    fact = defaultCatalog + ".default." + fact;
    dim = defaultCatalog + ".default." + dim;
    for (String column : new String[] {"ms", "us", "ns"}) {
      spark.sql(
          String.format(
              "ALTER TABLE %s CREATE INDEX %s_idx USING zonemap (%s)", fact, column, column));
    }

    Dataset<Row> ordinary = spark.sql("SELECT ms, us, ns FROM " + fact);
    ordinary.collectAsList();
    LanceScan scan = LanceScanTestHelper.extractLanceScan(ordinary);
    assertNotNull(scan);
    assertEquals(0, scan.filterAttributes().length);

    for (String column : new String[] {"ms", "us", "ns"}) {
      Dataset<Row> joined =
          spark.sql(
              String.format(
                  "SELECT f.id FROM %s f JOIN %s d ON f.%s = d.%s WHERE length(d.label) = 5",
                  fact, dim, column, column));
      assertEquals(Collections.singletonList(RowFactory.create(1)), joined.collectAsList(), column);
    }
  }

  private static Consumer<VectorSchemaRoot> timeRows(long matchMs, long otherMs) {
    return root -> {
      ((IntVector) root.getVector("id")).setSafe(0, 1);
      ((IntVector) root.getVector("id")).setSafe(1, 2);
      long[] values = {matchMs, otherMs};
      for (int i = 0; i < 2; i++) {
        ((TimeMilliVector) root.getVector("ms")).setSafe(i, (int) values[i]);
        ((TimeMicroVector) root.getVector("us")).setSafe(i, values[i] * 1_000L);
        ((TimeNanoVector) root.getVector("ns")).setSafe(i, values[i] * 1_000_000L);
      }
      ((VarCharVector) root.getVector("label"))
          .setSafe(0, "match".getBytes(StandardCharsets.UTF_8));
      ((VarCharVector) root.getVector("label"))
          .setSafe(1, "other-long".getBytes(StandardCharsets.UTF_8));
    };
  }

  /**
   * Spark widens UInt8, UInt16 and UInt32 to a larger signed type, so a join key can fall outside
   * what the column stores. Such keys cannot match and are dropped before Lance sees them.
   */
  @Test
  public void testRuntimeKeysOutsideUnsignedRangeAreDropped() throws Exception {
    String name = "unsigned_" + suffix();
    Schema schema =
        new Schema(
            Arrays.asList(
                new Field("id", FieldType.nullable(new ArrowType.Int(32, true)), null),
                new Field("u8", FieldType.nullable(new ArrowType.Int(8, false)), null),
                new Field("u16", FieldType.nullable(new ArrowType.Int(16, false)), null),
                new Field("u32", FieldType.nullable(new ArrowType.Int(32, false)), null)));
    writeArrowTable(
        tempDir.resolve(name + ".lance").toString(),
        schema,
        root -> {
          ((IntVector) root.getVector("id")).setSafe(0, 1);
          ((IntVector) root.getVector("id")).setSafe(1, 2);
          ((UInt1Vector) root.getVector("u8")).setSafe(0, 255);
          ((UInt1Vector) root.getVector("u8")).setSafe(1, 1);
          ((UInt2Vector) root.getVector("u16")).setSafe(0, 65535);
          ((UInt2Vector) root.getVector("u16")).setSafe(1, 1);
          ((UInt4Vector) root.getVector("u32")).setSafe(0, -1);
          ((UInt4Vector) root.getVector("u32")).setSafe(1, 1);
        });
    String fact = defaultCatalog + ".default." + name;
    for (String column : new String[] {"u8", "u16", "u32"}) {
      spark.sql(
          String.format(
              "ALTER TABLE %s CREATE INDEX %s_idx USING btree (%s)", fact, column, column));
    }
    String dim = defaultCatalog + ".default.unsigned_dim_" + suffix();
    spark.sql("CREATE TABLE " + dim + " (s SMALLINT, i INT, b BIGINT, label STRING) USING lance");
    spark.sql(
        "INSERT INTO "
            + dim
            + " VALUES (-1, -1, -1, 'match'), (256, 65536, 4294967296, 'match'), "
            + "(255, 65535, 4294967295, 'match'), (2, 2, 2, 'other-long')");

    String[][] joins = {{"u8", "s"}, {"u16", "i"}, {"u32", "b"}};
    for (String[] join : joins) {
      Dataset<Row> joined =
          spark.sql(
              String.format(
                  "SELECT f.id FROM %s f JOIN %s d ON f.%s = d.%s WHERE length(d.label) = 5",
                  fact, dim, join[0], join[1]));
      assertEquals(
          Collections.singletonList(RowFactory.create(1)), joined.collectAsList(), join[0]);
      Map<String, String> metadata = runtimeMetadata(joined);
      assertEquals("[" + join[0] + "]", metadata.get("runtimeFilterColumns"), join[0]);
      assertEquals("1", metadata.get("runtimeFilterKeyCount"), join[0]);
    }
  }

  @Test
  public void testStoragePartitionedJoinCoexistsWithRuntimeFiltering() {
    String fact = createFact(defaultCatalog, true, true);
    String dim = createDimension(defaultCatalog, true);

    Dataset<Row> joined =
        spark.sql(
            String.format(
                "SELECT f.id FROM %s f JOIN %s d ON f.k = d.k " + "WHERE length(d.label) = 5",
                fact, dim));

    assertEquals(9, joined.collectAsList().size());
    assertRuntimePruned(joined);
    LanceScan scan = LanceScanTestHelper.extractRuntimeFilteredLanceScan(joined);
    assertNotNull(scan);
    assertInstanceOf(KeyGroupedPartitioning.class, scan.outputPartitioning());
  }

  @Test
  public void testRuntimeFilterDoesNotRunBeforeAPushedOffset() {
    // Spark keeps no Offset node once the offset is pushed, so a runtime filter would run in Lance
    // before the offset and skip k = 1 instead of k = 0.
    String fact = defaultCatalog + ".default.offset_fact_" + suffix();
    String dim = defaultCatalog + ".default.offset_dim_" + suffix();
    spark.sql("CREATE TABLE " + fact + " (k INT) USING lance");
    // One fragment, as offset pushdown requires.
    spark.sql(
        "INSERT INTO " + fact + " SELECT /*+ COALESCE(1) */ * FROM VALUES (0), (1), (2) AS v(k)");
    spark.sql("ALTER TABLE " + fact + " CREATE INDEX k_idx USING btree (k)");
    spark.sql("CREATE TABLE " + dim + " (k INT, label STRING) USING lance");
    spark.sql("INSERT INTO " + dim + " VALUES (1, 'match'), (2, 'match'), (0, 'other-long')");

    Dataset<Row> joined =
        spark.sql(
            "SELECT f.k FROM (SELECT k FROM "
                + fact
                + " OFFSET 1) f JOIN "
                + dim
                + " d ON f.k = d.k WHERE length(d.label) = 5 ORDER BY f.k");
    assertEquals(Arrays.asList(RowFactory.create(1), RowFactory.create(2)), joined.collectAsList());
  }

  @Test
  public void testPushedCountStarAgreesWithShardingPruning() {
    // The zonemap on x covers only the first fragment, so zonemap pruning keeps the second, while
    // its sharding key k = 2 rules it out. Had the scan planned no partition, Spark would compute
    // count(*) + 1 as 0.
    String table = defaultCatalog + ".default.count_" + suffix();
    spark.sql("CREATE TABLE " + table + " (k INT, x INT) USING lance PARTITIONED BY (k)");
    spark.sql("INSERT INTO " + table + " VALUES (1, 1)");
    spark.sql("ALTER TABLE " + table + " CREATE INDEX x_idx USING zonemap (x)");
    spark.sql("INSERT INTO " + table + " VALUES (2, 2)");
    spark.sql("ALTER TABLE " + table + " CREATE INDEX k_idx USING zonemap (k)");
    assertEquals(
        Collections.singletonList(RowFactory.create(1L)),
        spark
            .sql(
                "SELECT count(*) + 1 FROM "
                    + table
                    + " WHERE (k = 7 AND x = 1) OR (k = 8 AND x = 2)")
            .collectAsList());
  }

  @Test
  public void testRowIdPruningShrinksEstimatedStatistics() {
    for (boolean stableRowIds : new boolean[] {false, true}) {
      String fact = createFact(defaultCatalog, false, false, stableRowIds);
      long targetRowId =
          spark.sql("SELECT _rowid FROM " + fact + " WHERE id = 30").first().getLong(0);

      Dataset<Row> unfiltered = spark.sql("SELECT id, payload FROM " + fact);
      unfiltered.collectAsList();
      LanceScan unfilteredScan = LanceScanTestHelper.extractLanceScan(unfiltered);
      assertNotNull(unfilteredScan);

      Dataset<Row> filtered =
          spark.sql("SELECT id, payload FROM " + fact + " WHERE _rowid = " + targetRowId);
      filtered.collectAsList();
      LanceScan filteredScan = LanceScanTestHelper.extractLanceScan(filtered);
      assertNotNull(filteredScan);

      long fullRows = unfilteredScan.estimateStatistics().numRows().getAsLong();
      long prunedRows = filteredScan.estimateStatistics().numRows().getAsLong();
      long fullBytes = unfilteredScan.estimateStatistics().sizeInBytes().getAsLong();
      long prunedBytes = filteredScan.estimateStatistics().sizeInBytes().getAsLong();

      assertTrue(
          prunedRows < fullRows,
          "Expected _rowid pruning to lower estimated rows (stableRowIds="
              + stableRowIds
              + "): full="
              + fullRows
              + ", pruned="
              + prunedRows);
      assertTrue(
          prunedBytes < fullBytes,
          "Expected _rowid pruning to lower estimated bytes (stableRowIds="
              + stableRowIds
              + "): full="
              + fullBytes
              + ", pruned="
              + prunedBytes);
    }
  }

  private Dataset<Row> joinOnCapturedRowIds(String fact) {
    return joinOnCapturedRowIds(fact, false);
  }

  private Dataset<Row> joinOnCapturedRowIds(String fact, boolean withNegativeKey) {
    spark.conf().set("spark.sql.adaptive.enabled", "true");
    spark.conf().unset("spark.sql.optimizer.dynamicPartitionPruning.reuseBroadcastOnly");
    spark.conf().unset("spark.sql.optimizer.dynamicPartitionPruning.fallbackFilterRatio");
    spark.conf().unset("spark.sql.autoBroadcastJoinThreshold");
    String capturedPath = tempDir.resolve("captured_rowids_" + suffix()).toString();
    spark.sql("SELECT _rowid AS rid, k FROM " + fact).write().parquet(capturedPath);
    if (withNegativeKey) {
      spark
          .sql("SELECT CAST(-1 AS BIGINT) AS rid, 3 AS k")
          .write()
          .mode("append")
          .parquet(capturedPath);
    }
    spark.read().parquet(capturedPath).createOrReplaceTempView("captured_rowids");
    return spark.sql(
        "SELECT /*+ BROADCAST(c) */ f.id, f.payload FROM "
            + fact
            + " f JOIN captured_rowids c ON f._rowid = c.rid WHERE c.k = 3");
  }

  protected String createFact(String catalog, boolean indexed, boolean partitioned) {
    return createFact(catalog, indexed, partitioned, null);
  }

  protected String createFact(
      String catalog, boolean indexed, boolean partitioned, Boolean stableRowIds) {
    String table = catalog + ".default.fact_" + suffix();
    String stableRowIdsProp =
        stableRowIds == null
            ? ""
            : " TBLPROPERTIES ('enable_stable_row_ids' = '" + stableRowIds + "')";
    spark.sql(
        String.format(
            "CREATE TABLE %s (id INT, k INT, payload STRING) USING lance%s%s",
            table, partitioned ? " PARTITIONED BY (k)" : "", stableRowIdsProp));
    for (int key = 0; key < 5; key++) {
      int currentKey = key;
      String values =
          java.util.stream.IntStream.range(0, ROWS_PER_KEY)
              .mapToObj(
                  offset ->
                      String.format(
                          "(%d, %d, 'v_%d_%d')",
                          currentKey * 10 + offset, currentKey, currentKey, offset))
              .collect(Collectors.joining(","));
      spark.sql(String.format("INSERT INTO %s VALUES %s", table, values));
    }
    if (indexed) {
      spark.sql(String.format("ALTER TABLE %s CREATE INDEX k_idx USING zonemap (k)", table));
    }
    return table;
  }

  private String createDimension(String catalog, boolean partitioned) {
    String table = catalog + ".default.dim_" + suffix();
    spark.sql(
        String.format(
            "CREATE TABLE %s (k INT, keep BOOLEAN, label STRING) USING lance%s",
            table, partitioned ? " PARTITIONED BY (k)" : ""));
    spark.sql(
        String.format(
            "INSERT INTO %s VALUES "
                + "(1, true, 'one_a'),"
                + "(1, true, 'one_b'),"
                + "(3, true, 'three'),"
                + "(4, false, 'four'),"
                + "(NULL, true, 'null')",
            table));
    if (partitioned) {
      spark.sql(String.format("ALTER TABLE %s CREATE INDEX k_idx USING zonemap (k)", table));
    }
    return table;
  }

  private static void writeArrowTable(String uri, Schema schema, Consumer<VectorSchemaRoot> rows)
      throws Exception {
    BufferAllocator allocator = LanceRuntime.allocator();
    try (VectorSchemaRoot root = VectorSchemaRoot.create(schema, allocator)) {
      root.allocateNew();
      rows.accept(root);
      root.setRowCount(2);
      ByteArrayOutputStream bytes = new ByteArrayOutputStream();
      try (ArrowStreamWriter writer = new ArrowStreamWriter(root, null, bytes)) {
        writer.start();
        writer.writeBatch();
        writer.end();
      }
      try (ArrowStreamReader reader =
              new ArrowStreamReader(new ByteArrayInputStream(bytes.toByteArray()), allocator);
          ArrowArrayStream stream = ArrowArrayStream.allocateNew(allocator)) {
        Data.exportArrayStream(allocator, reader, stream);
        // One row per fragment, so pruning has a fragment to drop.
        org.lance.Dataset.write().stream(stream).uri(uri).maxRowsPerFile(1).execute().close();
      }
    }
  }

  protected void assertRuntimePruned(Dataset<Row> dataset) {
    assertTrue(
        LanceScanTestHelper.hasLanceRuntimeFilters(dataset),
        dataset.queryExecution().executedPlan().toString());
    Map<String, String> metadata = runtimeMetadata(dataset);
    assertNotEquals("[]", metadata.get("runtimeFilterColumns"));
    assertTrue(
        Integer.parseInt(metadata.get("numPartitions"))
            < Integer.parseInt(metadata.get("originalFragmentCount")));
  }

  protected Map<String, String> runtimeMetadata(Dataset<Row> dataset) {
    Map<String, String> metadata =
        LanceScanTestHelper.extractRuntimeFilteredLanceScanMetadata(dataset);
    assertNotNull(metadata, dataset.queryExecution().executedPlan().toString());
    return metadata;
  }

  private void configureCatalog(String catalog, String... option) {
    spark.conf().set("spark.sql.catalog." + catalog, "org.lance.spark.LanceNamespaceSparkCatalog");
    spark.conf().set("spark.sql.catalog." + catalog + ".impl", "dir");
    spark.conf().set("spark.sql.catalog." + catalog + ".root", tempDir.toString());
    spark.conf().set("spark.sql.catalog." + catalog + ".single_level_ns", "true");
    if (option.length == 2) {
      spark.conf().set("spark.sql.catalog." + catalog + "." + option[0], option[1]);
    }
  }

  protected static String suffix() {
    return UUID.randomUUID().toString().replace("-", "");
  }

  private static String sqlIdentifier(String identifier) {
    return "`" + identifier.replace("`", "``") + "`";
  }
}
