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
package org.lance.spark.join;

import org.lance.spark.LanceDataSource;
import org.lance.spark.LanceSparkReadOptions;
import org.lance.spark.TestUtils;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Integration tests for fragment-aware join optimization.
 *
 * <p>Target join condition: A.origin_row_id = B._rowid
 *
 * <p>Two scenarios:
 *
 * <ol>
 *   <li>Non-stable rowid (default): _rowid = _rowaddr, fragment ID extracted via rowid >>> 32
 *   <li>Stable rowid: Requires RowIdIndex lookup (TODO: not yet implemented)
 * </ol>
 */
public abstract class BaseFragmentAwareJoinTest {
  private static SparkSession spark;
  private static String dbPath;
  private static final String SRID_CATALOG = "lance_srid";

  @TempDir static Path tempDir;

  @BeforeAll
  static void setup() {
    spark =
        SparkSession.builder()
            .appName("fragment-aware-join-test")
            .master("local[4]")
            .config("spark.sql.catalog.lance", "org.lance.spark.LanceNamespaceSparkCatalog")
            .config(
                "spark.sql.catalog." + SRID_CATALOG, "org.lance.spark.LanceNamespaceSparkCatalog")
            .config("spark.sql.catalog." + SRID_CATALOG + ".impl", "dir")
            .config("spark.sql.catalog." + SRID_CATALOG + ".root", tempDir.toString())
            .config(
                "spark.sql.extensions", "org.lance.spark.extensions.LanceSparkSessionExtensions")
            .getOrCreate();
    spark.sql("CREATE NAMESPACE IF NOT EXISTS " + SRID_CATALOG + ".default");
    dbPath = TestUtils.TestTable1Config.dbPath;
  }

  @AfterAll
  static void tearDown() {
    if (spark != null) {
      spark.stop();
    }
  }

  /**
   * Test join on _rowid column.
   *
   * <p>Join condition: A.origin_row_id = B._rowid
   *
   * <p>For non-stable rowid datasets, _rowid = _rowaddr, so fragment ID can be extracted directly.
   */
  @Test
  public void testJoinOnRowId() {
    // Load the Lance table
    Dataset<Row> lanceTable =
        spark
            .read()
            .format(LanceDataSource.name)
            .option(
                LanceSparkReadOptions.CONFIG_DATASET_URI,
                TestUtils.getDatasetUri(dbPath, TestUtils.TestTable1Config.datasetName))
            .load();

    // Create a reference table with origin_row_id column that stores _rowid values
    // This simulates the use case: A.origin_row_id = B._rowid
    lanceTable.selectExpr("x", "y", "_rowid").createOrReplaceTempView("lance_b");

    // Create table A with a reference column (origin_row_id = B._rowid)
    Dataset<Row> tableA =
        lanceTable.selectExpr("x as orig_x", "y as orig_y", "_rowid as origin_row_id");
    tableA.createOrReplaceTempView("table_a");

    // Perform join: A.origin_row_id = B._rowid
    Dataset<Row> joined =
        spark.sql(
            "SELECT a.orig_x, a.orig_y, b.x, b.y "
                + "FROM table_a a "
                + "JOIN lance_b b ON a.origin_row_id = b._rowid");

    // Verify that optimizer is applied (for non-stable rowid)
    String queryPlan = joined.queryExecution().optimizedPlan().toString();
    System.out.println("=== Optimized Plan for origin_row_id = _rowid join ===");
    System.out.println(queryPlan);

    assertTrue(
        queryPlan.contains("RepartitionByExpression") || queryPlan.contains("_lance_frag_id"),
        "Query plan should contain RepartitionByExpression or fragment ID column. Plan: "
            + queryPlan);

    // Verify results
    List<Row> results = joined.collectAsList();
    assertFalse(results.isEmpty(), "Join should return results");

    // Verify data integrity
    for (Row row : results) {
      assertEquals(row.getLong(0), row.getLong(2), "orig_x should equal x");
      assertEquals(row.getLong(1), row.getLong(3), "orig_y should equal y");
    }
  }

  /**
   * Test join on _rowid with filter.
   *
   * <p>Join condition: A.origin_row_id = B._rowid WHERE some_filter
   */
  @Test
  public void testJoinOnRowIdWithFilter() {
    Dataset<Row> lanceTable =
        spark
            .read()
            .format(LanceDataSource.name)
            .option(
                LanceSparkReadOptions.CONFIG_DATASET_URI,
                TestUtils.getDatasetUri(dbPath, TestUtils.TestTable1Config.datasetName))
            .load();

    // Create views
    lanceTable.selectExpr("x", "y", "_rowid").createOrReplaceTempView("lance_filter_b");

    // Create table A with filtered subset
    Dataset<Row> tableA =
        lanceTable.filter("x > 1").selectExpr("x as orig_x", "_rowid as origin_row_id");
    tableA.createOrReplaceTempView("table_filter_a");

    // Join
    Dataset<Row> joined =
        spark.sql(
            "SELECT a.orig_x, b.x, b.y "
                + "FROM table_filter_a a "
                + "JOIN lance_filter_b b ON a.origin_row_id = b._rowid");

    List<Row> results = joined.collectAsList();
    assertFalse(results.isEmpty(), "Join should return results");

    // All results should satisfy filter
    for (Row row : results) {
      assertTrue(row.getLong(0) > 1, "orig_x should be > 1");
    }
  }

  /** Test fragment ID extraction from _rowid. */
  @Test
  public void testFragmentIdExtraction() {
    Dataset<Row> lanceTable =
        spark
            .read()
            .format(LanceDataSource.name)
            .option(
                LanceSparkReadOptions.CONFIG_DATASET_URI,
                TestUtils.getDatasetUri(dbPath, TestUtils.TestTable1Config.datasetName))
            .load();

    // Manually extract fragment ID using SQL expression
    Dataset<Row> withFragId =
        lanceTable.selectExpr("x", "y", "_rowid", "shiftright(_rowid, 32) as frag_id");

    List<Row> results = withFragId.collectAsList();
    assertFalse(results.isEmpty(), "Should have results");

    // Verify fragment ID extraction
    for (Row row : results) {
      long rowId = row.getLong(2);
      long fragId = row.getLong(3);

      int expectedFragId = FragmentAwareJoinUtils.extractFragmentId(rowId);
      assertEquals(expectedFragId, fragId, "Fragment ID extraction should match");
    }
  }

  /** Test that metadata columns are available. */
  @Test
  public void testMetadataColumnsAvailable() {
    Dataset<Row> lanceTable =
        spark
            .read()
            .format(LanceDataSource.name)
            .option(
                LanceSparkReadOptions.CONFIG_DATASET_URI,
                TestUtils.getDatasetUri(dbPath, TestUtils.TestTable1Config.datasetName))
            .load();

    // Verify that metadata columns are available
    Dataset<Row> withMetadata = lanceTable.selectExpr("x", "_rowid", "_rowaddr", "_fragid");

    List<Row> results = withMetadata.collectAsList();
    assertFalse(results.isEmpty(), "Should have results with metadata columns");

    // Verify that metadata columns contain valid values
    for (Row row : results) {
      long rowId = row.getLong(1);
      long rowAddr = row.getLong(2);
      int fragId = row.getInt(3);

      assertTrue(rowAddr >= 0, "Row address should be non-negative");
      assertTrue(fragId >= 0, "Fragment ID should be non-negative");
    }
  }

  /** Test join with explicit FRAGMENT_AWARE_JOIN hint. */
  @Test
  public void testJoinWithHint() {
    Dataset<Row> lanceTable =
        spark
            .read()
            .format(LanceDataSource.name)
            .option(
                LanceSparkReadOptions.CONFIG_DATASET_URI,
                TestUtils.getDatasetUri(dbPath, TestUtils.TestTable1Config.datasetName))
            .load();

    // Create views
    lanceTable.selectExpr("x", "y", "_rowid").createOrReplaceTempView("lance_hint_b");

    Dataset<Row> tableA = lanceTable.filter("x > 1").selectExpr("x", "_rowid as origin_row_id");
    tableA.createOrReplaceTempView("table_hint_a");

    // Use SQL with explicit hint
    Dataset<Row> joined =
        spark.sql(
            "SELECT /*+ FRAGMENT_AWARE_JOIN(b) */ a.x, b.x as bx, b.y "
                + "FROM table_hint_a a "
                + "JOIN lance_hint_b b ON a.origin_row_id = b._rowid");

    List<Row> results = joined.collectAsList();
    assertFalse(results.isEmpty(), "Join with hint should return results");
  }

  /** Test that non-rowid joins are NOT optimized. */
  @Test
  public void testNonRowIdJoinNotOptimized() {
    Dataset<Row> lanceTable =
        spark
            .read()
            .format(LanceDataSource.name)
            .option(
                LanceSparkReadOptions.CONFIG_DATASET_URI,
                TestUtils.getDatasetUri(dbPath, TestUtils.TestTable1Config.datasetName))
            .load();

    lanceTable.createOrReplaceTempView("lance_noopt_a");
    lanceTable.filter("x > 1").selectExpr("x", "y").createOrReplaceTempView("lance_noopt_b");

    // Join on regular column 'x', not on _rowid
    Dataset<Row> joined =
        spark.sql(
            "SELECT a.x, a.y " + "FROM lance_noopt_a a " + "JOIN lance_noopt_b b ON a.x = b.x");

    String optimizedPlan = joined.queryExecution().optimizedPlan().toString();
    System.out.println("=== Optimized Plan for regular column join ===");
    System.out.println(optimizedPlan);

    // This should NOT contain fragment-aware optimization
    assertFalse(
        optimizedPlan.contains("_lance_frag_id"),
        "Regular column join should NOT trigger fragment-aware optimization");

    List<Row> results = joined.collectAsList();
    assertFalse(results.isEmpty(), "Regular join should return results");
  }

  /** Test fragment ID extraction expression matches native _fragid. */
  @Test
  public void testFragmentIdExtractionExpression() {
    Dataset<Row> lanceTable =
        spark
            .read()
            .format(LanceDataSource.name)
            .option(
                LanceSparkReadOptions.CONFIG_DATASET_URI,
                TestUtils.getDatasetUri(dbPath, TestUtils.TestTable1Config.datasetName))
            .load();

    // Manually extract fragment ID and compare with _fragid
    Dataset<Row> withExtractedFragId =
        lanceTable.selectExpr("_rowid", "_fragid", "shiftright(_rowid, 32) as extracted_frag_id");

    List<Row> results = withExtractedFragId.collectAsList();
    assertFalse(results.isEmpty(), "Should have results");

    // Verify that extracted fragment ID matches the native _fragid
    for (Row row : results) {
      long rowId = row.getLong(0);
      int nativeFragId = row.getInt(1);
      long extractedFragId = row.getLong(2);

      assertEquals(
          nativeFragId,
          extractedFragId,
          String.format(
              "Extracted fragment ID (%d) should match native _fragid (%d) for rowid %d",
              extractedFragId, nativeFragId, rowId));

      // Also verify using the utility method
      int utilFragId = FragmentAwareJoinUtils.extractFragmentId(rowId);
      assertEquals(
          nativeFragId,
          utilFragId,
          String.format(
              "Utility extracted fragment ID (%d) should match native _fragid (%d)",
              utilFragId, nativeFragId));
    }
  }

  /** Test that _rowid based fragment ID extraction works for non-stable rowid datasets. */
  @Test
  public void testRowIdEqualsRowAddrForNonStableRowId() {
    // For non-stable rowid datasets (default), _rowid should equal _rowaddr
    Dataset<Row> lanceTable =
        spark
            .read()
            .format(LanceDataSource.name)
            .option(
                LanceSparkReadOptions.CONFIG_DATASET_URI,
                TestUtils.getDatasetUri(dbPath, TestUtils.TestTable1Config.datasetName))
            .load();

    Dataset<Row> withBoth = lanceTable.selectExpr("x", "_rowid", "_rowaddr");

    List<Row> results = withBoth.collectAsList();
    assertFalse(results.isEmpty(), "Should have results");

    // For non-stable rowid, _rowid should equal _rowaddr
    // Note: If dataset has stable rowid enabled, this assertion may fail
    for (Row row : results) {
      long rowId = row.getLong(1);
      long rowAddr = row.getLong(2);

      // For default (non-stable) rowid mode, _rowid = _rowaddr
      assertEquals(
          rowId,
          rowAddr,
          "For non-stable rowid datasets, _rowid should equal _rowaddr. "
              + "If this fails, the test dataset may have stable rowid enabled.");
    }
  }

  private String createMultiFragmentTable(String tableName, boolean stableRowIds) {
    String fullTable = SRID_CATALOG + ".default." + tableName;
    String props = stableRowIds ? " TBLPROPERTIES ('enable_stable_row_ids' = 'true')" : "";
    spark.sql(
        String.format("CREATE TABLE %s (id INT, val STRING) USING lance%s", fullTable, props));
    spark.sql(String.format("INSERT INTO %s VALUES (1, 'a'), (2, 'b'), (3, 'c')", fullTable));
    spark.sql(String.format("INSERT INTO %s VALUES (4, 'd'), (5, 'e'), (6, 'f')", fullTable));
    return fullTable;
  }

  /**
   * Test that _rowid joins on stable row ID tables skip fragment-aware join optimization and return
   * correct results even after compaction when _rowid != _rowaddr.
   */
  @Test
  public void testRowIdJoinSkippedOnStableRowIdTableAfterCompaction() {
    String table = createMultiFragmentTable("stable_rowid_compact", true);

    // Materialize original _rowid values before compaction
    String capturedPath = tempDir.resolve("captured_stable_rowids").toString();
    spark
        .sql(String.format("SELECT id AS orig_id, _rowid AS origin_row_id FROM %s", table))
        .write()
        .parquet(capturedPath);
    spark.read().parquet(capturedPath).createOrReplaceTempView("captured_stable_a");

    // Compact multiple fragments so physical row addresses change while logical _rowid is preserved
    spark.sql(String.format("OPTIMIZE %s", table)).collect();

    List<Row> postCompactMeta =
        spark
            .sql(String.format("SELECT id, _rowid, _rowaddr FROM %s ORDER BY id", table))
            .collectAsList();
    assertEquals(6, postCompactMeta.size());
    assertTrue(
        postCompactMeta.stream().anyMatch(r -> r.getLong(1) != r.getLong(2)),
        "Expected _rowid != _rowaddr after compaction on stable row ID table");

    // 1. _rowid on right side
    Dataset<Row> joinedRight =
        spark.sql(
            String.format(
                "SELECT a.orig_id, b.id, b.val FROM captured_stable_a a "
                    + "JOIN %s b ON a.origin_row_id = b._rowid ORDER BY b.id",
                table));
    String rightPlan = joinedRight.queryExecution().optimizedPlan().toString();
    assertFalse(
        rightPlan.contains("_lance_frag_id"),
        "Stable row ID table _rowid join should skip fragment-aware optimization. Plan: "
            + rightPlan);
    List<Row> rightRows = joinedRight.collectAsList();
    assertEquals(6, rightRows.size());
    for (Row row : rightRows) {
      assertEquals(row.getInt(0), row.getInt(1));
    }

    // 2. _rowid on left side
    Dataset<Row> joinedLeft =
        spark.sql(
            String.format(
                "SELECT b.id, a.orig_id FROM %s b "
                    + "JOIN captured_stable_a a ON b._rowid = a.origin_row_id ORDER BY b.id",
                table));
    String leftPlan = joinedLeft.queryExecution().optimizedPlan().toString();
    assertFalse(
        leftPlan.contains("_lance_frag_id"),
        "Stable row ID table _rowid join (left side) should skip optimization. Plan: " + leftPlan);
    assertEquals(6, joinedLeft.collectAsList().size());

    // 3. Even with explicit FRAGMENT_AWARE_JOIN hint, _rowid on stable table must skip
    Dataset<Row> joinedHint =
        spark.sql(
            String.format(
                "SELECT /*+ FRAGMENT_AWARE_JOIN(b) */ a.orig_id, b.id FROM captured_stable_a a "
                    + "JOIN %s b ON a.origin_row_id = b._rowid",
                table));
    String hintPlan = joinedHint.queryExecution().optimizedPlan().toString();
    assertFalse(
        hintPlan.contains("_lance_frag_id"),
        "Stable row ID table _rowid join should skip optimization even with hint. Plan: "
            + hintPlan);
    assertEquals(6, joinedHint.collectAsList().size());
  }

  /**
   * Test that _rowaddr joins on stable row ID tables STILL use fragment-aware join optimization
   * because _rowaddr always encodes the fragment ID in its upper 32 bits.
   */
  @Test
  public void testRowAddrJoinKeptOnStableRowIdTable() {
    String table = createMultiFragmentTable("stable_rowaddr_join", true);
    spark.sql(String.format("OPTIMIZE %s", table)).collect();

    String capturedPath = tempDir.resolve("captured_stable_rowaddrs").toString();
    spark
        .sql(String.format("SELECT id AS orig_id, _rowaddr AS origin_row_addr FROM %s", table))
        .write()
        .parquet(capturedPath);
    spark.read().parquet(capturedPath).createOrReplaceTempView("captured_stable_addr");

    Dataset<Row> joined =
        spark.sql(
            String.format(
                "SELECT a.orig_id, b.id, b.val FROM captured_stable_addr a "
                    + "JOIN %s b ON a.origin_row_addr = b._rowaddr ORDER BY b.id",
                table));

    String plan = joined.queryExecution().optimizedPlan().toString();
    assertTrue(
        plan.contains("_lance_frag_id") && plan.contains("RepartitionByExpression"),
        "_rowaddr join on stable row ID table should keep fragment-aware optimization. Plan: "
            + plan);

    List<Row> rows = joined.collectAsList();
    assertEquals(6, rows.size());
    for (Row row : rows) {
      assertEquals(row.getInt(0), row.getInt(1));
    }
  }

  /** Test that _rowid joins on non-stable multi-fragment tables still use the optimization. */
  @Test
  public void testRowIdJoinKeptOnNonStableMultiFragmentTable() {
    String table = createMultiFragmentTable("non_stable_rowid_join", false);

    String capturedPath = tempDir.resolve("captured_non_stable_rowids").toString();
    spark
        .sql(String.format("SELECT id AS orig_id, _rowid AS origin_row_id FROM %s", table))
        .write()
        .parquet(capturedPath);
    spark.read().parquet(capturedPath).createOrReplaceTempView("captured_non_stable");

    Dataset<Row> joined =
        spark.sql(
            String.format(
                "SELECT a.orig_id, b.id, b.val FROM captured_non_stable a "
                    + "JOIN %s b ON a.origin_row_id = b._rowid ORDER BY b.id",
                table));

    String plan = joined.queryExecution().optimizedPlan().toString();
    assertTrue(
        plan.contains("_lance_frag_id") && plan.contains("RepartitionByExpression"),
        "_rowid join on non-stable table should keep fragment-aware optimization. Plan: " + plan);

    List<Row> rows = joined.collectAsList();
    assertEquals(6, rows.size());
    for (Row row : rows) {
      assertEquals(row.getInt(0), row.getInt(1));
    }
  }

  /**
   * Test joins involving both a stable row ID table and a non-stable table on both sides of the
   * join condition.
   */
  @Test
  public void testMixedStableAndNonStableTables() {
    String stableTable = createMultiFragmentTable("mixed_stable", true);
    String nonStableTable = createMultiFragmentTable("mixed_non_stable", false);

    // Compute exact expected matches from the intersection of _rowid values in both tables
    Set<Long> stableRowIds =
        spark.sql("SELECT _rowid FROM " + stableTable).collectAsList().stream()
            .map(r -> r.getLong(0))
            .collect(Collectors.toSet());
    long expectedMatches =
        spark.sql("SELECT _rowid FROM " + nonStableTable).collectAsList().stream()
            .map(r -> r.getLong(0))
            .filter(stableRowIds::contains)
            .count();
    assertTrue(expectedMatches > 0, "Expected at least one overlapping _rowid (row 0)");

    // 1. stable._rowid = non_stable._rowid -> skip
    Dataset<Row> leftStable =
        spark.sql(
            String.format(
                "SELECT s.id, n.id FROM %s s JOIN %s n ON s._rowid = n._rowid",
                stableTable, nonStableTable));
    String leftStablePlan = leftStable.queryExecution().optimizedPlan().toString();
    assertFalse(
        leftStablePlan.contains("_lance_frag_id"),
        "Join with stable table _rowid on left should skip optimization. Plan: " + leftStablePlan);
    assertEquals(expectedMatches, leftStable.collectAsList().size());

    // 2. non_stable._rowid = stable._rowid -> skip
    Dataset<Row> rightStable =
        spark.sql(
            String.format(
                "SELECT n.id, s.id FROM %s n JOIN %s s ON n._rowid = s._rowid",
                nonStableTable, stableTable));
    String rightStablePlan = rightStable.queryExecution().optimizedPlan().toString();
    assertFalse(
        rightStablePlan.contains("_lance_frag_id"),
        "Join with stable table _rowid on right should skip optimization. Plan: "
            + rightStablePlan);
    assertEquals(expectedMatches, rightStable.collectAsList().size());

    // 3. Aliased _rowid from stable table joined with non-stable _rowid -> skip
    Dataset<Row> aliasedStable =
        spark.sql(
            String.format(
                "SELECT a.origin_row_id, n.id "
                    + "FROM (SELECT _rowid AS origin_row_id FROM %s) a "
                    + "JOIN %s n ON a.origin_row_id = n._rowid",
                stableTable, nonStableTable));
    String aliasedPlan = aliasedStable.queryExecution().optimizedPlan().toString();
    assertFalse(
        aliasedPlan.contains("_lance_frag_id"),
        "Join with aliased stable table _rowid should skip optimization. Plan: " + aliasedPlan);
    assertEquals(expectedMatches, aliasedStable.collectAsList().size());

    // 4. Regular column on a stable table storing non-stable table's _rowid -> keep optimization
    String stableWithRefCol = SRID_CATALOG + ".default.mixed_stable_with_ref";
    spark.sql(
        String.format(
            "CREATE TABLE %s (id INT, saved_rowid BIGINT) USING lance "
                + "TBLPROPERTIES ('enable_stable_row_ids' = 'true')",
            stableWithRefCol));
    spark.sql(
        String.format(
            "INSERT INTO %s SELECT id, _rowid FROM %s", stableWithRefCol, nonStableTable));

    Dataset<Row> regularColJoin =
        spark.sql(
            String.format(
                "SELECT s.id, n.id, n.val FROM %s s "
                    + "JOIN %s n ON s.saved_rowid = n._rowid ORDER BY n.id",
                stableWithRefCol, nonStableTable));
    String regularColPlan = regularColJoin.queryExecution().optimizedPlan().toString();
    assertTrue(
        regularColPlan.contains("_lance_frag_id")
            && regularColPlan.contains("RepartitionByExpression"),
        "Joining regular column of stable table against non-stable _rowid should keep "
            + "optimization. Plan: "
            + regularColPlan);
    Map<Integer, String> resultMap =
        regularColJoin.collectAsList().stream()
            .collect(Collectors.toMap(r -> r.getInt(1), r -> r.getString(2)));
    assertEquals(6, resultMap.size());
    assertEquals("a", resultMap.get(1));
    assertEquals("f", resultMap.get(6));
  }
}
