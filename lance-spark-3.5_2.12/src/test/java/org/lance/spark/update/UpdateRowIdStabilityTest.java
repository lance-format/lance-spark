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
package org.lance.spark.update;

import org.lance.Dataset;
import org.lance.Transaction;
import org.lance.operation.Update;
import org.lance.spark.LanceDataset;
import org.lance.spark.LanceSparkReadOptions;
import org.lance.spark.clustering.ClusteringSchemesTest.TestProvider;
import org.lance.spark.utils.FieldPathUtils;
import org.lance.spark.utils.Utils;

import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.catalog.TableCatalog;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.URISyntaxException;
import java.net.URL;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Verifies that SQL UPDATE on a Lance table with stable row IDs preserves _rowid values. Uses the
 * native DeltaWriter.update() path with task-level RowIdMeta attachment. Also checks that indexed
 * filters stay correct after UPDATE and MERGE rewrite rows on such a table.
 */
public class UpdateRowIdStabilityTest {
  private SparkSession spark;
  private String catalogName = "lance_ns";
  private String tableName;
  private String fullTableName;

  @TempDir private Path tempDir;

  @BeforeEach
  void setup() {
    spark =
        SparkSession.builder()
            .appName("update-rowid-stability-test")
            .master("local")
            .config(
                "spark.sql.catalog." + catalogName, "org.lance.spark.LanceNamespaceSparkCatalog")
            .config("spark.sql.defaultCatalog", catalogName)
            .config("spark.sql.catalog." + catalogName + ".impl", "dir")
            .config("spark.sql.catalog." + catalogName + ".root", tempDir.toString())
            .config(
                "spark.sql.extensions", "org.lance.spark.extensions.LanceSparkSessionExtensions")
            .getOrCreate();

    spark.sql("CREATE NAMESPACE IF NOT EXISTS " + catalogName + ".default");

    tableName = "rowid_stability_" + System.nanoTime();
    fullTableName = catalogName + ".default." + tableName;
  }

  @AfterEach
  void tearDown() {
    if (spark != null) {
      spark.stop();
    }
  }

  @Test
  public void testUpdatePreservesRowIdSingleFragment() {
    spark.sql(
        "CREATE TABLE "
            + fullTableName
            + " (id INT NOT NULL, name STRING, value INT)"
            + " TBLPROPERTIES ('enable_stable_row_ids' = 'true')");

    spark.sql(
        "INSERT INTO "
            + fullTableName
            + " VALUES (1, 'Alice', 100), (2, 'Bob', 200), (3, 'Charlie', 300)");

    Map<Integer, Long> rowIdsBefore = readRowIds();
    assertFalse(rowIdsBefore.isEmpty());

    spark.sql("UPDATE " + fullTableName + " SET value = value + 1 WHERE value >= 200");

    Map<Integer, Long> rowIdsAfter = readRowIds();

    for (Map.Entry<Integer, Long> entry : rowIdsBefore.entrySet()) {
      assertEquals(
          entry.getValue(),
          rowIdsAfter.get(entry.getKey()),
          "rowId changed for id=" + entry.getKey());
    }

    verifyDataValues(Map.of(1, 100, 2, 201, 3, 301));
  }

  @Test
  public void testUpdatePreservesRowIdMultipleFragments() {
    spark.sql(
        "CREATE TABLE "
            + fullTableName
            + " (id INT NOT NULL, name STRING, value INT)"
            + " TBLPROPERTIES ('enable_stable_row_ids' = 'true')");

    // Fragment 1
    spark.sql(
        "INSERT INTO "
            + fullTableName
            + " VALUES (1, 'Alice', 100), (2, 'Bob', 200), (3, 'Charlie', 300)");
    // Fragment 2
    spark.sql(
        "INSERT INTO "
            + fullTableName
            + " VALUES (4, 'Dave', 400), (5, 'Eve', 500), (6, 'Frank', 600)");
    // Fragment 3
    spark.sql(
        "INSERT INTO "
            + fullTableName
            + " VALUES (7, 'Grace', 700), (8, 'Heidi', 800), (9, 'Ivan', 900), (10, 'Judy', 1000)");

    Map<Integer, Long> rowIdsBefore = readRowIds();
    assertEquals(10, rowIdsBefore.size());

    // Update rows spanning all three fragments
    spark.sql("UPDATE " + fullTableName + " SET value = value + 1 WHERE value >= 200");

    Map<Integer, Long> rowIdsAfter = readRowIds();

    for (Map.Entry<Integer, Long> entry : rowIdsBefore.entrySet()) {
      assertEquals(
          entry.getValue(),
          rowIdsAfter.get(entry.getKey()),
          "rowId changed for id=" + entry.getKey());
    }

    verifyDataValues(
        Map.of(1, 100, 2, 201, 3, 301, 4, 401, 5, 501, 6, 601, 7, 701, 8, 801, 9, 901, 10, 1001));
  }

  @Test
  public void testUpdatePreservesRowIdNonContiguous() {
    spark.sql(
        "CREATE TABLE "
            + fullTableName
            + " (id INT NOT NULL, name STRING, value INT)"
            + " TBLPROPERTIES ('enable_stable_row_ids' = 'true')");

    spark.sql(
        "INSERT INTO "
            + fullTableName
            + " VALUES (1, 'A', 10), (2, 'B', 20), (3, 'C', 30), (4, 'D', 40), (5, 'E', 50)");
    spark.sql(
        "INSERT INTO "
            + fullTableName
            + " VALUES (6, 'F', 60), (7, 'G', 70), (8, 'H', 80), (9, 'I', 90), (10, 'J', 100)");

    Map<Integer, Long> rowIdsBefore = readRowIds();

    // Update non-contiguous rows: odd IDs only, spanning both fragments
    spark.sql("UPDATE " + fullTableName + " SET value = value + 1 WHERE id % 2 = 1");

    Map<Integer, Long> rowIdsAfter = readRowIds();

    for (Map.Entry<Integer, Long> entry : rowIdsBefore.entrySet()) {
      assertEquals(
          entry.getValue(),
          rowIdsAfter.get(entry.getKey()),
          "rowId changed for id=" + entry.getKey());
    }
  }

  @Test
  public void testUpdateAllRowsPreservesRowId() {
    spark.sql(
        "CREATE TABLE "
            + fullTableName
            + " (id INT NOT NULL, name STRING, value INT)"
            + " TBLPROPERTIES ('enable_stable_row_ids' = 'true')");

    spark.sql("INSERT INTO " + fullTableName + " VALUES (1, 'A', 10), (2, 'B', 20), (3, 'C', 30)");
    spark.sql("INSERT INTO " + fullTableName + " VALUES (4, 'D', 40), (5, 'E', 50)");

    Map<Integer, Long> rowIdsBefore = readRowIds();

    spark.sql("UPDATE " + fullTableName + " SET value = value + 1 WHERE id > 0");

    Map<Integer, Long> rowIdsAfter = readRowIds();

    for (Map.Entry<Integer, Long> entry : rowIdsBefore.entrySet()) {
      assertEquals(
          entry.getValue(),
          rowIdsAfter.get(entry.getKey()),
          "rowId changed for id=" + entry.getKey());
    }
  }

  @Test
  public void testSequentialUpdatesPreserveRowId() {
    spark.sql(
        "CREATE TABLE "
            + fullTableName
            + " (id INT NOT NULL, name STRING, value INT)"
            + " TBLPROPERTIES ('enable_stable_row_ids' = 'true')");

    spark.sql("INSERT INTO " + fullTableName + " VALUES (1, 'A', 10), (2, 'B', 20), (3, 'C', 30)");

    Map<Integer, Long> rowIdsBefore = readRowIds();

    spark.sql("UPDATE " + fullTableName + " SET value = value + 1 WHERE id = 1");
    spark.sql("UPDATE " + fullTableName + " SET value = value + 1 WHERE id = 2");
    spark.sql("UPDATE " + fullTableName + " SET value = value + 1 WHERE id = 3");

    Map<Integer, Long> rowIdsAfter = readRowIds();

    for (Map.Entry<Integer, Long> entry : rowIdsBefore.entrySet()) {
      assertEquals(
          entry.getValue(),
          rowIdsAfter.get(entry.getKey()),
          "rowId changed for id=" + entry.getKey());
    }

    verifyDataValues(Map.of(1, 11, 2, 21, 3, 31));
  }

  /**
   * After an update, rows move to new fragments so _rowaddr changes while _rowid is preserved via
   * RowIdMeta. A second update must use the NEW _rowaddr (for fragment deletion) and the ORIGINAL
   * _rowid (for RowIdMeta attachment). This test exercises the case where _rowid != _rowaddr,
   * verifying the id InternalRow column ordering (ID_COL_ROW_ID vs ID_COL_ROW_ADDR) is correct.
   */
  @Test
  public void testRepeatedUpdatesMultiFragmentPreservesRowId() {
    spark.sql(
        "CREATE TABLE "
            + fullTableName
            + " (id INT NOT NULL, name STRING, value INT)"
            + " TBLPROPERTIES ('enable_stable_row_ids' = 'true')");

    // Two separate inserts create two fragments with different fragment IDs.
    // Fragment 0: rows (1,2,3) with _rowaddr = (0<<32)|{0,1,2} and _rowid = {0,1,2}
    // Fragment 1: rows (4,5,6) with _rowaddr = (1<<32)|{0,1,2} and _rowid = {3,4,5}
    spark.sql("INSERT INTO " + fullTableName + " VALUES (1, 'A', 10), (2, 'B', 20), (3, 'C', 30)");
    spark.sql("INSERT INTO " + fullTableName + " VALUES (4, 'D', 40), (5, 'E', 50), (6, 'F', 60)");

    Map<Integer, Long> originalRowIds = readRowIds();
    assertEquals(6, originalRowIds.size());

    // First update: moves rows to new fragments. After this, _rowaddr values change
    // (rows are in new fragments) but _rowid values are preserved via RowIdMeta.
    spark.sql("UPDATE " + fullTableName + " SET value = value + 1 WHERE id IN (2, 5)");

    Map<Integer, Long> afterFirstUpdate = readRowIds();
    for (Map.Entry<Integer, Long> entry : originalRowIds.entrySet()) {
      assertEquals(
          entry.getValue(),
          afterFirstUpdate.get(entry.getKey()),
          "rowId changed after first update for id=" + entry.getKey());
    }

    // Second update on the SAME rows: now _rowid != _rowaddr for the previously updated rows.
    // If the id column ordering is wrong (e.g. using _rowid as _rowaddr for deletion), this
    // would attempt to delete from the wrong fragment and either corrupt data or fail.
    spark.sql("UPDATE " + fullTableName + " SET value = value + 1 WHERE id IN (2, 5)");

    Map<Integer, Long> afterSecondUpdate = readRowIds();
    for (Map.Entry<Integer, Long> entry : originalRowIds.entrySet()) {
      assertEquals(
          entry.getValue(),
          afterSecondUpdate.get(entry.getKey()),
          "rowId changed after second update for id=" + entry.getKey());
    }

    verifyDataValues(Map.of(1, 10, 2, 22, 3, 30, 4, 40, 5, 52, 6, 60));
  }

  /**
   * Verifies that a single MERGE task updating rows across multiple clustering keys (rolling
   * multiple fragments inside updateWriter via ShardingBatchKeyEvaluator) preserves each row's
   * exact _rowid without reordering across fragments.
   */
  @Test
  public void testMergeIntoClusteredTablePreservesRowIdsAcrossMultipleFragments() {
    String prevShufflePartitions = spark.conf().get("spark.sql.shuffle.partitions");
    spark.conf().set("spark.sql.shuffle.partitions", "1");
    try {
      spark.sql(
          "CREATE TABLE "
              + fullTableName
              + " (id INT NOT NULL, region STRING, value INT)"
              + " USING lance PARTITIONED BY (region)"
              + " TBLPROPERTIES ('enable_stable_row_ids' = 'true',"
              + " 'clustering_scheme' = '"
              + TestProvider.NAME
              + "')");

      spark.sql(
          "INSERT INTO "
              + fullTableName
              + " VALUES (1, 'east', 10), (2, 'west', 20), (3, 'east', 30),"
              + " (4, 'west', 40), (5, 'east', 50)");

      Map<Integer, Long> rowIdsBefore = readRowIds();
      assertEquals(5, rowIdsBefore.size());

      // Single shuffle partition updates rows under both 'east' and 'west' (forcing updateWriter to
      // roll fragments at key boundaries) and inserts rows under both keys.
      spark.sql(
          "MERGE INTO "
              + fullTableName
              + " t USING ("
              + "SELECT * FROM VALUES"
              + " (1, 'east', 110), (2, 'west', 120), (3, 'east', 130), (4, 'west', 140),"
              + " (6, 'east', 60), (7, 'west', 70)"
              + " AS v(id, region, value)) s ON t.id = s.id"
              + " WHEN MATCHED THEN UPDATE SET *"
              + " WHEN NOT MATCHED THEN INSERT *");

      Map<Integer, Long> rowIdsAfter = readRowIds();
      assertEquals(7, rowIdsAfter.size());
      for (Map.Entry<Integer, Long> entry : rowIdsBefore.entrySet()) {
        assertEquals(
            entry.getValue(),
            rowIdsAfter.get(entry.getKey()),
            "rowId changed for id=" + entry.getKey());
      }
      assertFalse(rowIdsBefore.containsValue(rowIdsAfter.get(6)));
      assertFalse(rowIdsBefore.containsValue(rowIdsAfter.get(7)));
      assertFalse(rowIdsAfter.get(6).equals(rowIdsAfter.get(7)));

      verifyDataValues(Map.of(1, 110, 2, 120, 3, 130, 4, 140, 5, 50, 6, 60, 7, 70));

      assertEquals(
          0L,
          spark
              .sql(
                  "SELECT _fragid FROM "
                      + fullTableName
                      + " GROUP BY _fragid HAVING count(DISTINCT region) > 1")
              .count(),
          "each fragment must contain a single clustering key");
      long updatedFragments =
          spark
              .sql(
                  "SELECT count(DISTINCT _fragid) FROM " + fullTableName + " WHERE id IN (1,2,3,4)")
              .first()
              .getLong(0);
      assertTrue(
          updatedFragments >= 2,
          "expected updated rows across two keys to roll into at least 2 fragments, got "
              + updatedFragments);
    } finally {
      spark.conf().set("spark.sql.shuffle.partitions", prevShufflePartitions);
    }
  }

  @Test
  public void testMigrateExistingMultiFragmentTableToStableRowIds() throws Exception {
    spark.sql(
        "CREATE TABLE "
            + fullTableName
            + " (id INT NOT NULL, name STRING, value INT)"
            + " TBLPROPERTIES ('enable_stable_row_ids' = 'false')");
    spark.sql("INSERT INTO " + fullTableName + " VALUES (1, 'Alice', 100), (2, 'Bob', 200)");
    spark.sql("INSERT INTO " + fullTableName + " VALUES (3, 'Charlie', 300), (4, 'Dave', 400)");
    spark.sql("INSERT INTO " + fullTableName + " VALUES (5, 'Eve', 500), (6, 'Frank', 600)");

    try (Dataset dataset = openNativeDataset()) {
      assertFalse(dataset.hasStableRowIds());
      assertEquals(3, dataset.getFragments().size());
    }

    spark.sql(
        "ALTER TABLE " + fullTableName + " SET TBLPROPERTIES ('enable_stable_row_ids' = 'true')");

    long migratedVersion;
    try (Dataset dataset = openNativeDataset()) {
      assertTrue(dataset.hasStableRowIds());
      assertFalse(dataset.getConfig().containsKey("enable_stable_row_ids"));
      migratedVersion = dataset.version();
    }

    verifyDataValues(Map.of(1, 100, 2, 200, 3, 300, 4, 400, 5, 500, 6, 600));

    // Re-running migration is an idempotent no-op.
    spark.sql(
        "ALTER TABLE " + fullTableName + " SET TBLPROPERTIES ('enable_stable_row_ids' = 'true')");
    try (Dataset dataset = openNativeDataset()) {
      assertTrue(dataset.hasStableRowIds());
      assertEquals(migratedVersion, dataset.version());
    }

    // Subsequent UPDATE across fragments preserves stable _rowid values.
    Map<Integer, Long> rowIdsBefore = readRowIds();
    spark.sql("UPDATE " + fullTableName + " SET value = value + 10 WHERE id IN (2, 4, 6)");
    Map<Integer, Long> rowIdsAfter = readRowIds();
    assertEquals(rowIdsBefore, rowIdsAfter);
    verifyDataValues(Map.of(1, 100, 2, 210, 3, 300, 4, 410, 5, 500, 6, 610));
  }

  @Test
  public void testMigrateExistingTableRefusesSecondaryIndexes() throws Exception {
    spark.sql(
        "CREATE TABLE "
            + fullTableName
            + " (id INT NOT NULL, name STRING, value INT)"
            + " TBLPROPERTIES ('enable_stable_row_ids' = 'false')");
    spark.sql("INSERT INTO " + fullTableName + " VALUES (1, 'A', 10), (2, 'B', 20), (3, 'C', 30)");
    spark.sql("ALTER TABLE " + fullTableName + " CREATE INDEX id_btree_idx USING btree (id)");

    Exception ex =
        assertThrows(
            Exception.class,
            () ->
                spark.sql(
                    "ALTER TABLE "
                        + fullTableName
                        + " SET TBLPROPERTIES ('enable_stable_row_ids' = 'true')"));
    Throwable cause = ex instanceof IllegalArgumentException ? ex : ex.getCause();
    assertTrue(
        cause instanceof IllegalArgumentException && cause.getMessage().contains("id_btree_idx"),
        "Expected IllegalArgumentException naming id_btree_idx, got: " + ex);

    try (Dataset dataset = openNativeDataset()) {
      assertFalse(dataset.hasStableRowIds());
    }

    // After dropping the index, migration succeeds and recreating the index works.
    spark.sql("ALTER TABLE " + fullTableName + " DROP INDEX id_btree_idx");
    spark.sql(
        "ALTER TABLE " + fullTableName + " SET TBLPROPERTIES ('enable_stable_row_ids' = 'true')");

    try (Dataset dataset = openNativeDataset()) {
      assertTrue(dataset.hasStableRowIds());
    }

    spark.sql("ALTER TABLE " + fullTableName + " CREATE INDEX id_btree_idx USING btree (id)");
    List<Row> indexes = spark.sql("SHOW INDEXES FROM " + fullTableName).collectAsList();
    assertTrue(
        indexes.stream().anyMatch(r -> "id_btree_idx".equals(r.getString(0))),
        "Recreated index should be listed by SHOW INDEXES");
    verifyDataValues(Map.of(1, 10, 2, 20, 3, 30));
  }

  @Test
  public void testIndexedFiltersSeeUpdatedText() {
    createIndexedTable();
    Map<Integer, Long> before = readRowIds();
    spark.sql("UPDATE " + fullTableName + " SET body = 'purple' WHERE id = 2");

    assertEquals(before, readRowIds());
    assertEquals(List.of(2), idsWhere("lance_match(body, 'purple')"));
    assertEquals(List.of(), idsWhere("lance_match(body, 'blue')"));
    assertEquals(1L, unindexedRows());

    spark.sql("ALTER TABLE " + fullTableName + " REFRESH INDEX body_idx");
    assertEquals(0L, unindexedRows());
    assertEquals(List.of(2), idsWhere("lance_match(body, 'purple')"));
    assertEquals(List.of(), idsWhere("lance_match(body, 'blue')"));
  }

  @Test
  public void testIndexedFiltersSeeMergedText() {
    createIndexedTable();
    Map<Integer, Long> before = readRowIds();
    spark.sql(
        "MERGE INTO "
            + fullTableName
            + " t USING (SELECT 3 AS id, 'purple' AS body UNION ALL SELECT 4, 'orange') s"
            + " ON t.id = s.id WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *");

    Map<Integer, Long> after = readRowIds();
    assertEquals(before.get(1), after.get(1));
    assertEquals(before.get(2), after.get(2));
    assertEquals(before.get(3), after.get(3), "matched MERGE update should preserve _rowid");
    assertNotNull(after.get(4));
    assertFalse(before.containsValue(after.get(4)));
    assertEquals(List.of(3), idsWhere("lance_match(body, 'purple')"));
    assertEquals(List.of(4), idsWhere("lance_match(body, 'orange')"));
    assertEquals(List.of(), idsWhere("lance_match(body, 'green')"));
    assertEquals(2L, unindexedRows());
  }

  @Test
  public void testMergeIntoPreservesRowIdAndInvalidatesRetainedLance15FtsIndex() throws Exception {
    Path fixtureCopy = copyFixture("/lance15_srid_fts/merge_fts.lance", "merge_fts.lance");
    String tablePath = fixtureCopy.toAbsolutePath().toString();
    fullTableName = catalogName + ".`" + tablePath + "`";

    assertEquals(List.of(2), idsWhere("lance_match(body, 'blue')"));
    Map<Integer, Long> before = readRowIds();

    spark.sql(
        "MERGE INTO "
            + fullTableName
            + " t USING (SELECT 2 AS id, 'purple' AS body UNION ALL SELECT 4, 'orange') s"
            + " ON t.id = s.id WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *");

    Map<Integer, Long> after = readRowIds();
    assertEquals(before.get(1), after.get(1));
    assertEquals(before.get(2), after.get(2), "matched MERGE update should preserve _rowid");
    assertEquals(before.get(3), after.get(3));
    assertNotNull(after.get(4));
    assertFalse(before.containsValue(after.get(4)));

    assertEquals(List.of(2), idsWhere("lance_match(body, 'purple')"));
    assertEquals(List.of(), idsWhere("lance_match(body, 'blue')"));
    assertEquals(List.of(4), idsWhere("lance_match(body, 'orange')"));
    assertEquals(2L, unindexedRows());

    try (var ds = Utils.openDatasetBuilder(LanceSparkReadOptions.from(tablePath)).build()) {
      Transaction txn = ds.readTransaction().orElseThrow();
      Update updateOp = assertInstanceOf(Update.class, txn.operation());
      assertArrayEquals(
          FieldPathUtils.allFieldIds(ds.getLanceSchema()),
          updateOp.fieldsForPreservingFragBitmap(),
          "MERGE RewriteRows commit should pass all field IDs in fieldsForPreservingFragBitmap");
    }

    // Rebuilding the retained Lance 15 FTS index on Lance 16 restores full coverage.
    spark.sql("ALTER TABLE " + fullTableName + " CREATE INDEX body_idx USING fts (body)");
    assertEquals(0L, unindexedRows());
    assertEquals(List.of(2), idsWhere("lance_match(body, 'purple')"));
    assertEquals(List.of(), idsWhere("lance_match(body, 'blue')"));
    assertEquals(List.of(4), idsWhere("lance_match(body, 'orange')"));
    assertTrue(after.size() == 4);
  }

  private Path copyFixture(String resourcePath, String targetDirName)
      throws IOException, URISyntaxException {
    URL url = UpdateRowIdStabilityTest.class.getResource(resourcePath);
    assertNotNull(url, "Missing test fixture resource: " + resourcePath);
    Path source = Paths.get(url.toURI());
    Path target = tempDir.resolve(targetDirName);
    try (Stream<Path> walk = Files.walk(source)) {
      for (Path p : walk.collect(Collectors.toList())) {
        Path dest = target.resolve(source.relativize(p));
        if (Files.isDirectory(p)) {
          Files.createDirectories(dest);
        } else {
          Files.copy(p, dest);
        }
      }
    }
    return target;
  }

  @Test
  public void testIndexedFiltersSeeNestedFieldsRewrittenByUpdate() {
    spark.sql(
        "CREATE TABLE "
            + fullTableName
            + " (id INT NOT NULL, payload STRUCT<body: STRING>)"
            + " TBLPROPERTIES ('enable_stable_row_ids' = 'true')");
    spark.sql(
        "INSERT INTO "
            + fullTableName
            + " VALUES (1, named_struct('body', 'red')),"
            + " (2, named_struct('body', 'blue'))");
    spark.sql(
        "ALTER TABLE " + fullTableName + " CREATE INDEX payload_idx USING fts (payload.body)");
    spark.sql("UPDATE " + fullTableName + " SET payload.body = 'purple' WHERE id = 2");

    assertEquals(1L, unindexedRows());
    assertEquals(List.of(2), idsWhere("payload.body = 'purple'"));
  }

  @Test
  public void testUpdateMergeDeleteByMetadataColumnsOnStableRowIdTable() {
    spark.sql(
        "CREATE TABLE "
            + fullTableName
            + " (id INT NOT NULL, value INT)"
            + " TBLPROPERTIES ('enable_stable_row_ids' = 'true')");
    spark.sql("INSERT INTO " + fullTableName + " VALUES (1, 10), (2, 20), (3, 30)");

    Map<Integer, Long> rowIds = readRowIds();
    long r1 = rowIds.get(1);
    long r2 = rowIds.get(2);

    // UPDATE with INT literal (triggers type coercion) and BIGINT literal
    spark.sql("UPDATE " + fullTableName + " SET value = 11 WHERE _rowid = " + (int) r1);
    spark.sql("UPDATE " + fullTableName + " SET value = 21 WHERE _rowid = " + r2 + "L");
    // UPDATE with table alias referencing current _rowaddr (rewritten to a new fragment)
    long currentAddr2 =
        spark.sql("SELECT _rowaddr FROM " + fullTableName + " WHERE id = 2").first().getLong(0);
    spark.sql(
        "UPDATE " + fullTableName + " AS t SET value = 22 WHERE t._rowaddr = " + currentAddr2);
    // UPDATE referencing CDF version columns (INT and BIGINT literals)
    long createdV =
        spark
            .sql("SELECT _row_created_at_version FROM " + fullTableName + " WHERE id = 3")
            .first()
            .getLong(0);
    spark.sql(
        "UPDATE "
            + fullTableName
            + " SET value = 31 WHERE _row_created_at_version = "
            + (int) createdV
            + " AND id = 3");
    long updatedV1 =
        spark
            .sql("SELECT _row_last_updated_at_version FROM " + fullTableName + " WHERE id = 1")
            .first()
            .getLong(0);
    spark.sql(
        "UPDATE "
            + fullTableName
            + " SET value = 12 WHERE _row_last_updated_at_version = "
            + updatedV1
            + "L AND id = 1");

    assertEquals(rowIds, readRowIds(), "Row IDs must remain stable after metadata-filtered UPDATE");
    verifyDataValues(Map.of(1, 12, 2, 22, 3, 31));

    // MERGE with UPDATE and INSERT clauses matching on _rowid (INT and BIGINT)
    spark.sql(
        "MERGE INTO "
            + fullTableName
            + " t USING (SELECT "
            + (int) r1
            + " AS r, 1 AS id, 100 AS value UNION ALL SELECT -1 AS r, 4 AS id, 40 AS value) s "
            + "ON t._rowid = s.r "
            + "WHEN MATCHED THEN UPDATE SET value = s.value "
            + "WHEN NOT MATCHED THEN INSERT (id, value) VALUES (s.id, s.value)");
    assertEquals(r1, readRowIds().get(1), "Matched MERGE row must keep its _rowid");
    verifyDataValues(Map.of(1, 100, 2, 22, 3, 31, 4, 40));

    // MERGE referencing _rowid in WHEN MATCHED AND
    spark.sql(
        "MERGE INTO "
            + fullTableName
            + " t USING (SELECT 2 AS id, 200 AS value) s ON t.id = s.id "
            + "WHEN MATCHED AND t._rowid = "
            + (int) r2
            + " THEN UPDATE SET value = s.value");
    verifyDataValues(Map.of(1, 100, 2, 200, 3, 31, 4, 40));

    // MERGE referencing _row_created_at_version in ON with UPDATE and INSERT
    spark.sql(
        "MERGE INTO "
            + fullTableName
            + " t USING (SELECT "
            + createdV
            + "L AS ver, 3 AS id, 300 AS value UNION ALL SELECT -1L AS ver, 5 AS id, 50 AS value) s "
            + "ON t._row_created_at_version = s.ver AND t.id = s.id "
            + "WHEN MATCHED THEN UPDATE SET value = s.value "
            + "WHEN NOT MATCHED THEN INSERT (id, value) VALUES (s.id, s.value)");
    verifyDataValues(Map.of(1, 100, 2, 200, 3, 300, 4, 40, 5, 50));

    // DELETE referencing _row_created_at_version and _rowid
    spark.sql(
        "DELETE FROM "
            + fullTableName
            + " WHERE _row_created_at_version = "
            + createdV
            + "L AND id = 3");
    spark.sql("DELETE FROM " + fullTableName + " WHERE _rowid = " + (int) r1);
    verifyDataValues(Map.of(2, 200, 4, 40, 5, 50));

    // _score without FTS must still be rejected
    Exception scoreEx =
        assertThrows(
            Exception.class,
            () -> spark.sql("UPDATE " + fullTableName + " SET value = 0 WHERE _score > 0"));
    assertTrue(
        scoreEx.getMessage().contains("_score"),
        "Unexpected error message: " + scoreEx.getMessage());
  }

  @Test
  public void testUpdateMergeDeleteByMetadataColumnsOnNonStableTable() {
    spark.sql(
        "CREATE TABLE "
            + fullTableName
            + " (id INT NOT NULL, value INT)"
            + " TBLPROPERTIES ('enable_stable_row_ids' = 'false')");
    spark.sql("INSERT INTO " + fullTableName + " VALUES (1, 10), (2, 20)");

    // Ordinary UPDATE must succeed (version columns must not be requested on non-SRID tables).
    spark.sql("UPDATE " + fullTableName + " SET value = 11 WHERE id = 1");
    verifyDataValues(Map.of(1, 11, 2, 20));

    // Row 2 is still in fragment 0 (fits in INT, exercising INT->BIGINT coercion); row 1 moved to
    // fragment 1 (64-bit _rowid).
    long r2 = readRowIds().get(2);
    spark.sql("UPDATE " + fullTableName + " SET value = 21 WHERE _rowid = " + (int) r2);
    long r1 = readRowIds().get(1);
    spark.sql("UPDATE " + fullTableName + " SET value = 12 WHERE _rowid = " + r1);
    verifyDataValues(Map.of(1, 12, 2, 21));

    long r2Updated = readRowIds().get(2);
    spark.sql(
        "MERGE INTO "
            + fullTableName
            + " t USING (SELECT "
            + r2Updated
            + "L AS r, 2 AS id, 22 AS value UNION ALL SELECT -1L AS r, 3 AS id, 30 AS value) s "
            + "ON t._rowid = s.r "
            + "WHEN MATCHED THEN UPDATE SET value = s.value "
            + "WHEN NOT MATCHED THEN INSERT (id, value) VALUES (s.id, s.value)");
    verifyDataValues(Map.of(1, 12, 2, 22, 3, 30));

    long r3 = readRowIds().get(3);
    spark.sql("DELETE FROM " + fullTableName + " WHERE _rowid = " + r3);
    verifyDataValues(Map.of(1, 12, 2, 22));
  }

  private Dataset openNativeDataset() throws Exception {
    TableCatalog catalog =
        (TableCatalog) spark.sessionState().catalogManager().catalog(catalogName);
    LanceDataset table =
        (LanceDataset) catalog.loadTable(Identifier.of(new String[] {"default"}, tableName));
    return Utils.openDatasetBuilder(table.readOptions()).build();
  }

  private long unindexedRows() {
    return spark.sql("SHOW INDEXES IN " + fullTableName).first().getAs("num_unindexed_rows");
  }

  private void createIndexedTable() {
    spark.sql(
        "CREATE TABLE "
            + fullTableName
            + " (id INT NOT NULL, body STRING)"
            + " TBLPROPERTIES ('enable_stable_row_ids' = 'true')");
    spark.sql("INSERT INTO " + fullTableName + " VALUES (1, 'red'), (2, 'blue'), (3, 'green')");
    // Unlike new bitmap indexes, FTS indexes still follow stable row IDs on Lance 15.
    spark.sql("ALTER TABLE " + fullTableName + " CREATE INDEX body_idx USING fts (body)");
    assertEquals(List.of(2), idsWhere("lance_match(body, 'blue')"));
  }

  private List<Integer> idsWhere(String condition) {
    return spark
        .sql("SELECT id FROM " + fullTableName + " WHERE " + condition + " ORDER BY id")
        .collectAsList()
        .stream()
        .map(r -> r.getInt(0))
        .collect(Collectors.toList());
  }

  private Map<Integer, Long> readRowIds() {
    List<Row> rows =
        spark.sql("SELECT id, _rowid FROM " + fullTableName + " ORDER BY id").collectAsList();
    return rows.stream().collect(Collectors.toMap(r -> r.getInt(0), r -> r.getLong(1)));
  }

  private void verifyDataValues(Map<Integer, Integer> expected) {
    List<Row> rows =
        spark.sql("SELECT id, value FROM " + fullTableName + " ORDER BY id").collectAsList();
    Map<Integer, Integer> actual =
        rows.stream().collect(Collectors.toMap(r -> r.getInt(0), r -> r.getInt(1)));
    assertEquals(expected, actual);
  }
}
