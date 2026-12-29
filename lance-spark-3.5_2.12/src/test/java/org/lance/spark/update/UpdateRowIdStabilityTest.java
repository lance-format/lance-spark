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
import org.lance.spark.LanceDataset;
import org.lance.spark.utils.Utils;

import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.catalog.TableCatalog;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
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
  public void testMigrateExistingTableRejectsDisableUnsetAndInvalidValue() {
    spark.sql(
        "CREATE TABLE "
            + fullTableName
            + " (id INT NOT NULL, name STRING, value INT)"
            + " TBLPROPERTIES ('enable_stable_row_ids' = 'false')");
    spark.sql("INSERT INTO " + fullTableName + " VALUES (1, 'A', 10), (2, 'B', 20)");

    assertThrows(
        UnsupportedOperationException.class,
        () ->
            spark.sql(
                "ALTER TABLE "
                    + fullTableName
                    + " SET TBLPROPERTIES ('enable_stable_row_ids' = 'false')"));
    Exception invalidEx =
        assertThrows(
            Exception.class,
            () ->
                spark.sql(
                    "ALTER TABLE "
                        + fullTableName
                        + " SET TBLPROPERTIES ('enable_stable_row_ids' = 'invalid')"));
    Throwable invalidCause =
        invalidEx instanceof IllegalArgumentException ? invalidEx : invalidEx.getCause();
    assertTrue(
        invalidCause instanceof IllegalArgumentException
            && invalidCause.getMessage().contains("enable_stable_row_ids"),
        "Expected IllegalArgumentException for invalid enable_stable_row_ids, got: " + invalidEx);
    assertThrows(
        UnsupportedOperationException.class,
        () ->
            spark.sql(
                "ALTER TABLE " + fullTableName + " UNSET TBLPROPERTIES ('enable_stable_row_ids')"));

    // Migrating a table created with explicit 'false' clears the stale property and enables SRID.
    spark.sql(
        "ALTER TABLE " + fullTableName + " SET TBLPROPERTIES ('enable_stable_row_ids' = 'true')");
    spark.sql("INSERT INTO " + fullTableName + " VALUES (3, 'C', 30)");
    Map<Integer, Long> rowIdsBefore = readRowIds();
    spark.sql("UPDATE " + fullTableName + " SET value = value + 5 WHERE id IN (1, 3)");
    assertEquals(rowIdsBefore, readRowIds());
    verifyDataValues(Map.of(1, 15, 2, 20, 3, 35));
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
    spark.sql(
        "MERGE INTO "
            + fullTableName
            + " t USING (SELECT 3 AS id, 'purple' AS body UNION ALL SELECT 4, 'orange') s"
            + " ON t.id = s.id WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *");

    assertEquals(List.of(3), idsWhere("lance_match(body, 'purple')"));
    assertEquals(List.of(4), idsWhere("lance_match(body, 'orange')"));
    assertEquals(List.of(), idsWhere("lance_match(body, 'green')"));
    assertEquals(2L, unindexedRows());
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
