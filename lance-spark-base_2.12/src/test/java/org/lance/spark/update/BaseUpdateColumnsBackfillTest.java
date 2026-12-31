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

import org.lance.BlobFile;
import org.lance.Dataset;
import org.lance.spark.LanceConstant;
import org.lance.spark.LanceDataset;
import org.lance.spark.LanceSpark;
import org.lance.spark.LanceSparkWriteOptions;
import org.lance.spark.TestUtils;
import org.lance.spark.utils.Utils;
import org.lance.spark.write.LanceBatchWrite;
import org.lance.spark.write.UpdateColumnsBackfillBatchWrite;

import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.catalyst.expressions.GenericInternalRow;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.catalog.TableCatalog;
import org.apache.spark.sql.connector.write.DataWriter;
import org.apache.spark.sql.connector.write.DataWriterFactory;
import org.apache.spark.sql.connector.write.WriterCommitMessage;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.util.LanceArrowUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Base test class for UPDATE COLUMNS FROM command.
 *
 * <p>This tests the ability to update existing columns in a Lance table using data from a source
 * TABLE/VIEW. Only rows that match (by _rowaddr) are updated; rows in source that don't exist in
 * target are ignored.
 */
public abstract class BaseUpdateColumnsBackfillTest {
  protected String catalogName = "lance_test";
  protected String tableName = "update_column_backfill";
  protected String fullTable = catalogName + ".default." + tableName;

  protected SparkSession spark;

  @TempDir Path tempDir;

  @BeforeEach
  public void setup() throws IOException {
    spark =
        SparkSession.builder()
            .appName("dataframe-updatecolumn-test")
            .master("local[12]")
            .config(
                "spark.sql.catalog." + catalogName, "org.lance.spark.LanceNamespaceSparkCatalog")
            .config(
                "spark.sql.extensions", "org.lance.spark.extensions.LanceSparkSessionExtensions")
            .config("spark.sql.catalog." + catalogName + ".impl", "dir")
            .config("spark.sql.catalog." + catalogName + ".root", tempDir.toString())
            .getOrCreate();
    // Create default namespace for multi-level namespace mode
    spark.sql("CREATE NAMESPACE IF NOT EXISTS " + catalogName + ".default");
  }

  @AfterEach
  public void tearDown() throws IOException {
    if (spark != null) {
      spark.close();
    }
  }

  protected void prepareDataset() {
    // Create table with id (1, 2, 3) and value column
    spark.sql(
        String.format("create table %s (id int, value int, name string) using lance;", fullTable));
    spark.sql(
        String.format(
            "insert into %s (id, value, name) values (1, 10, 'one'), (2, 20, 'two'), (3, 30, 'three');",
            fullTable));
  }

  /** Same row count as prepareDataset() but with stable row IDs for CDF version columns. */
  protected void prepareDatasetWithStableRowIds() {
    spark.sql(
        String.format(
            "create table %s (id int, value int, name string) using lance "
                + "TBLPROPERTIES ('enable_stable_row_ids' = 'true')",
            fullTable));
    spark.sql(
        String.format(
            "insert into %s (id, value, name) values (1, 10, 'one'), (2, 20, 'two'), (3, 30, 'three');",
            fullTable));
  }

  @Test
  public void testTransactionPropertiesBackfill() throws Exception {
    prepareDataset();
    spark.sql(
        "CREATE TEMPORARY VIEW properties_source AS SELECT _rowaddr, _fragid, 200 AS value FROM "
            + fullTable
            + " WHERE id = 2");
    LanceSpark.executeSql(
        spark,
        "ALTER TABLE " + fullTable + " UPDATE COLUMNS value FROM properties_source",
        Collections.singletonMap("request", "update-columns"));
    TableCatalog catalog =
        (TableCatalog) spark.sessionState().catalogManager().catalog(catalogName);
    LanceDataset table =
        (LanceDataset) catalog.loadTable(Identifier.of(new String[] {"default"}, tableName));
    assertEquals(
        Collections.singletonMap("request", "update-columns"),
        TestUtils.readTransactionProperties(table.readOptions()));
    assertEquals(240, spark.sql("SELECT SUM(value) FROM " + fullTable).first().getLong(0));
  }

  @Test
  public void testUpdateMatchingRows() {
    // Test case: target has id 1, 2, 3; source has id 2, 4
    // Expected: only id=2 is updated, id=1,3 unchanged, id=4 ignored
    prepareDataset();

    // Create source view with id=2 (matching) and id=4 (not matching)
    // Only update the 'value' column for matching rows
    spark.sql(
        String.format(
            "create temporary view update_source as "
                + "select _rowaddr, _fragid, 200 as value "
                + "from %s where id = 2",
            fullTable));

    // Execute UPDATE COLUMNS
    spark.sql(String.format("alter table %s update columns value from update_source", fullTable));

    // Verify results
    List<Row> results =
        spark
            .sql(String.format("select id, value, name from %s order by id", fullTable))
            .collectAsList();

    assertEquals(3, results.size());
    // id=1: unchanged
    assertEquals(1, results.get(0).getInt(0));
    assertEquals(10, results.get(0).getInt(1));
    assertEquals("one", results.get(0).getString(2));
    // id=2: value updated to 200
    assertEquals(2, results.get(1).getInt(0));
    assertEquals(200, results.get(1).getInt(1));
    assertEquals("two", results.get(1).getString(2));
    // id=3: unchanged
    assertEquals(3, results.get(2).getInt(0));
    assertEquals(30, results.get(2).getInt(1));
    assertEquals("three", results.get(2).getString(2));
  }

  @Test
  public void testUpdateMultipleColumns() {
    prepareDataset();

    // Update both value and name columns
    spark.sql(
        String.format(
            "create temporary view update_source as "
                + "select _rowaddr, _fragid, 200 as value, 'updated_two' as name "
                + "from %s where id = 2",
            fullTable));

    spark.sql(
        String.format("alter table %s update columns value, name from update_source", fullTable));

    List<Row> results =
        spark
            .sql(String.format("select id, value, name from %s order by id", fullTable))
            .collectAsList();

    // id=2 should have both value and name updated
    assertEquals(2, results.get(1).getInt(0));
    assertEquals(200, results.get(1).getInt(1));
    assertEquals("updated_two", results.get(1).getString(2));
  }

  @Test
  public void testUpdateLargeVarCharColumnFromSqlTempView() {
    spark.sql(
        String.format(
            "create table %s (id int, score int, payload string, note string) using lance "
                + "tblproperties ('payload.arrow.large_var_char' = 'true')",
            fullTable));
    spark.sql(
        String.format(
            "insert into %s values "
                + "(1, 10, 'one', 'note_one'), "
                + "(2, 20, 'two', 'note_two')",
            fullTable));

    spark.sql(
        String.format(
            "create temporary view update_source as "
                + "select concat(payload, '_updated') as payload, "
                + "_fragid, "
                + "score + 100 as score, "
                + "_rowaddr "
                + "from %s where id = 2",
            fullTable));

    spark.sql(
        String.format(
            "alter table %s update columns score, payload from update_source", fullTable));

    List<Row> results =
        spark
            .sql(String.format("select id, score, payload, note from %s order by id", fullTable))
            .collectAsList();
    assertEquals(1, results.get(0).getInt(0));
    assertEquals(10, results.get(0).getInt(1));
    assertEquals("one", results.get(0).getString(2));
    assertEquals("note_one", results.get(0).getString(3));
    assertEquals(2, results.get(1).getInt(0));
    assertEquals(120, results.get(1).getInt(1));
    assertEquals("two_updated", results.get(1).getString(2));
    assertEquals("note_two", results.get(1).getString(3));
    Assertions.assertTrue(
        spark
            .table(fullTable)
            .schema()
            .apply("payload")
            .metadata()
            .contains("arrow:large-var-char"),
        "updated large varchar column should keep LargeUtf8 metadata");
    assertEquals(
        "true",
        spark
            .table(fullTable)
            .schema()
            .apply("payload")
            .metadata()
            .getString("arrow:large-var-char"));
  }

  @Test
  public void testUpdateFixedSizeListColumnFromSqlTempView() {
    spark.sql(
        String.format(
            "create table %s (id int, vec array<float>) using lance "
                + "tblproperties ('vec.arrow.fixed-size-list.size' = '4')",
            fullTable));
    spark.sql(
        String.format(
            "insert into %s values "
                + "(1, array(1.0F, 2.0F, 3.0F, 4.0F)), "
                + "(2, array(5.0F, 6.0F, 7.0F, 8.0F))",
            fullTable));

    // Spark SQL's array(...) produces ArrayType(FloatType, containsNull = false), whereas the
    // table's FixedSizeList column has containsNull = true.
    spark.sql(
        String.format(
            "create temporary view update_source as "
                + "select _rowaddr, _fragid, array(10.0F, 20.0F, 30.0F, 40.0F) as vec "
                + "from %s where id = 2",
            fullTable));

    spark.sql(String.format("alter table %s update columns vec from update_source", fullTable));

    List<Row> results =
        spark.sql(String.format("select id, vec from %s order by id", fullTable)).collectAsList();
    assertEquals(Arrays.asList(1.0f, 2.0f, 3.0f, 4.0f), results.get(0).getList(1));
    assertEquals(Arrays.asList(10.0f, 20.0f, 30.0f, 40.0f), results.get(1).getList(1));
    assertEquals(
        4L,
        spark
            .table(fullTable)
            .schema()
            .apply("vec")
            .metadata()
            .getLong("arrow.fixed-size-list.size"));
  }

  @Test
  public void testUpdateBlobV2ColumnFromSqlTempView() throws Exception {
    spark.sql(
        String.format(
            "create table %s (id int, payload binary) using lance tblproperties "
                + "('payload.lance.encoding'='blob', 'file_format_version'='2.2')",
            fullTable));
    spark.sql(String.format("insert into %s values (1, X'0102'), (2, X'0304')", fullTable));
    spark.sql(
        String.format(
            "create temporary view update_source as "
                + "select _rowaddr, _fragid, X'0506' as payload from %s where id = 2",
            fullTable));

    spark.sql(String.format("alter table %s update columns payload from update_source", fullTable));

    List<Row> rows =
        spark
            .sql(String.format("select id, _rowaddr from %s order by id", fullTable))
            .collectAsList();
    assertEquals(2, rows.size());
    assertEquals(1, rows.get(0).getInt(0));
    assertEquals(2, rows.get(1).getInt(0));
    List<Long> rowAddresses = Arrays.asList(rows.get(0).getLong(1), rows.get(1).getLong(1));
    LanceDataset table =
        (LanceDataset)
            ((TableCatalog) spark.sessionState().catalogManager().catalog(catalogName))
                .loadTable(Identifier.of(new String[] {"default"}, tableName));
    try (Dataset dataset = Utils.openDatasetBuilder(table.readOptions()).build()) {
      List<BlobFile> blobs = dataset.takeBlobsByAddresses(rowAddresses, "payload");
      assertEquals(2, blobs.size());
      try (BlobFile firstBlob = blobs.get(0);
          BlobFile secondBlob = blobs.get(1)) {
        assertArrayEquals(new byte[] {1, 2}, firstBlob.read());
        assertArrayEquals(new byte[] {5, 6}, secondBlob.read());
      }
    }
  }

  @Test
  public void testUpdateBlobColumnWithMultiFragmentStableRowIds() throws Exception {
    String srcTableName = "update_blob_srid_src";
    String fullSrcTable = catalogName + ".default." + srcTableName;
    spark.sql(
        String.format(
            "create table %s (id int, payload binary) using lance tblproperties "
                + "('payload.lance.encoding'='blob', 'file_format_version'='2.2', "
                + "'enable_stable_row_ids'='true')",
            fullTable));
    spark.sql(
        String.format(
            "create table %s (id int, payload binary) using lance tblproperties "
                + "('payload.lance.encoding'='blob', 'file_format_version'='2.1', "
                + "'enable_stable_row_ids'='true')",
            fullSrcTable));
    try {
      // Separate inserts produce multiple fragments so id=2 has _rowid != _rowaddr in both tables.
      spark.sql(String.format("insert into %s values (1, X'0102')", fullTable));
      spark.sql(String.format("insert into %s values (2, X'0304')", fullTable));
      spark.sql(String.format("insert into %s values (1, X'090A')", fullSrcTable));
      spark.sql(String.format("insert into %s values (2, X'0506')", fullSrcTable));

      assertEquals(
          1L,
          spark
              .sql(
                  String.format(
                      "select count(*) from %s where id = 2 and _rowid != _rowaddr", fullTable))
              .first()
              .getLong(0),
          "expected id=2 in multi-fragment stable-row-ID target to have _rowid != _rowaddr");
      assertEquals(
          1L,
          spark
              .sql(
                  String.format(
                      "select count(*) from %s where id = 2 and _rowid != _rowaddr", fullSrcTable))
              .first()
              .getLong(0),
          "expected id=2 in multi-fragment stable-row-ID source to have _rowid != _rowaddr");

      spark.sql(
          String.format(
              "create temporary view update_srid_blob_source as "
                  + "select t._rowaddr, t._fragid, s.payload "
                  + "from %s t join %s s on t.id = s.id where t.id = 2",
              fullTable, fullSrcTable));
      spark.sql(
          String.format(
              "alter table %s update columns payload from update_srid_blob_source", fullTable));

      List<Row> rows =
          spark
              .sql(String.format("select id, _rowaddr from %s order by id", fullTable))
              .collectAsList();
      assertEquals(2, rows.size());
      assertEquals(1, rows.get(0).getInt(0));
      assertEquals(2, rows.get(1).getInt(0));
      List<Long> rowAddresses = Arrays.asList(rows.get(0).getLong(1), rows.get(1).getLong(1));
      LanceDataset table =
          (LanceDataset)
              ((TableCatalog) spark.sessionState().catalogManager().catalog(catalogName))
                  .loadTable(Identifier.of(new String[] {"default"}, tableName));
      try (Dataset dataset = Utils.openDatasetBuilder(table.readOptions()).build()) {
        List<BlobFile> blobs = dataset.takeBlobsByAddresses(rowAddresses, "payload");
        assertEquals(2, blobs.size());
        try (BlobFile firstBlob = blobs.get(0);
            BlobFile secondBlob = blobs.get(1)) {
          assertArrayEquals(new byte[] {1, 2}, firstBlob.read());
          assertArrayEquals(new byte[] {5, 6}, secondBlob.read());
        }
      }
    } finally {
      spark.sql("DROP TABLE IF EXISTS " + fullSrcTable);
    }
  }

  @Test
  public void testUpdateNonExistentColumn() {
    prepareDataset();

    spark.sql(
        String.format(
            "create temporary view update_source as "
                + "select _rowaddr, _fragid, 100 as non_existent_col "
                + "from %s where id = 2",
            fullTable));

    // Should throw exception because 'non_existent_col' doesn't exist in target table
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            spark.sql(
                String.format(
                    "alter table %s update columns non_existent_col from update_source",
                    fullTable)),
        "Can't update non-existent columns: non_existent_col");
  }

  @Test
  public void testUpdateRejectsDifferentDataTypeWithoutMutation() {
    prepareDataset();
    List<Row> before = spark.sql("SELECT * FROM " + fullTable + " ORDER BY id").collectAsList();
    spark.sql(
        "CREATE TEMPORARY VIEW wrong_type_source AS SELECT _rowaddr, _fragid, CAST(value AS DOUBLE) AS value FROM "
            + fullTable);
    IllegalArgumentException error =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                spark.sql(
                    "ALTER TABLE " + fullTable + " UPDATE COLUMNS value FROM wrong_type_source"));
    assertTrue(error.getMessage().contains("value"));
    assertTrue(error.getMessage().contains("expected"));
    assertEquals(before, spark.sql("SELECT * FROM " + fullTable + " ORDER BY id").collectAsList());
  }

  @Test
  public void testSourceRowNotInTarget() {
    // Verify that rows in source that don't exist in target are ignored
    prepareDataset();

    // Create a source with a row that has a _rowaddr that doesn't exist in target
    // This simulates the case where source has id=4 but target only has id=1,2,3
    // We use a subquery to generate fake _rowaddr values that don't match
    spark.sql(
        String.format(
            "create temporary view update_source as "
                + "select _rowaddr, _fragid, 999 as value "
                + "from %s where id = 2 "
                + "union all "
                + "select _rowaddr, _fragid, 888 as value "
                + "from %s where id = 1",
            fullTable, fullTable));

    spark.sql(String.format("alter table %s update columns value from update_source", fullTable));

    // Both id=1 and id=2 should be updated
    List<Row> results =
        spark.sql(String.format("select id, value from %s order by id", fullTable)).collectAsList();

    assertEquals(888, results.get(0).getInt(1)); // id=1 updated
    assertEquals(999, results.get(1).getInt(1)); // id=2 updated
    assertEquals(30, results.get(2).getInt(1)); // id=3 unchanged
  }

  @Test
  public void testUpdatePreservesRowIdAndFragId() {
    prepareDataset();

    // Get original _rowaddr and _fragid values
    List<Row> originalMeta =
        spark
            .sql(String.format("select id, _rowaddr, _fragid from %s order by id", fullTable))
            .collectAsList();

    // Update value column
    spark.sql(
        String.format(
            "create temporary view update_source as "
                + "select _rowaddr, _fragid, 200 as value "
                + "from %s where id = 2",
            fullTable));
    spark.sql(String.format("alter table %s update columns value from update_source", fullTable));

    // Get new _rowaddr and _fragid values
    List<Row> newMeta =
        spark
            .sql(String.format("select id, _rowaddr, _fragid from %s order by id", fullTable))
            .collectAsList();

    // All rows should preserve their _rowaddr and _fragid
    for (int i = 0; i < originalMeta.size(); i++) {
      assertEquals(
          originalMeta.get(i).getLong(1),
          newMeta.get(i).getLong(1),
          "Row " + i + " should preserve _rowaddr");
      assertEquals(
          originalMeta.get(i).getInt(2),
          newMeta.get(i).getInt(2),
          "Row " + i + " should preserve _fragid");
    }
  }

  /**
   * UPDATE COLUMNS FROM on a stable-row-id table must preserve {@code _row_created_at_version} for
   * every row, advance {@code _row_last_updated_at_version} only for the matched row, and leave
   * unmatched rows' last-updated version unchanged. The connector passes matched physical row
   * offsets on commit so Lance can partially refresh last-updated metadata (see
   * lance-format/lance#6734 and the Java {@code Update.updatedFragmentOffsets} API).
   */
  @Test
  public void testUpdateColumnsPreservesCreatedAtAndAdvancesLastUpdatedWithStableRowIds() {
    prepareDatasetWithStableRowIds();

    List<Row> before =
        spark
            .sql(
                String.format(
                    "SELECT id, _row_created_at_version, _row_last_updated_at_version FROM %s ORDER BY id",
                    fullTable))
            .collectAsList();

    // Only update id=2; id=1 and id=3 are unmatched and must not have their last-updated advanced.
    spark.sql(
        String.format(
            "CREATE TEMPORARY VIEW tmp_view_cdf AS SELECT _rowaddr, _fragid, value * 100 AS value FROM %s WHERE id = 2",
            fullTable));
    spark.sql(String.format("ALTER TABLE %s UPDATE COLUMNS value FROM tmp_view_cdf", fullTable));

    List<Row> after =
        spark
            .sql(
                String.format(
                    "SELECT id, _row_created_at_version, _row_last_updated_at_version FROM %s ORDER BY id",
                    fullTable))
            .collectAsList();

    assertEquals(before.size(), after.size());
    for (int i = 0; i < before.size(); i++) {
      Row b = before.get(i);
      Row a = after.get(i);
      int id = b.getInt(0);
      assertEquals(id, a.getInt(0));
      assertEquals(
          b.getLong(1), a.getLong(1), "_row_created_at_version must be unchanged for id=" + id);
      if (id == 2) {
        assertTrue(
            a.getLong(2) > b.getLong(2),
            "_row_last_updated_at_version must advance for matched id=" + id);
      } else {
        assertEquals(
            b.getLong(2),
            a.getLong(2),
            "_row_last_updated_at_version must not change for unmatched id=" + id);
      }
    }
  }

  /**
   * Pins a read version in UpdateColumnsBackfillBatchWrite's constructor, then advances the table
   * with an overwrite before the update driver commit. The stale commit must fail (OCC).
   */
  @Test
  public void testConcurrentUpdateColumnsConflict(TestInfo testInfo) throws Exception {
    String datasetName = testInfo.getTestMethod().get().getName();
    String datasetUri = TestUtils.getDatasetUri(tempDir.toString(), datasetName);
    try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE)) {
      Schema schema =
          new Schema(
              Arrays.asList(
                  new Field("id", FieldType.nullable(new ArrowType.Int(32, true)), null),
                  new Field("value", FieldType.nullable(new ArrowType.Int(32, true)), null)));
      org.lance.Dataset.write()
          .allocator(allocator)
          .uri(datasetUri)
          .schema(schema)
          .execute()
          .close();

      LanceSparkWriteOptions writeOptions = LanceSparkWriteOptions.from(datasetUri);
      StructType dataSchema = LanceArrowUtils.fromArrowSchema(schema);

      LanceBatchWrite initialWrite =
          new LanceBatchWrite(dataSchema, writeOptions, false, null, null, null, null, false, null);
      DataWriterFactory initFactory = initialWrite.createBatchWriterFactory(() -> 1);
      WriterCommitMessage initialMsg;
      try (DataWriter<InternalRow> writer = initFactory.createWriter(0, 0)) {
        for (int i = 0; i < 5; i++) {
          writer.write(new GenericInternalRow(new Object[] {i, i * 10}));
        }
        initialMsg = writer.commit();
      }
      initialWrite.commit(new WriterCommitMessage[] {initialMsg});

      List<String> updateColumns = Collections.singletonList("value");
      StructType updateSchema =
          new StructType()
              .add(LanceConstant.ROW_ADDRESS, DataTypes.LongType, false)
              .add(LanceConstant.FRAGMENT_ID, DataTypes.IntegerType, false)
              .add("value", DataTypes.IntegerType, true);

      UpdateColumnsBackfillBatchWrite updateWrite =
          new UpdateColumnsBackfillBatchWrite(
              updateSchema, writeOptions, updateColumns, null, null, null, null, false);

      DataWriterFactory factory = updateWrite.createBatchWriterFactory(() -> 1);
      WriterCommitMessage updateMsg;
      try (DataWriter<InternalRow> writer = factory.createWriter(0, 0)) {
        for (int i = 0; i < 5; i++) {
          long rowAddr = i;
          writer.write(new GenericInternalRow(new Object[] {rowAddr, 0, i * 999}));
        }
        updateMsg = writer.commit();
      }

      LanceBatchWrite bumpWrite =
          new LanceBatchWrite(dataSchema, writeOptions, true, null, null, null, null, false, null);
      DataWriterFactory bumpFactory = bumpWrite.createBatchWriterFactory(() -> 1);
      WriterCommitMessage bumpMsg;
      try (DataWriter<InternalRow> writer = bumpFactory.createWriter(0, 0)) {
        for (int i = 0; i < 5; i++) {
          writer.write(new GenericInternalRow(new Object[] {i + 100, i * 10}));
        }
        bumpMsg = writer.commit();
      }
      bumpWrite.commit(new WriterCommitMessage[] {bumpMsg});

      assertThrows(
          Exception.class, () -> updateWrite.commit(new WriterCommitMessage[] {updateMsg}));
    }
  }

  @Test
  public void testUpdateColumnsBackfillWithStoredFragmentIdColumn() {
    String table =
        catalogName + ".default.upd_shadow_fragid_" + UUID.randomUUID().toString().replace("-", "");
    spark.sql("CREATE TABLE " + table + " (id INT, value INT, _fragid INT) USING lance");
    spark.sql(
        "INSERT INTO "
            + table
            + " SELECT CAST(id AS INT), CAST(id + 10 AS INT),"
            + " CASE WHEN id = 0 THEN 1 ELSE 99 END FROM range(0, 2, 1, 1)");
    spark.sql(
        "INSERT INTO "
            + table
            + " SELECT CAST(id AS INT), CAST(id + 10 AS INT),"
            + " CASE WHEN id = 2 THEN 0 ELSE 100 END FROM range(2, 4, 1, 1)");

    spark.sql(
        "CREATE OR REPLACE TEMPORARY VIEW upd_shadow_src AS"
            + " SELECT _rowaddr, _fragid, value + 100 AS value FROM "
            + table);
    spark.sql("ALTER TABLE " + table + " UPDATE COLUMNS value FROM upd_shadow_src");

    List<Row> rows =
        spark.sql("SELECT id, value, _fragid FROM " + table + " ORDER BY id").collectAsList();
    assertEquals(4, rows.size());
    assertEquals(110, rows.get(0).getInt(1));
    assertEquals(1, rows.get(0).getInt(2));
    assertEquals(111, rows.get(1).getInt(1));
    assertEquals(99, rows.get(1).getInt(2));
    assertEquals(112, rows.get(2).getInt(1));
    assertEquals(0, rows.get(2).getInt(2));
    assertEquals(113, rows.get(3).getInt(1));
    assertEquals(100, rows.get(3).getInt(2));

    // Also verify updating the stored _fragid column itself works without colliding with routing.
    spark.sql(
        "CREATE OR REPLACE TEMPORARY VIEW upd_shadow_fragid_src AS"
            + " SELECT _rowaddr, _fragid + 1000 AS _fragid FROM "
            + table);
    spark.sql("ALTER TABLE " + table + " UPDATE COLUMNS _fragid FROM upd_shadow_fragid_src");

    List<Row> updatedFragIds =
        spark.sql("SELECT id, _fragid FROM " + table + " ORDER BY id").collectAsList();
    assertEquals(1001, updatedFragIds.get(0).getInt(1));
    assertEquals(1099, updatedFragIds.get(1).getInt(1));
    assertEquals(1000, updatedFragIds.get(2).getInt(1));
    assertEquals(1100, updatedFragIds.get(3).getInt(1));
  }
}
