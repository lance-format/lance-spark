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

import org.lance.spark.LanceConstant;
import org.lance.spark.LanceDataset;
import org.lance.spark.LanceSpark;
import org.lance.spark.LanceSparkWriteOptions;
import org.lance.spark.TestUtils;
import org.lance.spark.utils.Utils;
import org.lance.spark.write.AddColumnsBackfillBatchWrite;
import org.lance.spark.write.LanceBatchWrite;

import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.types.FloatingPointPrecision;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.catalyst.expressions.GenericInternalRow;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.catalog.TableCatalog;
import org.apache.spark.sql.connector.write.DataWriter;
import org.apache.spark.sql.connector.write.DataWriterFactory;
import org.apache.spark.sql.connector.write.WriterCommitMessage;
import org.apache.spark.sql.functions;
import org.apache.spark.sql.types.ArrayType;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.Metadata;
import org.apache.spark.sql.types.MetadataBuilder;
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
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public abstract class BaseAddColumnsBackfillTest {
  protected String catalogName = "lance_test";
  protected String tableName = "add_column_backfill";
  protected String fullTable = catalogName + ".default." + tableName;

  protected SparkSession spark;

  @TempDir Path tempDir;

  @BeforeEach
  public void setup() throws IOException {
    spark =
        SparkSession.builder()
            .appName("dataframe-addcolumn-test")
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
    spark.sql(String.format("create table %s (id int, text string) using lance;", fullTable));
    spark.sql(
        String.format(
            "insert into %s (id, text) values %s ;",
            fullTable,
            IntStream.range(0, 10)
                .boxed()
                .map(i -> String.format("(%d, 'text_%d')", i, i))
                .collect(Collectors.joining(","))));
  }

  /** Same row count as prepareDataset() but with stable row IDs for CDF version columns. */
  protected void prepareDatasetWithStableRowIds() {
    spark.sql(
        String.format(
            "create table %s (id int, text string) using lance "
                + "TBLPROPERTIES ('enable_stable_row_ids' = 'true')",
            fullTable));
    spark.sql(
        String.format(
            "insert into %s (id, text) values %s ;",
            fullTable,
            IntStream.range(0, 10)
                .boxed()
                .map(i -> String.format("(%d, 'text_%d')", i, i))
                .collect(Collectors.joining(","))));
  }

  @Test
  public void testTransactionPropertiesBackfill() throws Exception {
    prepareDataset();
    spark
        .table(fullTable)
        .select("_rowaddr", "_fragid", "id")
        .withColumn("derived", functions.expr("id * 100"))
        .createOrReplaceTempView("properties_source");
    LanceSpark.executeSql(
        spark,
        "ALTER TABLE " + fullTable + " ADD COLUMNS derived FROM properties_source",
        Collections.singletonMap("request", "add-columns"));
    TableCatalog catalog =
        (TableCatalog) spark.sessionState().catalogManager().catalog(catalogName);
    LanceDataset table =
        (LanceDataset) catalog.loadTable(Identifier.of(new String[] {"default"}, tableName));
    assertEquals(
        Collections.singletonMap("request", "add-columns"),
        TestUtils.readTransactionProperties(table.readOptions()));
    assertEquals(4500, spark.sql("SELECT SUM(derived) FROM " + fullTable).first().getLong(0));
  }

  @Test
  public void testWithDataFrame() {
    prepareDataset();

    // Read back and verify
    Dataset<Row> result = spark.table(fullTable);
    assertEquals(10, result.count(), "Should have 10 rows");

    result = result.select("_rowaddr", "_fragid", "id");

    // Add new column
    Dataset<Row> df2 =
        result
            .withColumn("new_col1", functions.expr("id * 100"))
            .withColumn("new_col2", functions.expr("id * 2"));

    df2.createOrReplaceTempView("tmp_view");
    spark.sql(
        String.format("alter table %s add columns new_col1, new_col2 from tmp_view", fullTable));

    Assertions.assertEquals(
        "[[0,0,0,text_0], [1,100,2,text_1], [2,200,4,text_2], [3,300,6,text_3], [4,400,8,text_4], [5,500,10,text_5], [6,600,12,text_6], [7,700,14,text_7], [8,800,16,text_8], [9,900,18,text_9]]",
        spark
            .table(fullTable)
            .select("id", "new_col1", "new_col2", "text")
            .collectAsList()
            .toString());
  }

  @Test
  public void testWithSql() {
    prepareDataset();

    spark.sql(
        String.format(
            "create temporary view tmp_view as select _rowaddr, _fragid, id * 100 as new_col1, id * 2 as new_col2, id * 3 as new_col3 from %s;",
            fullTable));
    spark.sql(
        String.format("alter table %s add columns new_col1, new_col2 from tmp_view", fullTable));

    Assertions.assertEquals(
        "[[0,0,0,text_0], [1,100,2,text_1], [2,200,4,text_2], [3,300,6,text_3], [4,400,8,text_4], [5,500,10,text_5], [6,600,12,text_6], [7,700,14,text_7], [8,800,16,text_8], [9,900,18,text_9]]",
        spark
            .sql(String.format("select id, new_col1, new_col2, text from %s", fullTable))
            .collectAsList()
            .toString());
  }

  @Test
  public void testAddExistedColumns() {
    prepareDataset();

    spark.sql(
        String.format(
            "create temporary view tmp_view as select _rowaddr, _fragid, id * 100 as id, id * 2 as new_col2 from %s;",
            fullTable));
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            spark.sql(
                String.format("alter table %s add columns id, new_col2 from tmp_view", fullTable)),
        "Can't add existed columns: id");
  }

  @Test
  public void testNullFloat32VectorsPreserveRowsAndSupportUpdates() throws Exception {
    prepareDataset();
    spark.sql("INSERT INTO " + fullTable + " VALUES (10, 'text_10')");
    List<Row> before =
        spark.sql("SELECT id, text FROM " + fullTable + " ORDER BY id").collectAsList();
    Metadata metadata = new MetadataBuilder().putLong("arrow.fixed-size-list.size", 1024L).build();
    ArrayType floatArray = DataTypes.createArrayType(DataTypes.FloatType, false);
    spark
        .table(fullTable)
        .where("id < 5")
        .select(
            functions.col("_rowaddr"),
            functions.col("_fragid"),
            functions.lit(null).cast(floatArray).as("embedding", metadata),
            functions.lit(null).cast(floatArray).as("sparse_weights"))
        .createOrReplaceTempView("null_vectors_source");
    spark.sql(
        "ALTER TABLE "
            + fullTable
            + " ADD COLUMNS embedding, sparse_weights FROM null_vectors_source");

    assertEquals(
        before, spark.sql("SELECT id, text FROM " + fullTable + " ORDER BY id").collectAsList());
    for (Row row :
        spark.sql("SELECT embedding, sparse_weights FROM " + fullTable).collectAsList()) {
      assertTrue(row.isNullAt(0));
      assertTrue(row.isNullAt(1));
    }
    TableCatalog catalog =
        (TableCatalog) spark.sessionState().catalogManager().catalog(catalogName);
    LanceDataset table =
        (LanceDataset) catalog.loadTable(Identifier.of(new String[] {"default"}, tableName));
    try (org.lance.Dataset dataset = Utils.openDatasetBuilder(table.readOptions()).build()) {
      assertTrue(dataset.getFragments().size() > 1);
      Field embedding = dataset.getSchema().findField("embedding");
      assertEquals(new ArrowType.FixedSizeList(1024), embedding.getType());
      assertEquals(
          new ArrowType.FloatingPoint(FloatingPointPrecision.SINGLE),
          embedding.getChildren().get(0).getType());
      Field sparseWeights = dataset.getSchema().findField("sparse_weights");
      assertEquals(ArrowType.List.INSTANCE, sparseWeights.getType());
      assertEquals(
          new ArrowType.FloatingPoint(FloatingPointPrecision.SINGLE),
          sparseWeights.getChildren().get(0).getType());
    }

    spark
        .table(fullTable)
        .where("id = 2")
        .select(
            functions.col("_rowaddr"),
            functions.col("_fragid"),
            functions.expr("array_repeat(CAST(0.25 AS FLOAT), 1024)").as("embedding", metadata),
            functions.expr("array(CAST(0.5 AS FLOAT))").as("sparse_weights"))
        .createOrReplaceTempView("vectors_update_source");
    spark.sql(
        "ALTER TABLE "
            + fullTable
            + " UPDATE COLUMNS embedding, sparse_weights FROM vectors_update_source");
    List<Row> after =
        spark
            .sql("SELECT id, text, embedding, sparse_weights FROM " + fullTable + " ORDER BY id")
            .collectAsList();
    assertEquals(before.size(), after.size());
    for (Row row : after) {
      assertEquals("text_" + row.getInt(0), row.getString(1));
      if (row.getInt(0) == 2) {
        assertEquals(Collections.nCopies(1024, 0.25f), row.getList(2));
        assertEquals(Collections.singletonList(0.5f), row.getList(3));
      } else {
        assertTrue(row.isNullAt(2));
        assertTrue(row.isNullAt(3));
      }
    }
  }

  @Test
  public void testAddRowsNotAligned() {
    prepareDataset();

    // Add a new String column (which can be null)
    // New records are not aligned with existing records
    spark.sql(
        String.format(
            "create temporary view tmp_view as select _rowaddr, _fragid, concat('new_col_1_', id) as new_col1 from %s where id in (0, 1, 4, 8, 9);",
            fullTable));
    spark.sql(String.format("alter table %s add columns new_col1 from tmp_view", fullTable));

    Assertions.assertEquals(
        "[[0,new_col_1_0,text_0], [1,new_col_1_1,text_1], [2,null,text_2], [3,null,text_3], [4,new_col_1_4,text_4], [5,null,text_5], [6,null,text_6], [7,null,text_7], [8,new_col_1_8,text_8], [9,new_col_1_9,text_9]]",
        spark
            .sql(String.format("select id, new_col1, text from %s", fullTable))
            .collectAsList()
            .toString());
  }

  @Test
  public void testAddStructColumn() {
    prepareDataset();

    spark.sql(
        String.format(
            "create temporary view tmp_view as select _rowaddr, _fragid, named_struct('id', id, 'name', concat('name_', id)) as struct_col from %s;",
            fullTable));
    spark.sql(String.format("alter table %s add columns struct_col from tmp_view", fullTable));

    for (Row row :
        spark.sql(String.format("select id, struct_col from %s", fullTable)).collectAsList()) {
      int id = row.getInt(0);
      Row structCol = row.getStruct(1);
      Assertions.assertEquals(id, structCol.getInt(0));
      Assertions.assertEquals("name_" + id, structCol.getString(1));
    }
  }

  /**
   * With stable row IDs enabled, ADD COLUMNS FROM should advance _row_last_updated_at_version for
   * rewritten rows and leave _row_created_at_version unchanged.
   */
  @Test
  public void testAddColumnsPreservesCreatedAtAndAdvancesLastUpdatedWithStableRowIds() {
    prepareDatasetWithStableRowIds();

    List<Row> before =
        spark
            .sql(
                String.format(
                    "SELECT id, _row_created_at_version, _row_last_updated_at_version FROM %s ORDER BY id",
                    fullTable))
            .collectAsList();

    spark.sql(
        String.format(
            "CREATE TEMPORARY VIEW tmp_view_cdf AS SELECT _rowaddr, _fragid, id * 100 AS new_col1 FROM %s",
            fullTable));
    spark.sql(String.format("ALTER TABLE %s ADD COLUMNS new_col1 FROM tmp_view_cdf", fullTable));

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
      assertEquals(b.getInt(0), a.getInt(0));
      assertEquals(
          b.getLong(1),
          a.getLong(1),
          "_row_created_at_version must be unchanged for id=" + b.getInt(0));
      assertTrue(
          a.getLong(2) > b.getLong(2),
          "_row_last_updated_at_version should advance after ADD COLUMNS for id=" + a.getInt(0));
    }
  }

  /**
   * Pins a read version in AddColumnsBackfillBatchWrite's constructor, then advances the table with
   * an overwrite before the backfill driver commit. The stale commit must fail (OCC).
   */
  @Test
  public void testConcurrentAddColumnsConflict(TestInfo testInfo) throws Exception {
    String datasetName = testInfo.getTestMethod().get().getName();
    String datasetUri = TestUtils.getDatasetUri(tempDir.toString(), datasetName);
    try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE)) {
      Field field = new Field("id", FieldType.nullable(new ArrowType.Int(32, true)), null);
      Schema schema = new Schema(Collections.singletonList(field));
      org.lance.Dataset.write()
          .allocator(allocator)
          .uri(datasetUri)
          .schema(schema)
          .execute()
          .close();

      LanceSparkWriteOptions writeOptions = LanceSparkWriteOptions.from(datasetUri);
      StructType idSchema = LanceArrowUtils.fromArrowSchema(schema);

      LanceBatchWrite initialWrite =
          new LanceBatchWrite(idSchema, writeOptions, false, null, null, null, null, false, null);
      DataWriterFactory initFactory = initialWrite.createBatchWriterFactory(() -> 1);
      WriterCommitMessage initialMsg;
      try (DataWriter<InternalRow> writer = initFactory.createWriter(0, 0)) {
        for (int i = 0; i < 5; i++) {
          writer.write(new GenericInternalRow(new Object[] {i}));
        }
        initialMsg = writer.commit();
      }
      initialWrite.commit(new WriterCommitMessage[] {initialMsg});

      List<String> newColumns = Collections.singletonList("new_col");
      StructType backfillSchema =
          new StructType()
              .add(LanceConstant.ROW_ADDRESS, DataTypes.LongType, false)
              .add(LanceConstant.FRAGMENT_ID, DataTypes.IntegerType, false)
              .add("new_col", DataTypes.IntegerType, true);

      AddColumnsBackfillBatchWrite backfillWrite =
          new AddColumnsBackfillBatchWrite(
              backfillSchema, writeOptions, newColumns, null, null, null, null, false);

      DataWriterFactory factory = backfillWrite.createBatchWriterFactory(() -> 1);
      WriterCommitMessage backfillMsg;
      try (DataWriter<InternalRow> writer = factory.createWriter(0, 0)) {
        for (int i = 0; i < 5; i++) {
          long rowAddr = i;
          writer.write(new GenericInternalRow(new Object[] {rowAddr, 0, i * 100}));
        }
        backfillMsg = writer.commit();
      }

      LanceBatchWrite bumpWrite =
          new LanceBatchWrite(idSchema, writeOptions, true, null, null, null, null, false, null);
      DataWriterFactory bumpFactory = bumpWrite.createBatchWriterFactory(() -> 1);
      WriterCommitMessage bumpMsg;
      try (DataWriter<InternalRow> writer = bumpFactory.createWriter(0, 0)) {
        for (int i = 0; i < 5; i++) {
          writer.write(new GenericInternalRow(new Object[] {i + 100}));
        }
        bumpMsg = writer.commit();
      }
      bumpWrite.commit(new WriterCommitMessage[] {bumpMsg});

      assertThrows(
          Exception.class, () -> backfillWrite.commit(new WriterCommitMessage[] {backfillMsg}));
    }
  }

  @Test
  public void testAddColumnsBackfillWithStoredFragmentIdColumn() {
    String table =
        catalogName + ".default.add_shadow_fragid_" + UUID.randomUUID().toString().replace("-", "");
    spark.sql("CREATE TABLE " + table + " (id INT, value INT, _fragid INT) USING lance");
    // Fragment 0 holds stored _fragid values (1, 99) and fragment 1 holds (0, 100), shadowing
    // physical fragment IDs and varying within a fragment.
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
        "CREATE OR REPLACE TEMPORARY VIEW add_shadow_src AS"
            + " SELECT _rowaddr, _fragid, value + 100 AS extra FROM "
            + table);
    spark.sql("ALTER TABLE " + table + " ADD COLUMNS extra FROM add_shadow_src");

    List<Row> rows =
        spark.sql("SELECT id, extra, _fragid FROM " + table + " ORDER BY id").collectAsList();
    assertEquals(4, rows.size());
    assertEquals(110, rows.get(0).getInt(1));
    assertEquals(1, rows.get(0).getInt(2));
    assertEquals(111, rows.get(1).getInt(1));
    assertEquals(99, rows.get(1).getInt(2));
    assertEquals(112, rows.get(2).getInt(1));
    assertEquals(0, rows.get(2).getInt(2));
    assertEquals(113, rows.get(3).getInt(1));
    assertEquals(100, rows.get(3).getInt(2));
  }
}
