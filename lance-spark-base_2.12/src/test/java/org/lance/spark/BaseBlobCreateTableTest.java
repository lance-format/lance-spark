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
package org.lance.spark;

import org.lance.spark.utils.BlobUtils;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.catalog.TableCatalog;
import org.apache.spark.sql.connector.expressions.Transform;
import org.apache.spark.sql.types.ArrayType;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.Metadata;
import org.apache.spark.sql.types.MetadataBuilder;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.util.LanceArrowUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;
import static org.lance.spark.LanceConstant.BLOB_POSITION_SUFFIX;
import static org.lance.spark.LanceConstant.BLOB_SIZE_SUFFIX;

public abstract class BaseBlobCreateTableTest {
  private SparkSession spark;
  private static final String catalogName = "lance_ns";

  @TempDir protected Path tempDir;

  @BeforeEach
  void setup() {
    spark =
        SparkSession.builder()
            .appName("blob-create-table-test")
            .master("local[*]")
            .config(
                "spark.sql.catalog." + catalogName, "org.lance.spark.LanceNamespaceSparkCatalog")
            .config("spark.sql.catalog." + catalogName + ".impl", "dir")
            .config("spark.sql.catalog." + catalogName + "." + "root", tempDir.toString())
            .getOrCreate();
    // Create default namespace for multi-level namespace mode
    spark.sql("CREATE NAMESPACE IF NOT EXISTS " + catalogName + ".default");
  }

  @AfterEach
  void tearDown() {
    if (spark != null) {
      spark.stop();
    }
  }

  // ==================== Blob Encoding Tests ====================
  // These tests verify that when a table is created with blob encoding property,
  // subsequent DataFrame writes don't need to set the blob encoding metadata.

  /** Helper method to verify a field has blob v1 encoding metadata set. */
  private void assertBlobMetadata(StructType schema, String fieldName) {
    StructField field = schema.apply(fieldName);
    assertNotNull(field, fieldName + " field should exist in schema");
    assertTrue(
        field.metadata().contains(BlobUtils.LANCE_ENCODING_BLOB_KEY),
        fieldName + " field should have " + BlobUtils.LANCE_ENCODING_BLOB_KEY + " metadata");
    assertEquals(
        BlobUtils.LANCE_ENCODING_BLOB_VALUE,
        field.metadata().getString(BlobUtils.LANCE_ENCODING_BLOB_KEY),
        BlobUtils.LANCE_ENCODING_BLOB_KEY + " metadata should be 'true'");
    assertFalse(
        BlobUtils.isBlobV2SparkField(field),
        fieldName + " should not be tagged as blob v2 below file_format_version 2.2");
  }

  @Test
  public void testBlobWithSqlTblProperties() {
    // Test creating table with SQL TBLPROPERTIES and mixed INSERT INTO / DataFrame writes
    String tableName = "blob_sql_" + System.currentTimeMillis();

    // Create table with blob column using SQL TBLPROPERTIES
    spark.sql(
        "CREATE TABLE IF NOT EXISTS "
            + catalogName
            + ".default."
            + tableName
            + " ("
            + "id INT NOT NULL, "
            + "data BINARY"
            + ") USING lance "
            + "TBLPROPERTIES ("
            + "'data.lance.encoding' = 'blob', "
            + "'file_format_version' = '2.1'"
            + ")");

    // Verify schema has blob metadata
    assertBlobMetadata(spark.table(catalogName + ".default." + tableName).schema(), "data");

    // Write 1: SQL INSERT
    String testData1 = "SQL insert content 1";
    String testData2 = "SQL insert content 2";
    spark.sql(
        "INSERT INTO "
            + catalogName
            + ".default."
            + tableName
            + " VALUES "
            + "(1, X'"
            + bytesToHex(testData1.getBytes(StandardCharsets.UTF_8))
            + "'), "
            + "(2, X'"
            + bytesToHex(testData2.getBytes(StandardCharsets.UTF_8))
            + "')");

    // Verify schema still has metadata after write
    assertBlobMetadata(spark.table(catalogName + ".default." + tableName).schema(), "data");

    // Write 2: DataFrame append with plain schema (no metadata needed)
    List<Row> rows = new ArrayList<>();
    Random random = new Random(42);
    for (int i = 10; i < 13; i++) {
      byte[] largeData = new byte[100000]; // 100KB
      random.nextBytes(largeData);
      rows.add(RowFactory.create(i, largeData));
    }

    // Plain schema WITHOUT blob metadata
    StructType plainSchema =
        new StructType(
            new StructField[] {
              DataTypes.createStructField("id", DataTypes.IntegerType, false),
              DataTypes.createStructField("data", DataTypes.BinaryType, true)
            });

    Dataset<Row> df = spark.createDataFrame(rows, plainSchema);
    try {
      df.writeTo(catalogName + ".default." + tableName).append();
    } catch (Exception e) {
      fail("Failed to append DataFrame: " + e.getMessage());
    }

    // Verify schema still has metadata
    assertBlobMetadata(spark.table(catalogName + ".default." + tableName).schema(), "data");

    // Write 3: Another SQL INSERT
    String testData3 = "Another SQL insert";
    spark.sql(
        "INSERT INTO "
            + catalogName
            + ".default."
            + tableName
            + " VALUES "
            + "(20, X'"
            + bytesToHex(testData3.getBytes(StandardCharsets.UTF_8))
            + "')");

    // Verify total count (2 + 3 + 1 = 6 rows)
    Dataset<Row> result =
        spark.sql("SELECT COUNT(*) FROM " + catalogName + ".default." + tableName);
    assertEquals(6L, result.collectAsList().get(0).getLong(0));

    // Verify blob data is returned as empty (not materialized)
    Dataset<Row> blobData =
        spark.sql(
            "SELECT id, data FROM " + catalogName + ".default." + tableName + " WHERE id = 11");
    List<Row> blobRows = blobData.collectAsList();
    assertEquals(1, blobRows.size());
    Object blob = blobRows.get(0).get(1);
    assertNotNull(blob);
    // Blob data is not fully materialized on scan — it contains a compact blob reference
    // that can be used to fetch the actual bytes (e.g. via take_blobs or during INSERT INTO).
    assertTrue(blob instanceof byte[], "Blob data should be byte array");

    // Clean up
    spark.sql("DROP TABLE IF EXISTS " + catalogName + ".default." + tableName);
  }

  @Test
  public void testBlobWithTablePropertyAPI() {
    // Test creating table with DataFrame tableProperty() API and subsequent writes
    String tableName = "blob_df_api_" + System.currentTimeMillis();

    // Initial data
    List<Row> rows = new ArrayList<>();
    Random random = new Random(42);
    for (int i = 0; i < 3; i++) {
      byte[] largeData = new byte[100000]; // 100KB
      random.nextBytes(largeData);
      rows.add(RowFactory.create(i, largeData));
    }

    // Plain schema WITHOUT blob metadata
    StructType schema =
        new StructType(
            new StructField[] {
              DataTypes.createStructField("id", DataTypes.IntegerType, false),
              DataTypes.createStructField("data", DataTypes.BinaryType, true)
            });

    Dataset<Row> df = spark.createDataFrame(rows, schema);

    // Create table with tableProperty API
    df.writeTo(catalogName + ".default." + tableName)
        .tableProperty("data.lance.encoding", "blob")
        .tableProperty("file_format_version", "2.1")
        .createOrReplace();

    // Verify schema has blob metadata
    assertBlobMetadata(spark.table(catalogName + ".default." + tableName).schema(), "data");

    // Subsequent DataFrame append (no metadata needed)
    List<Row> moreRows = new ArrayList<>();
    for (int i = 10; i < 13; i++) {
      byte[] largeData = new byte[100000]; // 100KB
      random.nextBytes(largeData);
      moreRows.add(RowFactory.create(i, largeData));
    }
    Dataset<Row> df2 = spark.createDataFrame(moreRows, schema);
    try {
      df2.writeTo(catalogName + ".default." + tableName).append();
    } catch (Exception e) {
      fail("Failed to append DataFrame: " + e.getMessage());
    }

    // Verify schema still has metadata
    assertBlobMetadata(spark.table(catalogName + ".default." + tableName).schema(), "data");

    // Verify total count (3 + 3 = 6 rows)
    Dataset<Row> result =
        spark.sql("SELECT COUNT(*) FROM " + catalogName + ".default." + tableName);
    assertEquals(6L, result.collectAsList().get(0).getLong(0));

    // Verify blob data is returned as empty (not materialized)
    Dataset<Row> blobData =
        spark.sql(
            "SELECT id, data FROM " + catalogName + ".default." + tableName + " WHERE id = 11");
    List<Row> blobRows = blobData.collectAsList();
    assertEquals(1, blobRows.size());
    Object blob = blobRows.get(0).get(1);
    assertNotNull(blob);
    // Blob data is not fully materialized on scan — it contains a compact blob reference
    // that can be used to fetch the actual bytes (e.g. via take_blobs or during INSERT INTO).
    assertTrue(blob instanceof byte[], "Blob data should be byte array");

    // Clean up
    spark.sql("DROP TABLE IF EXISTS " + catalogName + ".default." + tableName);
  }

  @Test
  public void testCreateEmptyTableWithBlobAndSQLInsert() {
    String tableName = "blob_empty_table_" + System.currentTimeMillis();

    // Create empty table with blob column using TBLPROPERTIES
    spark.sql(
        "CREATE TABLE IF NOT EXISTS "
            + catalogName
            + ".default."
            + tableName
            + " ("
            + "id INT NOT NULL, "
            + "text STRING, "
            + "blob_data BINARY"
            + ") USING lance "
            + "TBLPROPERTIES ("
            + "'blob_data.lance.encoding' = 'blob', "
            + "'file_format_version' = '2.1'"
            + ")");

    // Verify table was created
    Dataset<Row> tables = spark.sql("SHOW TABLES IN " + catalogName + ".default");
    List<Row> tableList = tables.collectAsList();
    boolean found = tableList.stream().anyMatch(row -> tableName.equals(row.getString(1)));
    assertTrue(found, "Table should be created");

    // Insert data using SQL (with smaller test data for SQL insert)
    String testData1 = "This is test blob data 1";
    String testData2 = "This is test blob data 2";
    spark.sql(
        "INSERT INTO "
            + catalogName
            + ".default."
            + tableName
            + " VALUES "
            + "(1, 'first text', X'"
            + bytesToHex(testData1.getBytes(StandardCharsets.UTF_8))
            + "'), "
            + "(2, 'second text', X'"
            + bytesToHex(testData2.getBytes(StandardCharsets.UTF_8))
            + "')");

    // Query the table to verify data was inserted
    Dataset<Row> result =
        spark.sql("SELECT COUNT(*) FROM " + catalogName + ".default." + tableName);
    assertEquals(2L, result.collectAsList().get(0).getLong(0));

    // Query with projection
    Dataset<Row> projection =
        spark.sql("SELECT id, text FROM " + catalogName + ".default." + tableName + " ORDER BY id");
    List<Row> rows = projection.collectAsList();
    assertEquals(2, rows.size());
    assertEquals(1, rows.get(0).getInt(0));
    assertEquals("first text", rows.get(0).getString(1));
    assertEquals(2, rows.get(1).getInt(0));
    assertEquals("second text", rows.get(1).getString(1));

    // Also verify the blob data structure
    Dataset<Row> blobQuery =
        spark.sql(
            "SELECT id, blob_data FROM " + catalogName + ".default." + tableName + " ORDER BY id");
    List<Row> blobRows = blobQuery.collectAsList();
    assertEquals(2, blobRows.size());

    // Verify each blob is returned as empty binary data (not materialized)
    for (Row row : blobRows) {
      Object blobData = row.get(1);
      assertNotNull(blobData);
      assertTrue(blobData instanceof byte[], "Blob data should be byte array");

      byte[] blobBytes = (byte[]) blobData;
      // Blob data is not materialized, so we get empty arrays
      // Blob data is not fully materialized on scan — it contains a compact blob reference
      assertNotNull(blobBytes, "Blob data should not be null");
    }

    // Clean up
    spark.sql("DROP TABLE IF EXISTS " + catalogName + ".default." + tableName);
  }

  @Test
  public void testCreateTableWithMultipleBlobColumns() {
    String tableName = "blob_table_multi_" + System.currentTimeMillis();

    // Create table with multiple blob columns using TBLPROPERTIES
    spark.sql(
        "CREATE TABLE IF NOT EXISTS "
            + catalogName
            + ".default."
            + tableName
            + " ("
            + "id INT NOT NULL, "
            + "blob1 BINARY, "
            + "regular_binary BINARY, "
            + "blob2 BINARY"
            + ") USING lance "
            + "TBLPROPERTIES ("
            + "'blob1.lance.encoding' = 'blob', "
            + "'blob2.lance.encoding' = 'blob', "
            + "'file_format_version' = '2.1'"
            + ")");

    // Verify table was created
    Dataset<Row> tables = spark.sql("SHOW TABLES IN " + catalogName + ".default");
    List<Row> tableList = tables.collectAsList();
    boolean found = tableList.stream().anyMatch(row -> tableName.equals(row.getString(1)));
    assertTrue(found, "Table should be created");

    // Clean up
    spark.sql("DROP TABLE IF EXISTS " + catalogName + ".default." + tableName);
  }

  @Test
  public void testCreateTableWithInvalidBlobType() {
    String tableName = "blob_table_invalid_" + System.currentTimeMillis();

    // Try to create table with non-binary blob column (should fail)
    try {
      spark.sql(
          "CREATE TABLE IF NOT EXISTS "
              + catalogName
              + ".default."
              + tableName
              + " ("
              + "id INT NOT NULL, "
              + "blob_data STRING"
              + ") USING lance "
              + "TBLPROPERTIES ("
              + "'blob_data.lance.encoding' = 'blob'"
              + ")");
      fail("Should throw exception for non-binary blob column");
    } catch (Exception e) {
      // Expected exception
      assertTrue(
          e.getMessage().contains("must have BINARY type")
              || e.getCause().getMessage().contains("must have BINARY type"));
    }
  }

  @Test
  public void testBlobVirtualColumns() {
    String tableName = "blob_virtual_columns_" + System.currentTimeMillis();

    // Create table with blob column
    spark.sql(
        "CREATE TABLE IF NOT EXISTS "
            + catalogName
            + ".default."
            + tableName
            + " ("
            + "id INT NOT NULL, "
            + "data BINARY"
            + ") USING lance "
            + "TBLPROPERTIES ("
            + "'data.lance.encoding' = 'blob', "
            + "'file_format_version' = '2.1'"
            + ")");

    // Insert test data using plain schema (no metadata needed)
    List<Row> rows = new ArrayList<>();
    Random random = new Random(42);
    for (int i = 0; i < 5; i++) {
      byte[] largeData = new byte[100000]; // 100KB
      random.nextBytes(largeData);
      rows.add(RowFactory.create(i, largeData));
    }

    // Plain schema WITHOUT blob metadata
    StructType schema =
        new StructType(
            new StructField[] {
              DataTypes.createStructField("id", DataTypes.IntegerType, false),
              DataTypes.createStructField("data", DataTypes.BinaryType, true)
            });

    Dataset<Row> df = spark.createDataFrame(rows, schema);
    try {
      // Use coalesce(1) to write all data to a single partition/file
      // This ensures all blobs are in the same blob file with sequential positions
      df.coalesce(1).writeTo(catalogName + ".default." + tableName).append();
    } catch (Exception e) {
      fail("Failed to append data to table: " + e.getMessage());
    }

    // Test that we can select virtual columns for blob position and size
    Dataset<Row> result =
        spark.sql(
            "SELECT id, data, data"
                + BLOB_POSITION_SUFFIX
                + ", data"
                + BLOB_SIZE_SUFFIX
                + " FROM "
                + catalogName
                + ".default."
                + tableName
                + " ORDER BY id");

    List<Row> resultRows = result.collectAsList();
    assertEquals(5, resultRows.size());

    // Track all positions to verify they are all covered
    Set<Long> positions = new HashSet<>();
    int positionCount = 0;

    // Verify blob data and virtual columns
    for (Row row : resultRows) {
      // Verify blob data is returned as empty byte array (not materialized)
      Object blobData = row.get(1);
      assertNotNull(blobData);
      assertTrue(blobData instanceof byte[], "Blob data should be byte array");
      byte[] blobBytes = (byte[]) blobData;
      // Blob data is not fully materialized on scan — it contains a compact blob reference
      assertNotNull(blobBytes, "Blob data should not be null");

      // Verify virtual columns for position and size
      long position = row.getLong(2);
      long size = row.getLong(3);

      // Position should be non-negative
      assertTrue(position >= 0, "Blob position should be non-negative");

      // Size should match the original data size (100KB)
      assertEquals(100000L, size, "Blob size should match original data size");

      // Collect all positions to verify they all exist
      positions.add(position);
      positionCount++;
    }

    // Verify all positions are covered (all rows have positions in the set)
    assertEquals(5, positionCount, "All blob rows should have positions");
    assertEquals(5, positions.size(), "All blob positions should be unique");

    // Clean up
    spark.sql("DROP TABLE IF EXISTS " + catalogName + ".default." + tableName);
  }

  @Test
  public void testBlobV1VirtualColumnsWithoutBaseColumnAndInFilters() {
    String tableName = "blob_virtual_only_" + System.currentTimeMillis();
    String fqTable = catalogName + ".default." + tableName;
    spark.sql(
        "CREATE TABLE "
            + fqTable
            + " (id INT, title STRING, content BINARY) USING lance TBLPROPERTIES ("
            + "'content.lance.encoding' = 'blob', 'file_format_version' = '2.1')");
    // "HelloWorld" (10 bytes) and "Hi" (2 bytes)
    spark.sql(
        "INSERT INTO " + fqTable + " VALUES (1, 'a', X'48656C6C6F576F726C64'), (2, 'b', X'4869')");

    // Only virtual columns, without the base blob column
    List<Row> rows =
        spark
            .sql(
                "SELECT id, title, content__blob_pos, content__blob_size FROM "
                    + fqTable
                    + " WHERE id = 1")
            .collectAsList();
    assertEquals(1, rows.size());
    assertEquals(1, rows.get(0).getInt(0));
    assertEquals("a", rows.get(0).getString(1));
    assertTrue(rows.get(0).getLong(2) >= 0, "Blob position should be non-negative");
    assertEquals(10L, rows.get(0).getLong(3));

    // Filter on a virtual column without projecting it or the base column
    rows =
        spark
            .sql("SELECT id FROM " + fqTable + " WHERE content__blob_size > 5 ORDER BY id")
            .collectAsList();
    assertEquals(1, rows.size());
    assertEquals(1, rows.get(0).getInt(0));

    // Filter on a virtual column together with the base column and a pushable predicate
    rows =
        spark
            .sql(
                "SELECT id, content, content__blob_size FROM "
                    + fqTable
                    + " WHERE content__blob_size = 2 AND id >= 1 ORDER BY id")
            .collectAsList();
    assertEquals(1, rows.size());
    assertEquals(2, rows.get(0).getInt(0));
    assertNotNull(rows.get(0).get(1));
    assertEquals(2L, rows.get(0).getLong(2));

    spark.sql("DROP TABLE IF EXISTS " + fqTable);
  }

  @Test
  public void testBlobV2SupportsSqlInsertAndDataFrameAppend() {
    String tableName = "blob_v2_sql_" + System.currentTimeMillis();

    spark.sql(
        "CREATE TABLE IF NOT EXISTS "
            + catalogName
            + ".default."
            + tableName
            + " ("
            + "id INT NOT NULL, "
            + "data BINARY"
            + ") USING lance "
            + "TBLPROPERTIES ("
            + "'data.lance.encoding' = 'blob', "
            + "'file_format_version' = '2.2'"
            + ")");

    String testData1 = "SQL insert content 1";
    String testData2 = "SQL insert content 2";
    spark.sql(
        "INSERT INTO "
            + catalogName
            + ".default."
            + tableName
            + " VALUES "
            + "(1, X'"
            + bytesToHex(testData1.getBytes(StandardCharsets.UTF_8))
            + "'), "
            + "(2, X'"
            + bytesToHex(testData2.getBytes(StandardCharsets.UTF_8))
            + "')");

    List<Row> rows = new ArrayList<>();
    Random random = new Random(42);
    for (int i = 10; i < 13; i++) {
      byte[] largeData = new byte[100000]; // 100KB
      random.nextBytes(largeData);
      rows.add(RowFactory.create(i, largeData));
    }
    StructType plainSchema =
        new StructType(
            new StructField[] {
              DataTypes.createStructField("id", DataTypes.IntegerType, false),
              DataTypes.createStructField("data", DataTypes.BinaryType, true)
            });
    Dataset<Row> df = spark.createDataFrame(rows, plainSchema);
    assertDoesNotThrow(() -> df.writeTo(catalogName + ".default." + tableName).append());

    Dataset<Row> count = spark.sql("SELECT COUNT(*) FROM " + catalogName + ".default." + tableName);
    assertEquals(5L, count.collectAsList().get(0).getLong(0));

    List<Row> descriptors =
        spark
            .sql(
                "SELECT id, data.size AS sz FROM "
                    + catalogName
                    + ".default."
                    + tableName
                    + " ORDER BY id")
            .collectAsList();

    assertEquals(5, descriptors.size());
    assertEquals(testData1.getBytes(StandardCharsets.UTF_8).length, descriptors.get(0).getLong(1));
    assertEquals(testData2.getBytes(StandardCharsets.UTF_8).length, descriptors.get(1).getLong(1));
    assertEquals(100000L, descriptors.get(2).getLong(1));
    assertBlobV2Metadata(spark.table(catalogName + ".default." + tableName).schema(), "data");
    spark.sql("DROP TABLE IF EXISTS " + catalogName + ".default." + tableName);
  }

  /** Blob v2 array elements read back as descriptors; plain {@code array<binary>} appends work. */
  @Test
  public void testBlobV2ArrayElementsReadAsDescriptors() {
    String path = tempDir.resolve("blob_v2_array").toString();
    Metadata blobElement =
        new MetadataBuilder()
            .putString(BlobUtils.ARROW_EXTENSION_NAME_KEY, BlobUtils.ARROW_EXTENSION_BLOB_V2)
            .build();
    Metadata framesMetadata =
        new MetadataBuilder()
            .putString(LanceArrowUtils.LANCE_ELEMENT_METADATA_KEY(), blobElement.json())
            .build();
    ArrayType binaryArray = DataTypes.createArrayType(DataTypes.BinaryType, true);
    StructType blobSchema =
        new StructType()
            .add("clip_id", DataTypes.IntegerType, false)
            .add("frames", binaryArray, true, framesMetadata);
    StructType plainSchema =
        new StructType()
            .add("clip_id", DataTypes.IntegerType, false)
            .add("frames", binaryArray, true);

    byte[] small = "frame-1".getBytes(StandardCharsets.UTF_8);
    byte[] large = new byte[100000];
    List<Row> rows =
        Arrays.asList(
            RowFactory.create(1, Arrays.asList(small, null)),
            RowFactory.create(2, Collections.emptyList()),
            RowFactory.create(3, null),
            RowFactory.create(4, Arrays.asList(large)));
    spark
        .createDataFrame(rows, blobSchema)
        .write()
        .format("lance")
        .option("file_format_version", "2.2")
        .save(path);
    spark
        .createDataFrame(
            Collections.singletonList(RowFactory.create(5, Arrays.asList(small))), plainSchema)
        .write()
        .format("lance")
        .mode("append")
        .save(path);

    List<Row> sizes =
        spark
            .read()
            .format("lance")
            .load(path)
            .orderBy("clip_id")
            .selectExpr("transform(frames, f -> f.size)")
            .collectAsList();
    assertEquals(Arrays.asList(7L, null), sizes.get(0).getList(0));
    assertEquals(Collections.emptyList(), sizes.get(1).getList(0));
    assertTrue(sizes.get(2).isNullAt(0));
    assertEquals(Arrays.asList(100000L), sizes.get(3).getList(0));
    assertEquals(Arrays.asList(7L), sizes.get(4).getList(0));
  }

  /**
   * The DDL-created array column allows null elements, so a DataFrame promising containsNull=false
   * must be accepted: it can never produce a null element. Blob v2 tables are the ones routed
   * through LanceWriteSchemaValidator, since they advertise ACCEPT_ANY_SCHEMA.
   */
  @Test
  public void testBlobV2DataFrameAppendWithStricterArrayElementNullability() {
    String tableName = "blob_v2_array_" + System.currentTimeMillis();

    spark.sql(
        "CREATE TABLE IF NOT EXISTS "
            + catalogName
            + ".default."
            + tableName
            + " ("
            + "id INT NOT NULL, "
            + "data BINARY, "
            + "embedding ARRAY<FLOAT>"
            + ") USING lance "
            + "TBLPROPERTIES ("
            + "'data.lance.encoding' = 'blob', "
            + "'file_format_version' = '2.2'"
            + ")");

    StructType strictSchema =
        new StructType(
            new StructField[] {
              DataTypes.createStructField("id", DataTypes.IntegerType, false),
              DataTypes.createStructField("data", DataTypes.BinaryType, true),
              DataTypes.createStructField(
                  "embedding", DataTypes.createArrayType(DataTypes.FloatType, false), true)
            });
    List<Row> rows =
        Arrays.asList(
            RowFactory.create(1, "one".getBytes(StandardCharsets.UTF_8), new float[] {0.5f, 1.5f}),
            RowFactory.create(2, "two".getBytes(StandardCharsets.UTF_8), new float[] {2.5f, 3.5f}));
    Dataset<Row> df = spark.createDataFrame(rows, strictSchema);

    assertDoesNotThrow(() -> df.writeTo(catalogName + ".default." + tableName).append());

    List<Row> written =
        spark
            .sql(
                "SELECT id, embedding FROM "
                    + catalogName
                    + ".default."
                    + tableName
                    + " ORDER BY id")
            .collectAsList();
    assertEquals(2, written.size());
    assertEquals(Arrays.asList(0.5f, 1.5f), written.get(0).getList(1));
    assertEquals(Arrays.asList(2.5f, 3.5f), written.get(1).getList(1));

    spark.sql("DROP TABLE IF EXISTS " + catalogName + ".default." + tableName);
  }

  @Test
  public void testBlobV2SupportsSqlValuesInsert() {
    String tableName = "blob_v2_empty_table_" + System.currentTimeMillis();

    spark.sql(
        "CREATE TABLE IF NOT EXISTS "
            + catalogName
            + ".default."
            + tableName
            + " ("
            + "id INT NOT NULL, "
            + "text STRING, "
            + "blob_data BINARY"
            + ") USING lance "
            + "TBLPROPERTIES ("
            + "'blob_data.lance.encoding' = 'blob', "
            + "'file_format_version' = '2.2'"
            + ")");

    assertBlobV2Metadata(spark.table(catalogName + ".default." + tableName).schema(), "blob_data");

    String testData1 = "This is test blob data 1";
    String testData2 = "This is test blob data 2";
    spark.sql(
        "INSERT INTO "
            + catalogName
            + ".default."
            + tableName
            + " VALUES "
            + "(1, 'first text', X'"
            + bytesToHex(testData1.getBytes(StandardCharsets.UTF_8))
            + "'), "
            + "(2, 'second text', X'"
            + bytesToHex(testData2.getBytes(StandardCharsets.UTF_8))
            + "')");

    Dataset<Row> count = spark.sql("SELECT COUNT(*) FROM " + catalogName + ".default." + tableName);

    assertEquals(2L, count.collectAsList().get(0).getLong(0));

    List<Row> projection =
        spark
            .sql("SELECT id, text FROM " + catalogName + ".default." + tableName + " ORDER BY id")
            .collectAsList();

    assertEquals(2, projection.size());
    assertEquals(1, projection.get(0).getInt(0));
    assertEquals("first text", projection.get(0).getString(1));
    assertEquals(2, projection.get(1).getInt(0));
    assertEquals("second text", projection.get(1).getString(1));

    List<Row> descriptors =
        spark
            .sql(
                "SELECT id, blob_data.kind AS kind, blob_data.size AS sz FROM "
                    + catalogName
                    + ".default."
                    + tableName
                    + " ORDER BY id")
            .collectAsList();

    assertEquals(2, descriptors.size());
    assertEquals(0, descriptors.get(0).getShort(1));
    assertEquals(testData1.getBytes(StandardCharsets.UTF_8).length, descriptors.get(0).getLong(2));
    assertEquals(testData2.getBytes(StandardCharsets.UTF_8).length, descriptors.get(1).getLong(2));

    spark.sql("DROP TABLE IF EXISTS " + catalogName + ".default." + tableName);
  }

  @Test
  public void testBlobColumnsStayBlobV1WithFileFormatVersion21() {
    String tableName = "blob_v1_ffv_21_" + System.currentTimeMillis();

    spark.sql(
        "CREATE TABLE IF NOT EXISTS "
            + catalogName
            + ".default."
            + tableName
            + " ("
            + "id INT NOT NULL, "
            + "data BINARY"
            + ") USING lance "
            + "TBLPROPERTIES ("
            + "'data.lance.encoding' = 'blob', "
            + "'file_format_version' = '2.1'"
            + ")");

    StructType schema = spark.table(catalogName + ".default." + tableName).schema();

    assertBlobMetadata(schema, "data");
    assertEquals(DataTypes.BinaryType, schema.apply("data").dataType());

    spark.sql("DROP TABLE IF EXISTS " + catalogName + ".default." + tableName);
  }

  @Test
  public void testCreateTableFromInheritedBlobV1SchemaKeepsBlobV1()
      throws org.apache.spark.sql.catalyst.analysis.TableAlreadyExistsException,
          org.apache.spark.sql.catalyst.analysis.NoSuchNamespaceException {
    String sourceName = "blob_v1_src_" + System.currentTimeMillis();
    String targetName = "blob_v1_copy_" + System.currentTimeMillis();

    spark.sql(
        "CREATE TABLE IF NOT EXISTS "
            + catalogName
            + ".default."
            + sourceName
            + " (id INT NOT NULL, data BINARY) USING lance "
            + "TBLPROPERTIES ("
            + "'data.lance.encoding' = 'blob', "
            + "'file_format_version' = '2.1'"
            + ")");
    spark.sql(
        "INSERT INTO "
            + catalogName
            + ".default."
            + sourceName
            + " VALUES (1, X'"
            + bytesToHex("first blob".getBytes(StandardCharsets.UTF_8))
            + "')");

    // The schema read back from a v1 table carries `lance-encoding:blob`, which 2.2 rejects.
    spark
        .read()
        .table(catalogName + ".default." + sourceName)
        .writeTo(catalogName + ".default." + targetName)
        .using("lance")
        .create();

    StructType targetSchema = spark.table(catalogName + ".default." + targetName).schema();
    assertBlobMetadata(targetSchema, "data");

    List<Row> rows =
        spark
            .sql(
                "SELECT id, data, data"
                    + BLOB_SIZE_SUFFIX
                    + " FROM "
                    + catalogName
                    + ".default."
                    + targetName
                    + " ORDER BY id")
            .collectAsList();
    assertEquals(1, rows.size());
    assertEquals("first blob".getBytes(StandardCharsets.UTF_8).length, rows.get(0).getLong(2));

    // The catalog API create path validates the schema against the resolved version up front,
    // so a version that cannot store v1 blob columns fails the create outright.
    String directName = targetName + "_direct";
    TableCatalog catalog =
        (TableCatalog) spark.sessionState().catalogManager().catalog(catalogName);
    catalog.createTable(
        Identifier.of(new String[] {"default"}, directName),
        targetSchema,
        new Transform[0],
        Collections.emptyMap());
    spark.sql(
        "INSERT INTO "
            + catalogName
            + ".default."
            + directName
            + " SELECT id, data FROM "
            + catalogName
            + ".default."
            + sourceName);
    assertBlobMetadata(spark.table(catalogName + ".default." + directName).schema(), "data");

    spark.sql("DROP TABLE IF EXISTS " + catalogName + ".default." + sourceName);
    spark.sql("DROP TABLE IF EXISTS " + catalogName + ".default." + targetName);
    spark.sql("DROP TABLE IF EXISTS " + catalogName + ".default." + directName);
  }

  @Test
  public void testReplaceWithoutFileFormatVersionMovesABlobV1TableToBlobV2() {
    String tableName = "blob_replace_" + System.currentTimeMillis();

    spark.sql(
        "CREATE TABLE IF NOT EXISTS "
            + catalogName
            + ".default."
            + tableName
            + " (id INT NOT NULL, data BINARY) USING lance "
            + "TBLPROPERTIES ("
            + "'data.lance.encoding' = 'blob', "
            + "'file_format_version' = '2.1'"
            + ")");
    assertBlobMetadata(spark.table(catalogName + ".default." + tableName).schema(), "data");

    // A replace falls back to the replaced table's version only when nothing else resolves one.
    spark.sql(
        "CREATE OR REPLACE TABLE "
            + catalogName
            + ".default."
            + tableName
            + " (id INT NOT NULL, data BINARY) USING lance "
            + "TBLPROPERTIES ('data.lance.encoding' = 'blob')");

    StructField replaced =
        spark.table(catalogName + ".default." + tableName).schema().apply("data");
    assertTrue(
        BlobUtils.isBlobV2SparkField(replaced),
        "replacing without a pinned version should move the column to blob v2");
    assertFalse(replaced.metadata().contains(BlobUtils.LANCE_ENCODING_BLOB_KEY));

    spark.sql(
        "CREATE OR REPLACE TABLE "
            + catalogName
            + ".default."
            + tableName
            + " (id INT NOT NULL, data BINARY) USING lance "
            + "TBLPROPERTIES ('data.lance.encoding' = 'blob', 'file_format_version' = '2.1')");
    assertBlobMetadata(spark.table(catalogName + ".default." + tableName).schema(), "data");

    spark.sql("DROP TABLE IF EXISTS " + catalogName + ".default." + tableName);
  }

  @Test
  public void testBlobColumnsUseBlobV2WithoutFileFormatVersion() {
    String tableName = "blob_v2_ffv_unset_" + System.currentTimeMillis();

    spark.sql(
        "CREATE TABLE IF NOT EXISTS "
            + catalogName
            + ".default."
            + tableName
            + " ("
            + "id INT NOT NULL, "
            + "data BINARY"
            + ") USING lance "
            + "TBLPROPERTIES ("
            + "'data.lance.encoding' = 'blob'"
            + ")");

    StructType schema = spark.table(catalogName + ".default." + tableName).schema();

    assertTrue(
        BlobUtils.isBlobV2SparkField(schema.apply("data")),
        "data should be tagged as blob v2 when no file_format_version is pinned");
    assertFalse(schema.apply("data").metadata().contains(BlobUtils.LANCE_ENCODING_BLOB_KEY));

    String first = "unpinned blob one";
    String second = "unpinned blob two";
    spark.sql(
        "INSERT INTO "
            + catalogName
            + ".default."
            + tableName
            + " VALUES (1, X'"
            + bytesToHex(first.getBytes(StandardCharsets.UTF_8))
            + "'), (2, X'"
            + bytesToHex(second.getBytes(StandardCharsets.UTF_8))
            + "')");

    List<Row> descriptors =
        spark
            .sql(
                "SELECT id, data.kind AS kind, data.size AS sz FROM "
                    + catalogName
                    + ".default."
                    + tableName
                    + " ORDER BY id")
            .collectAsList();
    assertEquals(2, descriptors.size());
    assertEquals(0, descriptors.get(0).getShort(1));
    assertEquals(first.getBytes(StandardCharsets.UTF_8).length, descriptors.get(0).getLong(2));
    assertEquals(second.getBytes(StandardCharsets.UTF_8).length, descriptors.get(1).getLong(2));

    spark.sql("DROP TABLE IF EXISTS " + catalogName + ".default." + tableName);
  }

  @Test
  public void testCreateTableSupportsMultipleBlobV2Columns() {
    String tableName = "blob_v2_table_multi_" + System.currentTimeMillis();

    spark.sql(
        "CREATE TABLE IF NOT EXISTS "
            + catalogName
            + ".default."
            + tableName
            + " ("
            + "id INT NOT NULL, "
            + "blob1 BINARY, "
            + "regular_binary BINARY, "
            + "blob2 BINARY"
            + ") USING lance "
            + "TBLPROPERTIES ("
            + "'blob1.lance.encoding' = 'blob', "
            + "'blob2.lance.encoding' = 'blob', "
            + "'file_format_version' = '2.2'"
            + ")");

    StructType schema = spark.table(catalogName + ".default." + tableName).schema();
    assertBlobV2Metadata(schema, "blob1");
    assertBlobV2Metadata(schema, "blob2");
    assertFalse(BlobUtils.isBlobV2SparkField(schema.apply("regular_binary")));

    spark.sql("DROP TABLE IF EXISTS " + catalogName + ".default." + tableName);
  }

  // ==================== Large VarChar Tests ====================

  /** Helper method to verify a field has large varchar metadata set. */
  private void assertLargeVarCharMetadata(StructType schema, String fieldName) {
    StructField field = schema.apply(fieldName);
    assertNotNull(field, fieldName + " field should exist in schema");
    assertTrue(
        field.metadata().contains("arrow:large-var-char"),
        fieldName
            + " field should have arrow:large-var-char metadata, indicating LargeUtf8 storage");
    assertEquals(
        "true",
        field.metadata().getString("arrow:large-var-char"),
        "arrow:large-var-char metadata should be 'true'");
  }

  /** Helper method to generate large string content. */
  private String generateLargeString(int repeatCount) {
    StringBuilder sb = new StringBuilder();
    for (int i = 0; i < repeatCount; i++) {
      sb.append("Large content string for testing. ");
    }
    return sb.toString();
  }

  @Test
  public void testLargeVarCharWithInvalidType() {
    String tableName = "large_varchar_invalid_" + System.currentTimeMillis();

    // Try to create table with non-string large varchar column (should fail)
    try {
      spark.sql(
          "CREATE TABLE IF NOT EXISTS "
              + catalogName
              + ".default."
              + tableName
              + " ("
              + "id INT NOT NULL, "
              + "invalid_large_varchar INT"
              + ") USING lance "
              + "TBLPROPERTIES ("
              + "'invalid_large_varchar.arrow.large_var_char' = 'true'"
              + ")");
      fail("Should throw exception for non-string large varchar column");
    } catch (Exception e) {
      assertTrue(
          e.getMessage().contains("must have STRING type")
              || e.getCause().getMessage().contains("must have STRING type"));
    }
  }

  @Test
  public void testLargeVarCharWithSqlTblProperties() {
    // Test creating table with SQL TBLPROPERTIES and mixed INSERT INTO / DataFrame writes
    String tableName = "large_varchar_sql_" + System.currentTimeMillis();

    // Create table with large varchar column using SQL TBLPROPERTIES
    spark.sql(
        "CREATE TABLE IF NOT EXISTS "
            + catalogName
            + ".default."
            + tableName
            + " ("
            + "id INT NOT NULL, "
            + "content STRING"
            + ") USING lance "
            + "TBLPROPERTIES ("
            + "'content.arrow.large_var_char' = 'true'"
            + ")");

    // Verify schema has large varchar metadata
    assertLargeVarCharMetadata(
        spark.table(catalogName + ".default." + tableName).schema(), "content");

    // Write 1: SQL INSERT
    spark.sql(
        "INSERT INTO "
            + catalogName
            + ".default."
            + tableName
            + " VALUES "
            + "(1, 'SQL insert content 1'), "
            + "(2, 'SQL insert content 2')");

    // Verify schema still has metadata after write
    assertLargeVarCharMetadata(
        spark.table(catalogName + ".default." + tableName).schema(), "content");

    // Write 2: DataFrame append with large strings (no metadata needed)
    String largeContent = generateLargeString(5000);
    List<Row> rows = new ArrayList<>();
    for (int i = 10; i < 13; i++) {
      rows.add(RowFactory.create(i, largeContent + " Row " + i));
    }

    StructType plainSchema =
        new StructType(
            new StructField[] {
              DataTypes.createStructField("id", DataTypes.IntegerType, false),
              DataTypes.createStructField("content", DataTypes.StringType, true)
            });

    Dataset<Row> df = spark.createDataFrame(rows, plainSchema);
    try {
      df.writeTo(catalogName + ".default." + tableName).append();
    } catch (Exception e) {
      fail("Failed to append DataFrame: " + e.getMessage());
    }

    // Verify schema still has metadata
    assertLargeVarCharMetadata(
        spark.table(catalogName + ".default." + tableName).schema(), "content");

    // Write 3: Another SQL INSERT
    spark.sql(
        "INSERT INTO "
            + catalogName
            + ".default."
            + tableName
            + " VALUES "
            + "(20, 'Another SQL insert')");

    // Verify total count (2 + 3 + 1 = 6 rows)
    Dataset<Row> result =
        spark.sql("SELECT COUNT(*) FROM " + catalogName + ".default." + tableName);
    assertEquals(6L, result.collectAsList().get(0).getLong(0));

    // Verify SQL insert data
    Dataset<Row> sqlData =
        spark.sql(
            "SELECT id, content FROM " + catalogName + ".default." + tableName + " WHERE id = 1");
    assertEquals("SQL insert content 1", sqlData.collectAsList().get(0).getString(1));

    // Verify DataFrame data with large strings
    Dataset<Row> dfData =
        spark.sql(
            "SELECT id, content FROM " + catalogName + ".default." + tableName + " WHERE id = 11");
    List<Row> dfRows = dfData.collectAsList();
    assertEquals(1, dfRows.size());
    assertTrue(dfRows.get(0).getString(1).endsWith(" Row 11"));
    assertTrue(dfRows.get(0).getString(1).length() > 150000, "Content should be large");

    // Clean up
    spark.sql("DROP TABLE IF EXISTS " + catalogName + ".default." + tableName);
  }

  @Test
  public void testLargeVarCharWithTablePropertyAPI() {
    // Test creating table with DataFrame tableProperty() API and subsequent writes
    String tableName = "large_varchar_df_api_" + System.currentTimeMillis();

    String largeContent = generateLargeString(5000);

    // Initial data
    List<Row> rows = new ArrayList<>();
    for (int i = 0; i < 3; i++) {
      rows.add(RowFactory.create(i, largeContent + " Row " + i));
    }

    StructType schema =
        new StructType(
            new StructField[] {
              DataTypes.createStructField("id", DataTypes.IntegerType, false),
              DataTypes.createStructField("content", DataTypes.StringType, true)
            });

    Dataset<Row> df = spark.createDataFrame(rows, schema);

    // Create table with tableProperty API
    df.writeTo(catalogName + ".default." + tableName)
        .using("lance")
        .tableProperty("content.arrow.large_var_char", "true")
        .createOrReplace();

    // Verify schema has large varchar metadata
    assertLargeVarCharMetadata(
        spark.table(catalogName + ".default." + tableName).schema(), "content");

    // Subsequent DataFrame append (no metadata needed)
    List<Row> moreRows = new ArrayList<>();
    for (int i = 10; i < 13; i++) {
      moreRows.add(RowFactory.create(i, largeContent + " Row " + i));
    }
    Dataset<Row> df2 = spark.createDataFrame(moreRows, schema);
    try {
      df2.writeTo(catalogName + ".default." + tableName).append();
    } catch (Exception e) {
      fail("Failed to append DataFrame: " + e.getMessage());
    }

    // Verify schema still has metadata
    assertLargeVarCharMetadata(
        spark.table(catalogName + ".default." + tableName).schema(), "content");

    // Verify total count (3 + 3 = 6 rows)
    Dataset<Row> result =
        spark.sql("SELECT COUNT(*) FROM " + catalogName + ".default." + tableName);
    assertEquals(6L, result.collectAsList().get(0).getLong(0));

    // Verify data integrity
    Dataset<Row> dataResult =
        spark.sql(
            "SELECT id, content FROM " + catalogName + ".default." + tableName + " WHERE id = 11");
    List<Row> dataRows = dataResult.collectAsList();
    assertEquals(1, dataRows.size());
    assertTrue(dataRows.get(0).getString(1).endsWith(" Row 11"));
    assertTrue(dataRows.get(0).getString(1).length() > 150000, "Content should be large");

    // Clean up
    spark.sql("DROP TABLE IF EXISTS " + catalogName + ".default." + tableName);
  }

  @Test
  public void testMalformedFileFormatVersionRejectedAtCreate() {
    String tableName = "blob_badversion_" + System.currentTimeMillis();
    Exception ex =
        org.junit.jupiter.api.Assertions.assertThrows(
            Exception.class,
            () ->
                spark.sql(
                    "CREATE TABLE "
                        + catalogName
                        + ".default."
                        + tableName
                        + " (id INT, data BINARY) USING lance TBLPROPERTIES ("
                        + "'data.lance.encoding' = 'blob', 'file_format_version' = '2.x')"));
    assertTrue(
        ex.getMessage() != null
            && ex.getMessage().contains("file_format_version")
            && ex.getMessage().contains("2.x"),
        "creating with a malformed file_format_version must fail mentioning the version, but got "
            + ex.getMessage());
  }

  /** A write-time version of 2.2 wins over a stage-time 2.1, and Lance stores the blob as v2. */
  @Test
  public void testCreateWithWriteTimeVersion22StoresBlobV1AsBlobV2() throws Exception {
    String table = catalogName + ".default.blob_v1_override_22_" + System.currentTimeMillis();
    blobDataFrame()
        .writeTo(table)
        .using("lance")
        .tableProperty("data.lance.encoding", "blob")
        .tableProperty("file_format_version", "2.1")
        .option("file_format_version", "2.2")
        .create();

    assertTrue(BlobUtils.isBlobV2SparkField(spark.table(table).schema().apply("data")));
    assertFalse(
        spark
            .table(table)
            .schema()
            .apply("data")
            .metadata()
            .contains(BlobUtils.LANCE_ENCODING_BLOB_KEY));
    Row descriptor = spark.sql("SELECT data.size FROM " + table).first();
    assertEquals(4L, descriptor.getLong(0));

    spark.sql("DROP TABLE IF EXISTS " + table);
  }

  @Test
  public void testCreateRejectsWriteTimeVersionThatCannotStoreBlobV2() {
    String table = catalogName + ".default.blob_v2_override_21_" + System.currentTimeMillis();
    Exception ex =
        assertThrows(
            Exception.class,
            () ->
                blobDataFrame()
                    .writeTo(table)
                    .using("lance")
                    .tableProperty("data.lance.encoding", "blob")
                    .tableProperty("file_format_version", "2.2")
                    .option("file_format_version", "2.1")
                    .create());
    assertTrue(
        rootCauseMessage(ex).contains("Blob v2 columns [data]"),
        "unexpected error: " + rootCauseMessage(ex));
    assertFalse(spark.catalog().tableExists(table), "the failed create must not leave a table");
  }

  private Dataset<Row> blobDataFrame() {
    StructType schema =
        new StructType(
            new StructField[] {
              DataTypes.createStructField("id", DataTypes.IntegerType, false),
              DataTypes.createStructField("data", DataTypes.BinaryType, true)
            });
    return spark.createDataFrame(
        Collections.singletonList(RowFactory.create(1, "blob".getBytes(StandardCharsets.UTF_8))),
        schema);
  }

  private static String rootCauseMessage(Throwable t) {
    while (t.getCause() != null && t.getCause() != t) {
      t = t.getCause();
    }
    return String.valueOf(t.getMessage());
  }

  private static String bytesToHex(byte[] bytes) {
    StringBuilder hexString = new StringBuilder();
    for (byte b : bytes) {
      hexString.append(String.format("%02X", b));
    }
    return hexString.toString();
  }

  private void assertBlobV2Metadata(StructType schema, String fieldName) {
    StructField field = schema.apply(fieldName);
    assertNotNull(field);
    assertEquals(BlobUtils.BLOB_DESCRIPTOR_STRUCT, field.dataType());
    assertTrue(BlobUtils.isBlobV2SparkField(field));
  }
}
