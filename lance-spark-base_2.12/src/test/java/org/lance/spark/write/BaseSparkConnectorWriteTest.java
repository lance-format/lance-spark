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
package org.lance.spark.write;

import org.lance.Transaction;
import org.lance.Version;
import org.lance.spark.LanceDataSource;
import org.lance.spark.LanceDataset;
import org.lance.spark.LanceIdentifier;
import org.lance.spark.LanceRuntime;
import org.lance.spark.LanceSpark;
import org.lance.spark.LanceSparkReadOptions;
import org.lance.spark.LanceSparkWriteOptions;
import org.lance.spark.TestUtils;
import org.lance.spark.utils.Utils;

import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SaveMode;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.api.java.UDF1;
import org.apache.spark.sql.catalyst.analysis.NoSuchTableException;
import org.apache.spark.sql.catalyst.analysis.TableAlreadyExistsException;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.catalog.StagingTableCatalog;
import org.apache.spark.sql.connector.catalog.TableCatalog;
import org.apache.spark.sql.connector.expressions.Transform;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.nio.file.Path;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.udf;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

public abstract class BaseSparkConnectorWriteTest {
  /** Version Lance's STABLE release selector resolves to (lance-format/lance#8657). */
  private static final String STABLE_FILE_FORMAT_VERSION = "2.2";

  private static SparkSession spark;
  private static Dataset<Row> testData;
  private static CountDownLatch concurrentWriteTasks;
  @TempDir static Path dbPath;

  @BeforeAll
  static void setup() {
    spark =
        SparkSession.builder()
            .appName("spark-lance-connector-test")
            .master("local[2]")
            .config("spark.sql.catalog.lance", "org.lance.spark.LanceNamespaceSparkCatalog")
            .config("spark.sql.catalog.lance.max_row_per_file", "1")
            .config("spark.sql.session.timeZone", "UTC")
            .getOrCreate();
    StructType schema =
        new StructType(
            new StructField[] {
              DataTypes.createStructField("id", DataTypes.IntegerType, false),
              DataTypes.createStructField("name", DataTypes.StringType, false),
              DataTypes.createStructField(
                  "address",
                  new StructType(
                      new StructField[] {
                        DataTypes.createStructField("city", DataTypes.StringType, true),
                        DataTypes.createStructField("country", DataTypes.StringType, true)
                      }),
                  true)
            });

    Row row1 = RowFactory.create(1, "Alice", RowFactory.create("Beijing", "China"));
    Row row2 = RowFactory.create(2, "Bob", RowFactory.create("New York", "USA"));
    List<Row> data = Arrays.asList(row1, row2);

    testData = spark.createDataFrame(data, schema);
    testData.createOrReplaceTempView("tmp_view");
  }

  @AfterAll
  static void tearDown() {
    if (spark != null) {
      spark.stop();
    }
  }

  @Test
  public void transactionPropertiesDataFrameWrites(TestInfo testInfo) throws Exception {
    String path =
        TestUtils.getDatasetUri(dbPath.toString(), testInfo.getTestMethod().get().getName());
    String table = "lance.`" + path + "`";
    LanceSparkReadOptions readOptions = LanceSparkReadOptions.from(path);
    testData.writeTo(table).option("transaction_properties", "{\"request\":\"create\"}").create();
    assertEquals(
        Collections.singletonMap("request", "create"),
        TestUtils.readTransactionProperties(readOptions));
    testData.writeTo(table).option("transaction_properties", "{\"request\":\"append\"}").append();
    assertEquals(4, spark.table(table).count());
    assertEquals(
        Collections.singletonMap("request", "append"),
        TestUtils.readTransactionProperties(readOptions));
    testData
        .writeTo(table)
        .option("transaction_properties", "{\"request\":\"overwrite\"}")
        .overwrite(lit(true));
    assertEquals(2, spark.table(table).count());
    assertEquals(
        Collections.singletonMap("request", "overwrite"),
        TestUtils.readTransactionProperties(readOptions));
  }

  @Test
  public void transactionPropertiesPrefixedWrites(TestInfo testInfo) throws Exception {
    String path =
        TestUtils.getDatasetUri(dbPath.toString(), testInfo.getTestMethod().get().getName());
    String table = "lance.`" + path + "`";
    LanceSparkReadOptions readOptions = LanceSparkReadOptions.from(path);
    String payload = "{\"NestedKey\":\"Mixed-Case-\u96ea\"}";
    testData
        .writeTo(table)
        .option("TrAnSaCtIoN_PrOpErTiEs.ReQuEsT_ID", "create")
        .option("transaction_properties.payload", payload)
        .create();
    Map<String, String> expected = new HashMap<>();
    expected.put("request_id", "create");
    expected.put("payload", payload);
    assertEquals(expected, TestUtils.readTransactionProperties(readOptions));

    testData.writeTo(table).option("transaction_properties.REQUEST_ID", "replace").replace();
    assertEquals(
        Collections.singletonMap("request_id", "replace"),
        TestUtils.readTransactionProperties(readOptions));
    testData
        .write()
        .format(LanceDataSource.name)
        .mode(SaveMode.Append)
        .option(LanceSparkReadOptions.CONFIG_DATASET_URI, path)
        .option("TRANSACTION_PROPERTIES.Request_ID", "writer-v1")
        .save();
    assertEquals(
        Collections.singletonMap("request_id", "writer-v1"),
        TestUtils.readTransactionProperties(readOptions));

    long version;
    try (org.lance.Dataset dataset = Utils.openDatasetBuilder(readOptions).build()) {
      version = dataset.version();
    }
    assertThrows(
        Exception.class,
        () ->
            testData
                .writeTo(table)
                .option("transaction_properties", "{}")
                .option("transaction_properties.request_id", "mixed")
                .append());
    assertThrows(
        Exception.class,
        () ->
            testData
                .writeTo(table)
                .option("transaction_properties", "{}")
                .option("transaction_properties.request_id", "mixed")
                .replace());
    try (org.lance.Dataset dataset = Utils.openDatasetBuilder(readOptions).build()) {
      assertEquals(version, dataset.version());
      assertEquals(4, dataset.countRows());
    }
    assertEquals(
        Collections.singletonMap("request_id", "writer-v1"),
        TestUtils.readTransactionProperties(readOptions));

    testData
        .writeTo(table)
        .option("transaction_properties", "{\"RequestID\":\"upper\",\"requestid\":\"lower\"}")
        .append();
    expected.clear();
    expected.put("RequestID", "upper");
    expected.put("requestid", "lower");
    assertEquals(expected, TestUtils.readTransactionProperties(readOptions));
    testData.writeTo(table).append();
    assertTrue(TestUtils.readTransactionProperties(readOptions).isEmpty());
    assertEquals(8, spark.table(table).count());
  }

  @Test
  public void transactionPropertiesEmptyAppendDoesNotCommit(TestInfo testInfo) throws Exception {
    String path =
        TestUtils.getDatasetUri(dbPath.toString(), testInfo.getTestMethod().get().getName());
    String table = "lance.`" + path + "`";
    testData.writeTo(table).create();
    long version = datasetVersion(path);

    testData
        .limit(0)
        .writeTo(table)
        .option("transaction_properties", "{\"request\":\"noop\"}")
        .append();
    assertEquals(version, datasetVersion(path));
  }

  @Test
  public void transactionPropertiesInvalidWritesDoNotCommit(TestInfo testInfo) throws Exception {
    String path =
        TestUtils.getDatasetUri(dbPath.toString(), testInfo.getTestMethod().get().getName());
    String table = "lance.`" + path + "`";
    testData.writeTo(table).create();
    long version = datasetVersion(path);

    assertThrows(
        Exception.class,
        () ->
            testData
                .writeTo(table)
                .option("transaction_properties", "{\"request\":null}")
                .append());
    assertThrows(
        Exception.class,
        () ->
            testData
                .writeTo(table)
                .option("transaction_properties", "{\"request\":null}")
                .replace());
    assertEquals(version, datasetVersion(path));
  }

  @Test
  public void transactionPropertiesEmptyOverwriteAndReset(TestInfo testInfo) throws Exception {
    String path =
        TestUtils.getDatasetUri(dbPath.toString(), testInfo.getTestMethod().get().getName());
    String table = "lance.`" + path + "`";
    LanceSparkReadOptions readOptions = LanceSparkReadOptions.from(path);
    testData.writeTo(table).create();

    testData
        .limit(0)
        .writeTo(table)
        .option("transaction_properties", "{\"request\":\"truncate\"}")
        .overwrite(lit(true));
    assertEquals(0, spark.table(table).count());
    assertEquals(
        Collections.singletonMap("request", "truncate"),
        TestUtils.readTransactionProperties(readOptions));
    testData.writeTo(table).append();
    assertEquals(Collections.emptyMap(), TestUtils.readTransactionProperties(readOptions));
  }

  @Test
  public void transactionPropertiesSqlDelete(TestInfo testInfo) throws Exception {
    String path =
        TestUtils.getDatasetUri(dbPath.toString(), testInfo.getTestMethod().get().getName());
    String table = "lance.`" + path + "`";
    testData.writeTo(table).create();
    Map<String, String> properties = Collections.singletonMap("RequestID", "Delete-\u96ea");
    LanceSpark.executeSql(spark, "DELETE FROM " + table, properties);
    assertEquals(0, spark.table(table).count());
    assertEquals(properties, TestUtils.readTransactionProperties(LanceSparkReadOptions.from(path)));
  }

  @Test
  public void transactionPropertiesSqlStaging(TestInfo testInfo) {
    String path =
        TestUtils.getDatasetUri(dbPath.toString(), testInfo.getTestMethod().get().getName());
    String table = "lance.`" + path + "`";
    LanceSparkReadOptions readOptions = LanceSparkReadOptions.from(path);
    long expectedVersion = 1;
    for (String operation : Arrays.asList("CREATE", "REPLACE", "CREATE OR REPLACE")) {
      Map<String, String> properties = Collections.singletonMap("request", operation);
      LanceSpark.executeSql(
          spark, operation + " TABLE " + table + " AS SELECT * FROM tmp_view", properties);
      assertEquals(properties, TestUtils.readTransactionProperties(readOptions));
      assertEquals(2, spark.table(table).count());
      assertEquals(expectedVersion++, datasetVersion(path));
    }
  }

  @Test
  public void transactionPropertiesSqlCreateOrReplaceNewTable(TestInfo testInfo) {
    String path =
        TestUtils.getDatasetUri(dbPath.toString(), testInfo.getTestMethod().get().getName());
    LanceSpark.executeSql(
        spark,
        "CREATE OR REPLACE TABLE lance.`" + path + "` AS SELECT * FROM tmp_view",
        Collections.singletonMap("request", "new-create-or-replace"));
    assertEquals(
        Collections.singletonMap("request", "new-create-or-replace"),
        TestUtils.readTransactionProperties(LanceSparkReadOptions.from(path)));
  }

  @Test
  public void transactionPropertiesSqlEmptyCreate(TestInfo testInfo) {
    String path =
        TestUtils.getDatasetUri(dbPath.toString(), testInfo.getTestMethod().get().getName());
    LanceSpark.executeSql(
        spark,
        "CREATE TABLE lance.`" + path + "` AS SELECT * FROM tmp_view WHERE false",
        Collections.singletonMap("request", "empty-ctas"));
    assertEquals(
        Collections.singletonMap("request", "empty-ctas"),
        TestUtils.readTransactionProperties(LanceSparkReadOptions.from(path)));
  }

  @Test
  public void transactionPropertiesSqlRejectsNonWritingStatements(TestInfo testInfo)
      throws Exception {
    String path =
        TestUtils.getDatasetUri(dbPath.toString(), testInfo.getTestMethod().get().getName());
    String table = "lance.`" + path + "`";
    testData.writeTo(table).create();
    assertThrows(
        IllegalArgumentException.class,
        () -> LanceSpark.executeSql(spark, "SELECT * FROM " + table, Collections.emptyMap()));
  }

  @Test
  public void transactionPropertiesConcurrentAppends(TestInfo testInfo) throws Exception {
    String path =
        TestUtils.getDatasetUri(dbPath.toString(), testInfo.getTestMethod().get().getName());
    String table = "lance.`" + path + "`";
    testData.writeTo(table).create();
    long initialVersion = datasetVersion(path);
    String sourceView = "transaction_properties_concurrent_source";
    createConcurrentAppendSource(sourceView);
    Map<String, String> firstProperties =
        new HashMap<>(Collections.singletonMap("request", "writer-a"));
    firstProperties.put("only-a", "value-a");
    Map<String, String> secondProperties =
        new HashMap<>(Collections.singletonMap("request", "writer-b"));
    secondProperties.put("only-b", "value-b");
    Set<Map<String, String>> expectedProperties =
        new HashSet<>(Arrays.asList(firstProperties, secondProperties));
    try {
      appendConcurrently(table, sourceView, firstProperties, secondProperties);
      try (org.lance.Dataset dataset =
          Utils.openDatasetBuilder(LanceSparkReadOptions.from(path)).build()) {
        assertEquals(6, dataset.countRows());
        List<Map<String, String>> committedProperties =
            readTransactionPropertiesAfter(dataset, initialVersion);
        assertEquals(2, committedProperties.size());
        assertEquals(expectedProperties, new HashSet<>(committedProperties));
      }
    } finally {
      spark.catalog().dropTempView(sourceView);
    }
  }

  private static long datasetVersion(String path) {
    try (org.lance.Dataset dataset =
        Utils.openDatasetBuilder(LanceSparkReadOptions.from(path)).build()) {
      return dataset.version();
    }
  }

  private static void createConcurrentAppendSource(String sourceView) {
    concurrentWriteTasks = new CountDownLatch(2);
    // One task per write makes the barrier synchronize different writes, not source partitions.
    testData
        .coalesce(1)
        .withColumn(
            "id",
            udf(
                    (UDF1<Integer, Integer>)
                        id -> {
                          concurrentWriteTasks.countDown();
                          if (!concurrentWriteTasks.await(30, TimeUnit.SECONDS)) {
                            throw new IllegalStateException(
                                "Concurrent write tasks did not overlap");
                          }
                          return id;
                        },
                    DataTypes.IntegerType)
                .asNondeterministic()
                .apply(col("id")))
        .createOrReplaceTempView(sourceView);
  }

  private static void appendConcurrently(
      String table,
      String sourceView,
      Map<String, String> firstProperties,
      Map<String, String> secondProperties)
      throws Exception {
    String statement =
        "WITH source AS (SELECT * FROM "
            + sourceView
            + ") INSERT INTO "
            + table
            + " SELECT * FROM source";
    ExecutorService executor = Executors.newFixedThreadPool(2);
    try {
      List<Future<?>> writes =
          Arrays.asList(
              executor.submit(() -> LanceSpark.executeSql(spark, statement, firstProperties)),
              executor.submit(() -> LanceSpark.executeSql(spark, statement, secondProperties)));
      for (Future<?> write : writes) {
        write.get(60, TimeUnit.SECONDS);
      }
    } finally {
      concurrentWriteTasks.countDown();
      concurrentWriteTasks.countDown();
      executor.shutdownNow();
    }
  }

  private static List<Map<String, String>> readTransactionPropertiesAfter(
      org.lance.Dataset dataset, long initialVersion) {
    List<Map<String, String>> committedProperties = new ArrayList<>();
    for (Version version : dataset.listVersions()) {
      if (version.getId() > initialVersion) {
        try (org.lance.Dataset historical = dataset.checkoutVersion(version.getId());
            Transaction transaction =
                historical.readTransaction().orElseThrow(AssertionError::new)) {
          committedProperties.add(
              new HashMap<>(transaction.transactionProperties().orElseThrow(AssertionError::new)));
        }
      }
    }
    return committedProperties;
  }

  @Test
  public void defaultWrite(TestInfo testInfo) {
    String datasetName = testInfo.getTestMethod().get().getName();
    testData
        .write()
        .format(LanceDataSource.name)
        .option(
            LanceSparkReadOptions.CONFIG_DATASET_URI,
            TestUtils.getDatasetUri(dbPath.toString(), datasetName))
        .save();

    validateData(datasetName, 1);
  }

  @Test
  public void errorIfExists(TestInfo testInfo) {
    String datasetName = testInfo.getTestMethod().get().getName();
    testData
        .write()
        .format(LanceDataSource.name)
        .option(
            LanceSparkReadOptions.CONFIG_DATASET_URI,
            TestUtils.getDatasetUri(dbPath.toString(), datasetName))
        .save();

    assertThrows(
        TableAlreadyExistsException.class,
        () -> {
          testData
              .write()
              .format(LanceDataSource.name)
              .option(
                  LanceSparkReadOptions.CONFIG_DATASET_URI,
                  TestUtils.getDatasetUri(dbPath.toString(), datasetName))
              .save();
        });
  }

  @Test
  public void pathBasedCatalogPreservesStorageConfigurationErrors(TestInfo testInfo)
      throws TableAlreadyExistsException {
    String badCatalog = "lance_invalid_storage";
    String prefix = "spark.sql.catalog." + badCatalog;
    spark.conf().set(prefix, "org.lance.spark.LanceNamespaceSparkCatalog");
    spark.conf().set(prefix + ".storage.local_fsync", "not_a_boolean");

    String location =
        TestUtils.getDatasetUri(dbPath.toString(), testInfo.getTestMethod().get().getName());
    TableCatalog catalog = (TableCatalog) spark.sessionState().catalogManager().catalog(badCatalog);
    Identifier ident = new LanceIdentifier(location);
    StructType schema = new StructType().add("id", DataTypes.IntegerType, false);

    assertTrue(
        assertThrows(
                IllegalArgumentException.class,
                () -> catalog.createTable(ident, schema, new Transform[0], Collections.emptyMap()))
            .getMessage()
            .contains("local_fsync"));
    assertTrue(
        assertThrows(IllegalArgumentException.class, () -> catalog.loadTable(ident))
            .getMessage()
            .contains("local_fsync"));
    assertTrue(
        assertThrows(IllegalArgumentException.class, () -> catalog.loadTable(ident, 1L))
            .getMessage()
            .contains("local_fsync"));
    assertTrue(
        assertThrows(
                IllegalArgumentException.class,
                () ->
                    ((StagingTableCatalog) catalog)
                        .stageReplace(ident, schema, new Transform[0], Collections.emptyMap()))
            .getMessage()
            .contains("local_fsync"));

    LanceDataSource dataSource =
        new LanceDataSource() {
          @Override
          public LanceDataset createDataset(
              LanceSparkReadOptions readOptions, StructType sparkSchema) {
            throw new AssertionError("Unexpected createDataset call");
          }
        };
    Map<String, String> badOptions = new HashMap<>();
    badOptions.put(LanceSparkReadOptions.CONFIG_DATASET_URI, location);
    badOptions.put("local_fsync", "not_a_boolean");
    assertTrue(
        assertThrows(
                IllegalArgumentException.class,
                () -> dataSource.inferSchema(new CaseInsensitiveStringMap(badOptions)))
            .getMessage()
            .contains("local_fsync"));
    assertNull(
        dataSource.inferSchema(
            new CaseInsensitiveStringMap(
                Collections.singletonMap(
                    LanceSparkReadOptions.CONFIG_DATASET_URI,
                    TestUtils.getDatasetUri(dbPath.toString(), "non_existent_infer_schema")))));

    // Per-write .option(...) overrides of an invalid catalog default must still succeed on create.
    testData
        .write()
        .format(LanceDataSource.name)
        .option(LanceDataSource.OPTION_CATALOG, badCatalog)
        .option(LanceSparkReadOptions.CONFIG_DATASET_URI, location)
        .option("local_fsync", "false")
        .save();
    assertEquals(
        2,
        spark
            .read()
            .format(LanceDataSource.name)
            .option(LanceSparkReadOptions.CONFIG_DATASET_URI, location)
            .load()
            .count());

    String v2Location =
        TestUtils.getDatasetUri(
            dbPath.toString(), testInfo.getTestMethod().get().getName() + "_v2");
    testData.writeTo(badCatalog + ".`" + v2Location + "`").option("local_fsync", "false").create();
    assertEquals(
        2,
        spark
            .read()
            .format(LanceDataSource.name)
            .option(LanceSparkReadOptions.CONFIG_DATASET_URI, v2Location)
            .load()
            .count());

    // Real missing path-based tables still throw NoSuchTableException on loadTable,
    // timestamp loadTable, and stageReplace.
    TableCatalog defaultCatalog =
        (TableCatalog) spark.sessionState().catalogManager().catalog("lance");
    Identifier missingIdent =
        new LanceIdentifier(
            TestUtils.getDatasetUri(
                dbPath.toString(), testInfo.getTestMethod().get().getName() + "_missing"));
    assertThrows(NoSuchTableException.class, () -> defaultCatalog.loadTable(missingIdent));
    assertThrows(NoSuchTableException.class, () -> defaultCatalog.loadTable(missingIdent, 1L));
    assertThrows(
        NoSuchTableException.class,
        () ->
            ((StagingTableCatalog) defaultCatalog)
                .stageReplace(missingIdent, schema, new Transform[0], Collections.emptyMap()));

    // Normal catalog saveAsTable(Append) to an existing path preserves old rows and appends new.
    String normalAppendLocation =
        TestUtils.getDatasetUri(
            dbPath.toString(), testInfo.getTestMethod().get().getName() + "_append");
    String normalAppendTable = "lance.`" + normalAppendLocation + "`";
    testData
        .write()
        .format(LanceDataSource.name)
        .mode(SaveMode.ErrorIfExists)
        .saveAsTable(normalAppendTable);
    Dataset<Row> moreData =
        spark.createDataFrame(
            Arrays.asList(
                RowFactory.create(3, "Charlie", RowFactory.create("Tokyo", "Japan")),
                RowFactory.create(4, "Diana", RowFactory.create("London", "UK"))),
            testData.schema());
    moreData
        .write()
        .format(LanceDataSource.name)
        .mode(SaveMode.Append)
        .saveAsTable(normalAppendTable);
    List<Integer> appendedIds =
        spark
            .read()
            .format(LanceDataSource.name)
            .option(LanceSparkReadOptions.CONFIG_DATASET_URI, normalAppendLocation)
            .load()
            .orderBy("id")
            .collectAsList()
            .stream()
            .map(row -> row.getInt(0))
            .collect(Collectors.toList());
    assertEquals(Arrays.asList(1, 2, 3, 4), appendedIds);

    // Non-positive timestamps and timestamps predating the earliest retained version throw
    // IllegalArgumentException directly (matching namespace-backed tables).
    assertTrue(
        assertThrows(
                IllegalArgumentException.class,
                () -> defaultCatalog.loadTable(new LanceIdentifier(location), 1L))
            .getMessage()
            .contains("No version found with timestamp"));
    assertTrue(
        assertThrows(
                IllegalArgumentException.class,
                () -> defaultCatalog.loadTable(new LanceIdentifier(location), 0L))
            .getMessage()
            .contains("Timestamp must be greater than zero"));
  }

  @Test
  public void append(TestInfo testInfo) {
    String datasetName = testInfo.getTestMethod().get().getName();
    testData
        .write()
        .format(LanceDataSource.name)
        .option(
            LanceSparkReadOptions.CONFIG_DATASET_URI,
            TestUtils.getDatasetUri(dbPath.toString(), datasetName))
        .save();
    testData
        .write()
        .format(LanceDataSource.name)
        .option(
            LanceSparkReadOptions.CONFIG_DATASET_URI,
            TestUtils.getDatasetUri(dbPath.toString(), datasetName))
        .mode("append")
        .save();
    validateData(datasetName, 2);
  }

  @Test
  public void appendErrorIfNotExist(TestInfo testInfo) {
    String datasetName = testInfo.getTestMethod().get().getName();
    assertThrows(
        NoSuchTableException.class,
        () -> {
          testData
              .write()
              .format(LanceDataSource.name)
              .option(
                  LanceSparkReadOptions.CONFIG_DATASET_URI,
                  TestUtils.getDatasetUri(dbPath.toString(), datasetName))
              .mode("append")
              .save();
        });
  }

  @Test
  public void saveToPath(TestInfo testInfo) {
    String datasetName = testInfo.getTestMethod().get().getName();
    testData
        .write()
        .format(LanceDataSource.name)
        .save(TestUtils.getDatasetUri(dbPath.toString(), datasetName));

    validateData(datasetName, 1);
  }

  @Test
  public void overwrite(TestInfo testInfo) {
    String datasetName = testInfo.getTestMethod().get().getName();
    testData
        .write()
        .format(LanceDataSource.name)
        .option(
            LanceSparkReadOptions.CONFIG_DATASET_URI,
            TestUtils.getDatasetUri(dbPath.toString(), datasetName))
        .save();
    testData
        .write()
        .format(LanceDataSource.name)
        .option(
            LanceSparkReadOptions.CONFIG_DATASET_URI,
            TestUtils.getDatasetUri(dbPath.toString(), datasetName))
        .mode("overwrite")
        .save();

    validateData(datasetName, 1);
  }

  @Test
  public void appendAfterOverwrite(TestInfo testInfo) {
    String datasetName = testInfo.getTestMethod().get().getName();
    testData
        .write()
        .format(LanceDataSource.name)
        .option(
            LanceSparkReadOptions.CONFIG_DATASET_URI,
            TestUtils.getDatasetUri(dbPath.toString(), datasetName))
        .save();
    testData
        .write()
        .format(LanceDataSource.name)
        .option(
            LanceSparkReadOptions.CONFIG_DATASET_URI,
            TestUtils.getDatasetUri(dbPath.toString(), datasetName))
        .mode("overwrite")
        .save();
    testData
        .write()
        .format(LanceDataSource.name)
        .option(
            LanceSparkReadOptions.CONFIG_DATASET_URI,
            TestUtils.getDatasetUri(dbPath.toString(), datasetName))
        .mode("append")
        .save();
    validateData(datasetName, 2);
  }

  @Test
  public void writeMultiFiles(TestInfo testInfo) {
    String datasetName = testInfo.getTestMethod().get().getName();
    String filePath = TestUtils.getDatasetUri(dbPath.toString(), datasetName);
    testData
        .write()
        .format(LanceDataSource.name)
        .option(LanceSparkReadOptions.CONFIG_DATASET_URI, filePath)
        .save();

    validateData(datasetName, 1);
    File directory = new File(filePath + "/data");
    assertEquals(2, directory.listFiles().length);
  }

  @Test
  public void writeEmptyTaskFiles(TestInfo testInfo) {
    String datasetName = testInfo.getTestMethod().get().getName();
    String filePath = TestUtils.getDatasetUri(dbPath.toString(), datasetName);
    testData
        .repartition(4)
        .write()
        .format(LanceDataSource.name)
        .option(LanceSparkReadOptions.CONFIG_DATASET_URI, filePath)
        .save();

    File directory = new File(filePath + "/data");
    assertEquals(2, directory.listFiles().length);
  }

  private void validateData(String datasetName, int iteration) {
    Dataset<Row> data =
        spark
            .read()
            .format("lance")
            .option(
                LanceSparkReadOptions.CONFIG_DATASET_URI,
                TestUtils.getDatasetUri(dbPath.toString(), datasetName))
            .load();

    assertEquals(2 * iteration, data.count());
    assertEquals(iteration, data.filter(col("id").equalTo(1)).count());
    assertEquals(iteration, data.filter(col("id").equalTo(2)).count());

    Dataset<Row> data1 = data.filter(col("id").equalTo(1)).select("name", "address");
    Dataset<Row> data2 = data.filter(col("id").equalTo(2)).select("name", "address");

    for (Row row : data1.collectAsList()) {
      assertEquals("Alice", row.getString(0));
      assertEquals("Beijing", row.getStruct(1).getString(0));
      assertEquals("China", row.getStruct(1).getString(1));
    }

    for (Row row : data2.collectAsList()) {
      assertEquals("Bob", row.getString(0));
      assertEquals("New York", row.getStruct(1).getString(0));
      assertEquals("USA", row.getStruct(1).getString(1));
    }
  }

  @Test
  public void dropAndReplaceTable(TestInfo testInfo) {
    String datasetName = testInfo.getTestMethod().get().getName();
    String path = TestUtils.getDatasetUri(dbPath.toString(), datasetName);
    spark.sql("CREATE OR REPLACE TABLE lance.`" + path + "` AS SELECT * FROM tmp_view");
    spark.sql("CREATE OR REPLACE TABLE lance.`" + path + "` AS SELECT * FROM tmp_view");
    spark.sql("DROP TABLE lance.`" + path + "`");
  }

  @Test
  public void createTableAsSelect(TestInfo testInfo) {
    String datasetName = testInfo.getTestMethod().get().getName();
    String path = TestUtils.getDatasetUri(dbPath.toString(), datasetName);
    spark.sql("CREATE TABLE lance.`" + path + "` AS SELECT * FROM tmp_view");

    Dataset<Row> result =
        spark.read().format("lance").option(LanceSparkReadOptions.CONFIG_DATASET_URI, path).load();
    assertEquals(2, result.count());
  }

  @Test
  public void replaceTableAsSelect(TestInfo testInfo) {
    String datasetName = testInfo.getTestMethod().get().getName();
    String path = TestUtils.getDatasetUri(dbPath.toString(), datasetName);

    // Create initial table
    spark.sql("CREATE TABLE lance.`" + path + "` AS SELECT * FROM tmp_view");

    // Replace with different data
    spark.sql(
        "REPLACE TABLE lance.`" + path + "` AS SELECT id * 10 AS id, name, address FROM tmp_view");

    Dataset<Row> result =
        spark.read().format("lance").option(LanceSparkReadOptions.CONFIG_DATASET_URI, path).load();
    assertEquals(2, result.count());
    // Verify data was replaced (ids should be 10, 20)
    assertEquals(1, result.filter(col("id").equalTo(10)).count());
    assertEquals(1, result.filter(col("id").equalTo(20)).count());
    assertEquals(0, result.filter(col("id").equalTo(1)).count());
  }

  @Test
  public void replaceTableAsSelectWithDifferentSchema(TestInfo testInfo) {
    String datasetName = testInfo.getTestMethod().get().getName();
    String path = TestUtils.getDatasetUri(dbPath.toString(), datasetName);

    // Create initial table with schema: (id INT, name STRING, value DOUBLE)
    StructType schema1 =
        new StructType()
            .add("id", DataTypes.IntegerType)
            .add("name", DataTypes.StringType)
            .add("value", DataTypes.DoubleType);
    List<Row> data1 =
        Arrays.asList(RowFactory.create(1, "Alice", 10.5), RowFactory.create(2, "Bob", 20.3));
    Dataset<Row> df1 = spark.createDataFrame(data1, schema1);
    df1.createOrReplaceTempView("initial_data");
    spark.sql("CREATE TABLE lance.`" + path + "` AS SELECT * FROM initial_data");

    // Replace with incompatible schema: (id STRING, data BINARY)
    // Note: id changes from INT to STRING (not coercible), completely different columns
    StructType schema2 =
        new StructType().add("id", DataTypes.StringType).add("data", DataTypes.BinaryType);
    List<Row> data2 =
        Arrays.asList(
            RowFactory.create("row1", new byte[] {1, 2, 3}),
            RowFactory.create("row2", new byte[] {4, 5, 6}),
            RowFactory.create("row3", new byte[] {7, 8, 9}));
    Dataset<Row> df2 = spark.createDataFrame(data2, schema2);
    df2.createOrReplaceTempView("replacement_data");

    spark.sql("REPLACE TABLE lance.`" + path + "` AS SELECT * FROM replacement_data");

    Dataset<Row> result =
        spark.read().format("lance").option(LanceSparkReadOptions.CONFIG_DATASET_URI, path).load();
    assertEquals(3, result.count());

    // Verify new schema
    StructType resultSchema = result.schema();
    assertEquals(2, resultSchema.fields().length);
    assertEquals("id", resultSchema.fields()[0].name());
    assertEquals(DataTypes.StringType, resultSchema.fields()[0].dataType());
    assertEquals("data", resultSchema.fields()[1].name());
    assertEquals(DataTypes.BinaryType, resultSchema.fields()[1].dataType());

    // Verify data
    List<String> ids =
        result.select("id").collectAsList().stream()
            .map(r -> r.getString(0))
            .sorted()
            .collect(Collectors.toList());
    assertEquals(Arrays.asList("row1", "row2", "row3"), ids);
  }

  @Test
  public void createOrReplaceTableAsSelect(TestInfo testInfo) {
    String datasetName = testInfo.getTestMethod().get().getName();
    String path = TestUtils.getDatasetUri(dbPath.toString(), datasetName);

    // First call - creates the table
    spark.sql("CREATE OR REPLACE TABLE lance.`" + path + "` AS SELECT * FROM tmp_view");

    Dataset<Row> result1 =
        spark.read().format("lance").option(LanceSparkReadOptions.CONFIG_DATASET_URI, path).load();
    assertEquals(2, result1.count());

    // Second call - replaces with different data
    spark.sql(
        "CREATE OR REPLACE TABLE lance.`"
            + path
            + "` AS SELECT id * 10 AS id, name, address FROM tmp_view");

    Dataset<Row> result2 =
        spark.read().format("lance").option(LanceSparkReadOptions.CONFIG_DATASET_URI, path).load();
    assertEquals(2, result2.count());
    assertEquals(1, result2.filter(col("id").equalTo(10)).count());
    assertEquals(1, result2.filter(col("id").equalTo(20)).count());
  }

  @Test
  public void replaceTableSchemaOnly(TestInfo testInfo) {
    String datasetName = testInfo.getTestMethod().get().getName();
    String path = TestUtils.getDatasetUri(dbPath.toString(), datasetName);

    // Create initial table with data
    spark.sql("CREATE TABLE lance.`" + path + "` AS SELECT * FROM tmp_view");

    // Replace with schema only (no data)
    spark.sql("REPLACE TABLE lance.`" + path + "` (new_id INT, value STRING)");

    Dataset<Row> result =
        spark.read().format("lance").option(LanceSparkReadOptions.CONFIG_DATASET_URI, path).load();
    assertEquals(0, result.count());
    // Verify new schema
    StructType resultSchema = result.schema();
    assertEquals(2, resultSchema.fields().length);
    assertEquals("new_id", resultSchema.fields()[0].name());
    assertEquals("value", resultSchema.fields()[1].name());
  }

  @Test
  public void writeWithInvalidBatchSizeFails(TestInfo testInfo) {
    String datasetName = testInfo.getTestMethod().get().getName();
    try {
      testData
          .write()
          .format(LanceDataSource.name)
          .option(
              LanceSparkReadOptions.CONFIG_DATASET_URI,
              TestUtils.getDatasetUri(dbPath.toString(), datasetName))
          .option("batch_size", "-1")
          .save();
      fail("Expected exception for invalid batch_size");
    } catch (Exception e) {
      assertTrue(
          e.getMessage().contains("batch_size must be positive")
              || (e.getCause() != null
                  && e.getCause().getMessage().contains("batch_size must be positive")),
          "Expected batch_size validation error, got: " + e.getMessage());
    }
  }

  @Test
  public void testTimeTravel(TestInfo testInfo) throws InterruptedException {
    String tableName = testInfo.getTestMethod().get().getName();
    String outputPath = TestUtils.getDatasetUri(dbPath.toString(), tableName);

    StructType schema =
        new StructType().add("id", DataTypes.LongType).add("value", DataTypes.LongType);

    List<Row> data1 = List.of(RowFactory.create(1L, 100L));
    Dataset<Row> df1 = spark.createDataFrame(data1, schema);
    df1.write().format("lance").option(LanceSparkReadOptions.CONFIG_DATASET_URI, outputPath).save();
    assertTrue(checkDataset(1, outputPath));
    Thread.sleep(1000);

    List<Row> data2 = List.of(RowFactory.create(2L, 200L));
    Dataset<Row> df2 = spark.createDataFrame(data2, schema);
    df2.write().format("lance").mode(SaveMode.Append).save(outputPath);
    assertTrue(checkDataset(2, outputPath));

    Version version_3 = getLatestVersion(outputPath);

    List<Row> data3 = List.of(RowFactory.create(3L, 300L));
    Dataset<Row> df3 = spark.createDataFrame(data3, schema);
    df3.write().format("lance").mode(SaveMode.Append).save(outputPath);
    assertTrue(checkDataset(3, outputPath));

    // check timestamp as of
    DateTimeFormatter format = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSSSSS");
    String date = version_3.getDataTime().format(format);
    String sql = String.format("select * from lance.`%s`  TIMESTAMP AS OF '%s'", outputPath, date);

    List<Row> res = spark.sql(sql).collectAsList();
    assertEquals(2, res.size());

    // check version as of
    List<Row> res2 =
        spark.sql("select * from lance.`" + outputPath + "`  VERSION AS OF " + 2).collectAsList();
    assertEquals(2, res2.size());
  }

  private boolean checkDataset(int expectedSize, String path) {
    Dataset<Row> lanceTable =
        spark
            .read()
            .format(LanceDataSource.name)
            .option(LanceSparkReadOptions.CONFIG_DATASET_URI, path)
            .load();

    lanceTable.createOrReplaceTempView("table_a");
    Dataset<Row> actual = spark.sql("SELECT * FROM table_a");
    List<Row> res = actual.collectAsList();

    return expectedSize == res.size();
  }

  private Version getLatestVersion(String datasetUri) {
    try (org.lance.Dataset dataset =
        org.lance.Dataset.open().allocator(LanceRuntime.allocator()).uri(datasetUri).build()) {
      return dataset.getVersion();
    }
  }

  @Test
  public void createTableWithStorageVersion(TestInfo testInfo) {
    String datasetName = testInfo.getTestMethod().get().getName();
    String path = TestUtils.getDatasetUri(dbPath.toString(), datasetName);

    // Create table with LEGACY storage version via table property
    spark.sql(
        "CREATE TABLE lance.`"
            + path
            + "` (id INT, name STRING) TBLPROPERTIES ('file_format_version' = 'LEGACY')");

    try (org.lance.Dataset ds =
        org.lance.Dataset.open().allocator(LanceRuntime.allocator()).uri(path).build()) {
      assertEquals("0.1", ds.getLanceFileFormatVersion());
    }
  }

  @Test
  public void createTableAsSelectWithStorageVersion(TestInfo testInfo) {
    String datasetName = testInfo.getTestMethod().get().getName();
    String path = TestUtils.getDatasetUri(dbPath.toString(), datasetName);

    // Create table as select with specific storage version
    spark.sql(
        "CREATE TABLE lance.`"
            + path
            + "` TBLPROPERTIES ('file_format_version' = 'STABLE') AS SELECT * FROM tmp_view");

    try (org.lance.Dataset ds =
        org.lance.Dataset.open().allocator(LanceRuntime.allocator()).uri(path).build()) {
      // STABLE is a release selector; lance resolves it at write time
      assertEquals(STABLE_FILE_FORMAT_VERSION, ds.getLanceFileFormatVersion());
    }
  }

  @Test
  public void createTableWithStorageVersionAndInsert(TestInfo testInfo)
      throws NoSuchTableException {
    String datasetName = testInfo.getTestMethod().get().getName();
    String path = TestUtils.getDatasetUri(dbPath.toString(), datasetName);

    // Create table with LEGACY storage version
    spark.sql(
        "CREATE TABLE lance.`"
            + path
            + "` (id INT, name STRING) TBLPROPERTIES ('file_format_version' = 'LEGACY')");

    // Verify initial storage version
    try (org.lance.Dataset ds =
        org.lance.Dataset.open().allocator(LanceRuntime.allocator()).uri(path).build()) {
      assertEquals("0.1", ds.getLanceFileFormatVersion());
    }

    // Insert data
    StructType schema =
        new StructType().add("id", DataTypes.IntegerType).add("name", DataTypes.StringType);
    List<Row> data = Arrays.asList(RowFactory.create(1, "Alice"), RowFactory.create(2, "Bob"));
    Dataset<Row> df = spark.createDataFrame(data, schema);
    df.writeTo("lance.`" + path + "`").append();

    // Verify data was inserted correctly
    Dataset<Row> result =
        spark.read().format("lance").option(LanceSparkReadOptions.CONFIG_DATASET_URI, path).load();
    assertEquals(2, result.count());

    // Verify storage version is preserved after insert
    try (org.lance.Dataset ds =
        org.lance.Dataset.open().allocator(LanceRuntime.allocator()).uri(path).build()) {
      assertEquals("0.1", ds.getLanceFileFormatVersion());
    }
  }

  @Test
  public void replaceTablePreservesStorageVersion(TestInfo testInfo) {
    String datasetName = testInfo.getTestMethod().get().getName();
    String path = TestUtils.getDatasetUri(dbPath.toString(), datasetName);

    // Create table with LEGACY storage version
    spark.sql(
        "CREATE TABLE lance.`"
            + path
            + "` TBLPROPERTIES ('file_format_version' = 'LEGACY') AS SELECT * FROM tmp_view");

    try (org.lance.Dataset ds =
        org.lance.Dataset.open().allocator(LanceRuntime.allocator()).uri(path).build()) {
      assertEquals("0.1", ds.getLanceFileFormatVersion());
    }

    // Replace table without specifying storage version - should inherit from existing table
    spark.sql(
        "REPLACE TABLE lance.`" + path + "` AS SELECT id * 10 AS id, name, address FROM tmp_view");

    try (org.lance.Dataset ds =
        org.lance.Dataset.open().allocator(LanceRuntime.allocator()).uri(path).build()) {
      assertEquals("0.1", ds.getLanceFileFormatVersion());
    }
  }

  @Test
  public void createOrReplaceTablePreservesStorageVersion(TestInfo testInfo) {
    String datasetName = testInfo.getTestMethod().get().getName();
    String path = TestUtils.getDatasetUri(dbPath.toString(), datasetName);

    // Create table with LEGACY storage version
    spark.sql(
        "CREATE OR REPLACE TABLE lance.`"
            + path
            + "` TBLPROPERTIES ('file_format_version' = 'LEGACY') AS SELECT * FROM tmp_view");

    try (org.lance.Dataset ds =
        org.lance.Dataset.open().allocator(LanceRuntime.allocator()).uri(path).build()) {
      assertEquals("0.1", ds.getLanceFileFormatVersion());
    }

    // CREATE OR REPLACE without specifying storage version - should inherit from existing table
    spark.sql(
        "CREATE OR REPLACE TABLE lance.`"
            + path
            + "` AS SELECT id * 10 AS id, name, address FROM tmp_view");

    try (org.lance.Dataset ds =
        org.lance.Dataset.open().allocator(LanceRuntime.allocator()).uri(path).build()) {
      assertEquals("0.1", ds.getLanceFileFormatVersion());
    }
  }

  @Test
  public void replaceTableChangesStorageVersion(TestInfo testInfo) {
    String datasetName = testInfo.getTestMethod().get().getName();
    String path = TestUtils.getDatasetUri(dbPath.toString(), datasetName);

    // Create table with LEGACY storage version
    spark.sql(
        "CREATE TABLE lance.`"
            + path
            + "` TBLPROPERTIES ('file_format_version' = 'LEGACY') AS SELECT * FROM tmp_view");

    try (org.lance.Dataset ds =
        org.lance.Dataset.open().allocator(LanceRuntime.allocator()).uri(path).build()) {
      assertEquals("0.1", ds.getLanceFileFormatVersion());
    }

    // Replace table with STABLE storage version
    spark.sql(
        "REPLACE TABLE lance.`"
            + path
            + "` TBLPROPERTIES ('file_format_version' = 'STABLE')"
            + " AS SELECT id * 10 AS id, name, address FROM tmp_view");

    try (org.lance.Dataset ds =
        org.lance.Dataset.open().allocator(LanceRuntime.allocator()).uri(path).build()) {
      assertEquals(STABLE_FILE_FORMAT_VERSION, ds.getLanceFileFormatVersion());
    }
  }

  @Test
  public void writeWithStorageVersionOption(TestInfo testInfo) {
    String datasetName = testInfo.getTestMethod().get().getName();
    String path = TestUtils.getDatasetUri(dbPath.toString(), datasetName);

    // Write with specific storage version
    testData
        .write()
        .format(LanceDataSource.name)
        .option(LanceSparkReadOptions.CONFIG_DATASET_URI, path)
        .option(LanceSparkWriteOptions.CONFIG_FILE_FORMAT_VERSION, "LEGACY")
        .save();

    try (org.lance.Dataset ds =
        org.lance.Dataset.open().allocator(LanceRuntime.allocator()).uri(path).build()) {
      assertEquals("0.1", ds.getLanceFileFormatVersion());
    }
  }

  @Test
  public void createOrReplacePreservesUseLargeVarTypes(TestInfo testInfo) {
    String datasetName = testInfo.getTestMethod().get().getName();
    String path = TestUtils.getDatasetUri(dbPath.toString(), datasetName);

    // Create data with binary column
    StructType binarySchema =
        new StructType().add("id", DataTypes.StringType).add("data", DataTypes.BinaryType);
    List<Row> binaryData =
        Arrays.asList(
            RowFactory.create("r1", new byte[] {1, 2, 3}),
            RowFactory.create("r2", new byte[] {4, 5, 6}));
    Dataset<Row> binaryDf = spark.createDataFrame(binaryData, binarySchema);

    // Write using writeTo().createOrReplace() with use_large_var_types=true
    // This exercises the staged commit path where the option was previously dropped
    binaryDf
        .writeTo("lance.`" + path + "`")
        .using("lance")
        .option("use_large_var_types", "true")
        .createOrReplace();

    // Verify the Lance schema uses large types
    try (org.lance.Dataset ds =
        org.lance.Dataset.open().allocator(LanceRuntime.allocator()).uri(path).build()) {
      org.apache.arrow.vector.types.pojo.Schema arrowSchema = ds.getSchema();
      org.apache.arrow.vector.types.pojo.Field dataField = arrowSchema.findField("data");
      assertEquals(
          org.apache.arrow.vector.types.pojo.ArrowType.LargeBinary.INSTANCE,
          dataField.getType(),
          "data field should be LargeBinary when use_large_var_types=true on createOrReplace path");

      org.apache.arrow.vector.types.pojo.Field idField = arrowSchema.findField("id");
      assertEquals(
          org.apache.arrow.vector.types.pojo.ArrowType.LargeUtf8.INSTANCE,
          idField.getType(),
          "id field should be LargeUtf8 when use_large_var_types=true on createOrReplace path");
    }
  }

  /**
   * Regression: reading a Lance table with a LargeBinary column, transforming it in Spark, and
   * writing back must not fail. Spark maps both Arrow Binary and LargeBinary onto its single
   * BinaryType, so without a metadata marker the round trip silently narrows LargeBinary -> Binary
   * and the append is rejected by Lance's schema validation.
   */
  @Test
  public void appendAfterTransformPreservesLargeBinary(TestInfo testInfo) throws Exception {
    String datasetName = testInfo.getTestMethod().get().getName();
    String path = TestUtils.getDatasetUri(dbPath.toString(), datasetName);

    StructType schema =
        new StructType().add("id", DataTypes.IntegerType).add("image_bytes", DataTypes.BinaryType);
    Dataset<Row> data =
        spark.createDataFrame(
            Arrays.asList(
                RowFactory.create(1, new byte[] {1, 2, 3}),
                RowFactory.create(2, new byte[] {4, 5, 6})),
            schema);
    data.writeTo("lance.`" + path + "`")
        .using("lance")
        .option("use_large_var_types", "true")
        .create();

    // Read back, apply a transform that leaves image_bytes untouched, and append.
    // This is the exact shape of the reported failure.
    Dataset<Row> transformed =
        spark
            .read()
            .format(LanceDataSource.name)
            .option(LanceSparkReadOptions.CONFIG_DATASET_URI, path)
            .load()
            .withColumn("id", col("id").plus(10));

    transformed.writeTo("lance.`" + path + "`").append();

    // The on-disk Arrow type must still be LargeBinary, not silently narrowed to Binary.
    try (org.lance.Dataset ds =
        org.lance.Dataset.open().allocator(LanceRuntime.allocator()).uri(path).build()) {
      assertEquals(
          org.apache.arrow.vector.types.pojo.ArrowType.LargeBinary.INSTANCE,
          ds.getSchema().findField("image_bytes").getType(),
          "image_bytes must remain LargeBinary after a read -> transform -> write round trip");
    }

    List<Row> rows =
        spark
            .read()
            .format(LanceDataSource.name)
            .option(LanceSparkReadOptions.CONFIG_DATASET_URI, path)
            .load()
            .orderBy("id")
            .collectAsList();
    assertEquals(4, rows.size());
    assertArrayEquals(new byte[] {1, 2, 3}, (byte[]) rows.get(0).get(1));
    assertArrayEquals(new byte[] {4, 5, 6}, (byte[]) rows.get(1).get(1));
    assertArrayEquals(new byte[] {1, 2, 3}, (byte[]) rows.get(2).get(1));
    assertArrayEquals(new byte[] {4, 5, 6}, (byte[]) rows.get(3).get(1));
  }

  /**
   * Regression for #687 / #697: appending into a dataset whose Arrow List child is named {@code
   * element} (the pre-#697 lance-spark convention, and what a dataset written by an older
   * lance-spark or a hand-built producer looks like) must not fail lance-core's by-name schema
   * validation. The fix records the non-default child name in Spark metadata on read and restores
   * it on writeback; this test drives the full driver-to-executor write path so a regression in the
   * write buffer's schema source turns the suite red instead of surfacing on a real legacy table.
   */
  @Test
  public void appendIntoLegacyElementChildDataset(TestInfo testInfo) throws NoSuchTableException {
    String datasetName = testInfo.getTestMethod().get().getName();
    String path = TestUtils.getDatasetUri(dbPath.toString(), datasetName);

    // Seed a dataset directly through the Lance JNI with a List child explicitly named "element",
    // bypassing the Spark write path (which would name it "item" today).
    Field elementField = new Field("element", FieldType.nullable(ArrowType.Utf8.INSTANCE), null);
    Field tagsField =
        new Field(
            "tags",
            FieldType.nullable(ArrowType.List.INSTANCE),
            Collections.singletonList(elementField));
    Field idField = new Field("id", FieldType.nullable(new ArrowType.Int(32, true)), null);
    Schema legacySchema = new Schema(Arrays.asList(idField, tagsField));
    try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE)) {
      org.lance.Dataset.write()
          .allocator(allocator)
          .uri(path)
          .schema(legacySchema)
          .execute()
          .close();
    }

    // Confirm the seeded dataset really uses "element", otherwise the test would be vacuous.
    try (org.lance.Dataset ds =
        org.lance.Dataset.open().allocator(LanceRuntime.allocator()).uri(path).build()) {
      assertEquals("element", ds.getSchema().findField("tags").getChildren().get(0).getName());
    }

    StructType sparkSchema =
        new StructType()
            .add("id", DataTypes.IntegerType, true)
            .add("tags", DataTypes.createArrayType(DataTypes.StringType, true), true);
    List<Row> rows =
        Arrays.asList(
            RowFactory.create(1, Arrays.asList("a", "b")),
            RowFactory.create(2, Collections.emptyList()));
    Dataset<Row> df = spark.createDataFrame(rows, sparkSchema);

    // Append through the documented catalog-routed path. Before #697 this failed lance-core
    // validation with "element" != "item".
    df.writeTo("lance.`" + path + "`").append();

    Dataset<Row> afterCatalog =
        spark.read().format("lance").option(LanceSparkReadOptions.CONFIG_DATASET_URI, path).load();
    assertEquals(2, afterCatalog.count());

    // Append through the path-based DataSource save() path as well, covering the getTable() branch
    // that adopts the caller-provided schema.
    df.write().format(LanceDataSource.name).mode(SaveMode.Append).save(path);

    Dataset<Row> afterPath =
        spark.read().format("lance").option(LanceSparkReadOptions.CONFIG_DATASET_URI, path).load();
    assertEquals(4, afterPath.count());

    // The stored List child name must be unchanged after the appends.
    try (org.lance.Dataset ds =
        org.lance.Dataset.open().allocator(LanceRuntime.allocator()).uri(path).build()) {
      assertEquals("element", ds.getSchema().findField("tags").getChildren().get(0).getName());
    }
  }
}
