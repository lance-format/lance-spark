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

import org.lance.Version;
import org.lance.spark.function.LanceMatchFunction;
import org.lance.spark.function.LanceMultiMatchFunction;
import org.lance.spark.function.LancePhraseFunction;
import org.lance.spark.utils.Utils;
import org.lance.spark.utils.VectorUtils;

import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.spark.sql.AnalysisException;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.catalyst.analysis.NamespaceAlreadyExistsException;
import org.apache.spark.sql.catalyst.analysis.NoSuchNamespaceException;
import org.apache.spark.sql.catalyst.analysis.NoSuchTableException;
import org.apache.spark.sql.connector.catalog.ColumnDefaultValue;
import org.apache.spark.sql.connector.catalog.FunctionCatalog;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.catalog.StagedTable;
import org.apache.spark.sql.connector.catalog.StagingTableCatalog;
import org.apache.spark.sql.connector.catalog.SupportsNamespaces;
import org.apache.spark.sql.connector.catalog.TableCatalog;
import org.apache.spark.sql.connector.catalog.TableChange;
import org.apache.spark.sql.connector.catalog.functions.UnboundFunction;
import org.apache.spark.sql.connector.expressions.Expressions;
import org.apache.spark.sql.connector.expressions.Transform;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.IOException;
import java.nio.file.Path;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public abstract class SparkLanceNamespaceTestBase {
  protected SparkSession spark;
  protected TableCatalog catalog;
  protected String catalogName = "lance_ns";

  @TempDir protected Path tempDir;

  @BeforeEach
  void setup() throws IOException {
    spark =
        SparkSession.builder()
            .appName("lance-namespace-test")
            .master("local")
            .config(
                "spark.sql.catalog." + catalogName, "org.lance.spark.LanceNamespaceSparkCatalog")
            .config("spark.sql.catalog." + catalogName + ".impl", getNsImpl())
            .config("spark.sql.session.timeZone", "UTC")
            .getOrCreate();

    Map<String, String> additionalConfigs = getAdditionalNsConfigs();
    for (Map.Entry<String, String> entry : additionalConfigs.entrySet()) {
      spark.conf().set("spark.sql.catalog." + catalogName + "." + entry.getKey(), entry.getValue());
    }

    catalog = (TableCatalog) spark.sessionState().catalogManager().catalog(catalogName);
  }

  @AfterEach
  void tearDown() throws IOException {
    if (spark != null) {
      spark.stop();
    }
  }

  protected abstract String getNsImpl();

  protected Map<String, String> getAdditionalNsConfigs() {
    return new HashMap<>();
  }

  /**
   * Override this method to indicate whether the namespace implementation supports namespace
   * operations. Default is false for backward compatibility.
   *
   * @return true if namespace operations are supported, false otherwise
   */
  protected boolean supportsNamespace() {
    return false;
  }

  /**
   * Generates a unique table name with UUID suffix to avoid conflicts.
   *
   * @param baseName the base name for the table
   * @return unique table name with UUID suffix
   */
  protected String generateTableName(String baseName) {
    return baseName + "_" + UUID.randomUUID().toString().replace("-", "");
  }

  @Test
  public void testTimeTravelVersionAsOf() throws Exception {
    String tableName = generateTableName("time_travel_version");
    String fullName = catalogName + ".default." + tableName;

    spark.sql("CREATE TABLE " + fullName + " (id INT NOT NULL, name STRING)");
    assertTrue(checkDataset(0, fullName));

    spark.sql("INSERT INTO " + fullName + " VALUES (1, 'v1')");
    assertTrue(checkDataset(1, fullName));
    spark.sql("INSERT INTO " + fullName + " VALUES (2, 'v2')");
    assertTrue(checkDataset(2, fullName));

    // time travel to version 2 (the second insert)
    Dataset<Row> actual = spark.sql("SELECT * FROM " + fullName + " VERSION AS OF " + "2");
    List<Row> res = actual.collectAsList();
    assertEquals(1, res.size());
  }

  @Test
  public void testTimeTravelTimestampAsOf() throws Exception {
    String tableName = generateTableName("time_travel_version");
    String fullName = catalogName + ".default." + tableName;

    spark.sql("CREATE TABLE " + fullName + " (id INT NOT NULL, name STRING)");
    assertTrue(checkDataset(0, fullName));

    spark.sql("INSERT INTO " + fullName + " VALUES (1, 'v1')");
    assertTrue(checkDataset(1, fullName));

    Thread.sleep(1000);
    spark.sql("INSERT INTO " + fullName + " VALUES (2, 'v2')");
    assertTrue(checkDataset(2, fullName));

    Version version = getLatestVersion(tableName);
    spark.sql("INSERT INTO " + fullName + " VALUES (3, 'v3')");
    assertTrue(checkDataset(3, fullName));

    DateTimeFormatter format = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSSSSS");
    String date = version.getDataTime().format(format);

    // time travel to the version's timestamp should include that version's data
    Dataset<Row> actual =
        spark.sql("SELECT * FROM " + fullName + " TIMESTAMP AS OF '" + date + "'");
    List<Row> res = actual.collectAsList();
    assertEquals(2, res.size());
  }

  @Test
  public void testCreateAndDescribeTable() throws Exception {
    String tableName = generateTableName("test_table");

    // Create table using Spark SQL DDL
    spark.sql(
        "CREATE TABLE "
            + catalogName
            + ".default."
            + tableName
            + " (id BIGINT NOT NULL, name STRING)");

    // Describe table using Spark SQL
    Dataset<Row> describeResult =
        spark.sql("DESCRIBE TABLE " + catalogName + ".default." + tableName);
    List<Row> columns = describeResult.collectAsList();

    // Verify table structure
    assertEquals(2, columns.size());

    // Check id column
    Row idColumn = columns.get(0);
    assertEquals("id", idColumn.getString(0));
    assertEquals("bigint", idColumn.getString(1));

    // Check name column
    Row nameColumn = columns.get(1);
    assertEquals("name", nameColumn.getString(0));
    assertEquals("string", nameColumn.getString(1));
  }

  @Test
  public void testListTables() throws Exception {
    String tableName1 = generateTableName("list_test_1");
    String tableName2 = generateTableName("list_test_2");

    // Create tables using Spark SQL
    spark.sql("CREATE TABLE " + catalogName + ".default." + tableName1 + " (id BIGINT NOT NULL)");
    spark.sql("CREATE TABLE " + catalogName + ".default." + tableName2 + " (id BIGINT NOT NULL)");

    // Use SHOW TABLES to list tables
    Dataset<Row> tablesResult = spark.sql("SHOW TABLES IN " + catalogName + ".default");
    List<Row> tables = tablesResult.collectAsList();

    assertTrue(tables.size() >= 2);

    boolean foundTable1 = false;
    boolean foundTable2 = false;
    for (Row row : tables) {
      String tableName = row.getString(1); // table name is in the second column
      if (tableName1.equals(tableName)) {
        foundTable1 = true;
      }
      if (tableName2.equals(tableName)) {
        foundTable2 = true;
      }
    }
    assertTrue(foundTable1);
    assertTrue(foundTable2);
  }

  @Test
  public void testDropTable() throws Exception {
    String tableName = generateTableName("drop_test");

    // Create table using Spark SQL
    spark.sql("CREATE TABLE " + catalogName + ".default." + tableName + " (id BIGINT NOT NULL)");

    // Verify table exists by querying it
    Dataset<Row> result =
        spark.sql("SELECT COUNT(*) FROM " + catalogName + ".default." + tableName);
    assertNotNull(result);
    assertEquals(0L, result.collectAsList().get(0).getLong(0));

    // Drop table using Spark SQL
    spark.sql("DROP TABLE " + catalogName + ".default." + tableName);

    // Verify table no longer exists.
    // Spark's analyzer catches the NoSuchTableException from the catalog and creates a new
    // ExtendedAnalysisException with error code TABLE_OR_VIEW_NOT_FOUND — the original
    // catalog exception is not preserved as a cause.
    AnalysisException ex =
        assertThrows(
            AnalysisException.class,
            () -> {
              spark
                  .sql("SELECT COUNT(*) FROM " + catalogName + ".default." + tableName)
                  .collectAsList();
            });
    assertEquals("TABLE_OR_VIEW_NOT_FOUND", ex.getErrorClass());
  }

  @Test
  public void testLoadSparkTable() throws Exception {
    // Test successful case - create table and load it
    String existingTableName = generateTableName("existing_table");

    // Create table using Spark SQL
    spark.sql(
        "CREATE TABLE "
            + catalogName
            + ".default."
            + existingTableName
            + " (id BIGINT NOT NULL, name STRING)");

    // Insert test data
    spark.sql(
        "INSERT INTO " + catalogName + ".default." + existingTableName + " VALUES (1, 'test')");

    // Successfully load existing table using spark.table()
    Dataset<Row> table = spark.table(catalogName + ".default." + existingTableName);
    assertNotNull(table);
    assertEquals(1, table.count());

    // Test failure case - try to load non-existent table
    String nonExistentTableName = generateTableName("non_existent");

    // Spark's analyzer intercepts the catalog's NoSuchTableException and re-throws
    // as ExtendedAnalysisException(TABLE_OR_VIEW_NOT_FOUND) without preserving the cause.
    AnalysisException ex =
        assertThrows(
            AnalysisException.class,
            () -> {
              spark.table(catalogName + ".default." + nonExistentTableName);
            });
    assertEquals("TABLE_OR_VIEW_NOT_FOUND", ex.getErrorClass());
  }

  @Test
  public void testSparkSqlSelect() throws Exception {
    String tableName = generateTableName("sql_test_table");

    // Create a table using SQL DDL
    spark.sql(
        "CREATE TABLE "
            + catalogName
            + ".default."
            + tableName
            + " (id INT NOT NULL, name STRING, value DOUBLE)");

    // Create test data and insert using SQL
    spark.sql(
        "INSERT INTO "
            + catalogName
            + ".default."
            + tableName
            + " VALUES "
            + "(1, 'Alice', 100.0), "
            + "(2, 'Bob', 200.0), "
            + "(3, 'Charlie', 300.0)");

    // Query using Spark SQL with catalog notation
    Dataset<Row> result = spark.sql("SELECT * FROM " + catalogName + ".default." + tableName);
    assertEquals(3, result.count());

    // Test filtering
    Dataset<Row> filtered =
        spark.sql("SELECT * FROM " + catalogName + ".default." + tableName + " WHERE id > 1");
    assertEquals(2, filtered.count());

    // Test aggregation
    Dataset<Row> aggregated =
        spark.sql("SELECT COUNT(*) as cnt FROM " + catalogName + ".default." + tableName);
    assertEquals(3L, aggregated.collectAsList().get(0).getLong(0));

    // Test projection
    Dataset<Row> projected =
        spark.sql(
            "SELECT name, value FROM " + catalogName + ".default." + tableName + " WHERE id = 2");
    Row row = projected.collectAsList().get(0);
    assertEquals("Bob", row.getString(0));
    assertEquals(200.0, row.getDouble(1), 0.001);
  }

  @Test
  public void testSparkSqlJoin() throws Exception {
    String tableName1 = generateTableName("join_table_1");
    String tableName2 = generateTableName("join_table_2");

    // Create first table using SQL DDL
    spark.sql(
        "CREATE TABLE "
            + catalogName
            + ".default."
            + tableName1
            + " (id INT NOT NULL, name STRING)");

    // Insert data into first table
    spark.sql(
        "INSERT INTO "
            + catalogName
            + ".default."
            + tableName1
            + " VALUES "
            + "(1, 'Alice'), "
            + "(2, 'Bob'), "
            + "(3, 'Charlie')");

    // Create second table using SQL DDL
    spark.sql(
        "CREATE TABLE " + catalogName + ".default." + tableName2 + " (id INT NOT NULL, score INT)");

    // Insert data into second table
    spark.sql(
        "INSERT INTO "
            + catalogName
            + ".default."
            + tableName2
            + " VALUES "
            + "(1, 95), "
            + "(2, 87), "
            + "(3, 92)");

    // Test join query
    Dataset<Row> joined =
        spark.sql(
            "SELECT t1.name, t2.score FROM "
                + catalogName
                + ".default."
                + tableName1
                + " t1 "
                + "JOIN "
                + catalogName
                + ".default."
                + tableName2
                + " t2 ON t1.id = t2.id");
    assertEquals(3, joined.count());

    // Verify join results
    List<Row> results = joined.orderBy("name").collectAsList();
    assertEquals("Alice", results.get(0).getString(0));
    assertEquals(95, results.get(0).getInt(1));
    assertEquals("Bob", results.get(1).getString(0));
    assertEquals(87, results.get(1).getInt(1));
    assertEquals("Charlie", results.get(2).getString(0));
    assertEquals(92, results.get(2).getInt(1));
  }

  @Test
  public void testCreateAndDropNamespace() throws Exception {
    if (!supportsNamespace()) {
      return; // Skip test for implementations that don't support namespaces
    }

    String namespaceName = "test_ns_" + UUID.randomUUID().toString().replace("-", "");

    // Create namespace using Spark SQL
    spark.sql("CREATE NAMESPACE " + catalogName + "." + namespaceName);

    // Verify namespace exists
    Dataset<Row> namespaces = spark.sql("SHOW NAMESPACES IN " + catalogName);
    List<Row> nsList = namespaces.collectAsList();
    boolean found = false;
    for (Row row : nsList) {
      if (namespaceName.equals(row.getString(0))) {
        found = true;
        break;
      }
    }
    assertTrue(found);

    // Drop namespace
    spark.sql("DROP NAMESPACE " + catalogName + "." + namespaceName);

    // Verify namespace no longer exists
    namespaces = spark.sql("SHOW NAMESPACES IN " + catalogName);
    nsList = namespaces.collectAsList();
    found = false;
    for (Row row : nsList) {
      if (namespaceName.equals(row.getString(0))) {
        found = true;
        break;
      }
    }
    assertFalse(found);
  }

  @Test
  public void testListNamespaces() throws Exception {
    if (!supportsNamespace()) {
      return; // Skip test for implementations that don't support namespaces
    }

    String namespace1 = "list_ns_1_" + UUID.randomUUID().toString().replace("-", "");
    String namespace2 = "list_ns_2_" + UUID.randomUUID().toString().replace("-", "");

    // Create namespaces
    spark.sql("CREATE NAMESPACE " + catalogName + "." + namespace1);
    spark.sql("CREATE NAMESPACE " + catalogName + "." + namespace2);

    // List namespaces
    Dataset<Row> namespaces = spark.sql("SHOW NAMESPACES IN " + catalogName);
    List<Row> nsList = namespaces.collectAsList();

    boolean foundNs1 = false;
    boolean foundNs2 = false;
    for (Row row : nsList) {
      String ns = row.getString(0);
      if (namespace1.equals(ns)) {
        foundNs1 = true;
      }
      if (namespace2.equals(ns)) {
        foundNs2 = true;
      }
    }
    assertTrue(foundNs1);
    assertTrue(foundNs2);
  }

  @Test
  public void testNamespaceMetadata() throws Exception {
    if (!supportsNamespace()) {
      return; // Skip test for implementations that don't support namespaces
    }

    String namespaceName = "metadata_ns_" + UUID.randomUUID().toString().replace("-", "");

    // Create namespace with properties
    spark.sql(
        "CREATE NAMESPACE "
            + catalogName
            + "."
            + namespaceName
            + " WITH DBPROPERTIES ('key1'='value1', 'key2'='value2')");

    // Describe namespace
    Dataset<Row> properties =
        spark.sql("DESCRIBE NAMESPACE EXTENDED " + catalogName + "." + namespaceName);
    List<Row> propList = properties.collectAsList();

    // Verify properties are returned (exact format may vary by implementation)
    assertNotNull(propList);
    assertTrue(propList.size() > 0);
  }

  @Test
  public void testNamespaceWithTables() throws Exception {
    if (!supportsNamespace()) {
      return; // Skip test for implementations that don't support namespaces
    }

    String namespaceName = "tables_ns_" + UUID.randomUUID().toString().replace("-", "");
    String tableName = generateTableName("ns_table");

    // Create namespace
    spark.sql("CREATE NAMESPACE " + catalogName + "." + namespaceName);

    // Create table in namespace
    spark.sql(
        "CREATE TABLE "
            + catalogName
            + "."
            + namespaceName
            + "."
            + tableName
            + " (id BIGINT NOT NULL, name STRING)");

    // Insert data
    spark.sql(
        "INSERT INTO "
            + catalogName
            + "."
            + namespaceName
            + "."
            + tableName
            + " VALUES (1, 'test')");

    // Query table
    Dataset<Row> result =
        spark.sql("SELECT * FROM " + catalogName + "." + namespaceName + "." + tableName);
    assertEquals(1, result.count());

    // List tables in namespace
    Dataset<Row> tables = spark.sql("SHOW TABLES IN " + catalogName + "." + namespaceName);
    List<Row> tableList = tables.collectAsList();
    assertEquals(1, tableList.size());
    assertEquals(tableName, tableList.get(0).getString(1));
  }

  @Test
  public void testCascadeDropNamespace() throws Exception {
    if (!supportsNamespace()) {
      return; // Skip test for implementations that don't support namespaces
    }

    String namespaceName = "cascade_ns_" + UUID.randomUUID().toString().replace("-", "");
    String tableName = generateTableName("cascade_table");

    // Create namespace
    spark.sql("CREATE NAMESPACE " + catalogName + "." + namespaceName);

    // Create table in namespace
    spark.sql(
        "CREATE TABLE "
            + catalogName
            + "."
            + namespaceName
            + "."
            + tableName
            + " (id BIGINT NOT NULL)");

    // The Lance namespace layer rejects dropping a non-empty namespace with Restrict behavior.
    // This propagates as a RuntimeException (not wrapped by Spark) with the Rust-level error
    // message indicating the namespace is not empty.
    RuntimeException ex =
        assertThrows(
            RuntimeException.class,
            () -> {
              spark.sql("DROP NAMESPACE " + catalogName + "." + namespaceName);
            });
    assertTrue(
        ex.getMessage().contains("is not empty"),
        "Expected 'is not empty' error but got: " + ex.getMessage());

    // Drop namespace with CASCADE (should succeed)
    spark.sql("DROP NAMESPACE " + catalogName + "." + namespaceName + " CASCADE");

    // Verify namespace is gone
    Dataset<Row> namespaces = spark.sql("SHOW NAMESPACES IN " + catalogName);
    List<Row> nsList = namespaces.collectAsList();
    boolean found = false;
    for (Row row : nsList) {
      if (namespaceName.equals(row.getString(0))) {
        found = true;
        break;
      }
    }
    assertFalse(found);
  }

  @Test
  public void testTwoPartIdentifier() throws Exception {
    String tableName = generateTableName("two_part_test");

    // Set default catalog to Lance
    spark.sql("SET spark.sql.defaultCatalog=" + catalogName);

    // Create table using namespace.table (2-part identifier)
    spark.sql("CREATE TABLE default." + tableName + " (id BIGINT NOT NULL, name STRING)");

    // Show tables using namespace
    Dataset<Row> tables = spark.sql("SHOW TABLES IN default");
    boolean found =
        tables.collectAsList().stream().anyMatch(row -> tableName.equals(row.getString(1)));
    assertTrue(found);

    // Describe table using namespace.table
    Dataset<Row> description = spark.sql("DESCRIBE TABLE default." + tableName);
    assertEquals(2, description.count());

    // Insert and select using namespace.table
    spark.sql("INSERT INTO default." + tableName + " VALUES (1, 'test')");
    Dataset<Row> result = spark.sql("SELECT * FROM default." + tableName);
    assertEquals(1, result.count());

    Row row = result.collectAsList().get(0);
    assertEquals(1L, row.getLong(0));
    assertEquals("test", row.getString(1));
  }

  @Test
  public void testInsertOverwrite() throws Exception {
    String tableName = generateTableName("insert_overwrite_test");
    String fullName = catalogName + ".default." + tableName;

    // Create table and insert initial data
    spark.sql("CREATE TABLE " + fullName + " (id INT NOT NULL, name STRING)");
    spark.sql("INSERT INTO " + fullName + " VALUES (1, 'Alice'), (2, 'Bob')");
    assertEquals(2, spark.sql("SELECT * FROM " + fullName).count());

    // Use INSERT OVERWRITE to replace all data
    spark.sql("INSERT OVERWRITE " + fullName + " VALUES (3, 'Charlie'), (4, 'David'), (5, 'Eve')");
    assertEquals(3, spark.sql("SELECT * FROM " + fullName).count());

    // Verify old data is gone and new data exists
    List<Row> rows = spark.sql("SELECT * FROM " + fullName + " ORDER BY id").collectAsList();
    assertEquals(3, rows.get(0).getInt(0));
    assertEquals("Charlie", rows.get(0).getString(1));
    assertEquals(4, rows.get(1).getInt(0));
    assertEquals("David", rows.get(1).getString(1));
    assertEquals(5, rows.get(2).getInt(0));
    assertEquals("Eve", rows.get(2).getString(1));
  }

  @Test
  public void testInsertOverwriteWithSelect() throws Exception {
    String sourceTable = generateTableName("source_table");
    String targetTable = generateTableName("target_table");
    String sourceFullName = catalogName + ".default." + sourceTable;
    String targetFullName = catalogName + ".default." + targetTable;

    // Create source table with data
    spark.sql("CREATE TABLE " + sourceFullName + " (id INT NOT NULL, name STRING)");
    spark.sql("INSERT INTO " + sourceFullName + " VALUES (10, 'New1'), (20, 'New2')");

    // Create target table with initial data
    spark.sql("CREATE TABLE " + targetFullName + " (id INT NOT NULL, name STRING)");
    spark.sql("INSERT INTO " + targetFullName + " VALUES (1, 'Old1'), (2, 'Old2')");
    assertEquals(2, spark.sql("SELECT * FROM " + targetFullName).count());

    // Use INSERT OVERWRITE with SELECT to replace data
    spark.sql("INSERT OVERWRITE " + targetFullName + " SELECT * FROM " + sourceFullName);
    assertEquals(2, spark.sql("SELECT * FROM " + targetFullName).count());

    // Verify data was replaced
    List<Row> rows = spark.sql("SELECT * FROM " + targetFullName + " ORDER BY id").collectAsList();
    assertEquals(10, rows.get(0).getInt(0));
    assertEquals("New1", rows.get(0).getString(1));
    assertEquals(20, rows.get(1).getInt(0));
    assertEquals("New2", rows.get(1).getString(1));
  }

  @Test
  public void testOnePartIdentifier() throws Exception {
    String tableName = generateTableName("one_part_test");

    // Set default catalog and use namespace
    spark.sql("SET spark.sql.defaultCatalog=" + catalogName);
    spark.sql("USE default");

    // Create table using just table name (1-part identifier)
    spark.sql("CREATE TABLE " + tableName + " (id BIGINT NOT NULL, value DOUBLE)");

    // Show tables in current namespace
    Dataset<Row> tables = spark.sql("SHOW TABLES");
    boolean found =
        tables.collectAsList().stream().anyMatch(row -> tableName.equals(row.getString(1)));
    assertTrue(found);

    // Describe table using just table name
    Dataset<Row> description = spark.sql("DESCRIBE TABLE " + tableName);
    assertEquals(2, description.count());

    // Insert and select using just table name
    spark.sql("INSERT INTO " + tableName + " VALUES (42, 3.14)");
    Dataset<Row> result = spark.sql("SELECT * FROM " + tableName);
    assertEquals(1, result.count());

    Row row = result.collectAsList().get(0);
    assertEquals(42L, row.getLong(0));
    assertEquals(3.14, row.getDouble(1), 0.001);
  }

  @Test
  public void testListFunctionsContainsLanceMatch() throws Exception {
    FunctionCatalog functionCatalog = (FunctionCatalog) catalog;
    String[] namespace = new String[] {};
    Identifier[] identifiers = functionCatalog.listFunctions(namespace);

    boolean found = false;
    for (Identifier id : identifiers) {
      if (LanceMatchFunction.NAME.equalsIgnoreCase(id.name())) {
        assertNotNull(id.namespace());
        assertArrayEquals(namespace, id.namespace());
        found = true;
        break;
      }
    }
    assertTrue(found, "listFunctions() must include an identifier for " + LanceMatchFunction.NAME);
  }

  @Test
  public void testListFunctionsContainsLanceMatchPhrase() throws Exception {
    FunctionCatalog functionCatalog = (FunctionCatalog) catalog;
    String[] namespace = new String[] {};
    Identifier[] identifiers = functionCatalog.listFunctions(namespace);

    boolean found = false;
    for (Identifier id : identifiers) {
      if (LancePhraseFunction.NAME.equalsIgnoreCase(id.name())) {
        assertNotNull(id.namespace());
        assertArrayEquals(namespace, id.namespace());
        found = true;
        break;
      }
    }
    assertTrue(found, "listFunctions() must include an identifier for " + LancePhraseFunction.NAME);
  }

  @Test
  public void testLoadFunctionLanceMatch() throws Exception {
    FunctionCatalog functionCatalog = (FunctionCatalog) catalog;
    Identifier ident = Identifier.of(new String[] {}, LanceMatchFunction.NAME);
    UnboundFunction fn = functionCatalog.loadFunction(ident);
    assertNotNull(fn, "loadFunction() must return non-null for " + LanceMatchFunction.NAME);
    assertEquals(LanceMatchFunction.NAME, fn.name());
  }

  @Test
  public void testLoadFunctionLanceMatchPhrase() throws Exception {
    FunctionCatalog functionCatalog = (FunctionCatalog) catalog;
    Identifier ident = Identifier.of(new String[] {}, LancePhraseFunction.NAME);
    UnboundFunction fn = functionCatalog.loadFunction(ident);
    assertNotNull(fn, "loadFunction() must return non-null for " + LancePhraseFunction.NAME);
    assertEquals(LancePhraseFunction.NAME, fn.name());
  }

  @Test
  public void testListFunctionsContainsLanceMultiMatch() throws Exception {
    FunctionCatalog functionCatalog = (FunctionCatalog) catalog;
    String[] namespace = new String[] {};
    Identifier[] identifiers = functionCatalog.listFunctions(namespace);

    boolean found = false;
    for (Identifier id : identifiers) {
      if (LanceMultiMatchFunction.NAME.equalsIgnoreCase(id.name())) {
        assertNotNull(id.namespace());
        assertArrayEquals(namespace, id.namespace());
        found = true;
        break;
      }
    }
    assertTrue(
        found, "listFunctions() must include an identifier for " + LanceMultiMatchFunction.NAME);
  }

  @Test
  public void testLoadFunctionLanceMultiMatch() throws Exception {
    FunctionCatalog functionCatalog = (FunctionCatalog) catalog;
    Identifier ident = Identifier.of(new String[] {}, LanceMultiMatchFunction.NAME);
    UnboundFunction fn = functionCatalog.loadFunction(ident);
    assertNotNull(fn, "loadFunction() must return non-null for " + LanceMultiMatchFunction.NAME);
    assertEquals(LanceMultiMatchFunction.NAME, fn.name());
  }

  @Test
  public void testTableExistsReturnsFalseForNonExistentTable() {
    // This exercises the loadTable path used by Spark 4.0+ internally
    // when calling spark.catalog.tableExists()
    assertFalse(catalog.tableExists(Identifier.of(new String[] {"default"}, "non_existent_table")));
  }

  @Test
  public void testLoadNonExistentTableThrowsNoSuchTableException() {
    // Verifies that loadTable throws NoSuchTableException (not RuntimeException)
    // for non-existent tables. This is critical for Spark 4.0+ where
    // spark.catalog.tableExists() calls loadTable() internally.
    assertThrows(
        NoSuchTableException.class,
        () -> catalog.loadTable(Identifier.of(new String[] {"default"}, "non_existent_table")));
  }

  @Test
  public void testSetTableProperties() throws Exception {
    String tableName = generateTableName("set_props");
    String fullName = catalogName + ".default." + tableName;

    spark.sql("CREATE TABLE " + fullName + " (id BIGINT NOT NULL, name STRING)");
    spark.sql("ALTER TABLE " + fullName + " SET TBLPROPERTIES ('key1' = 'val1', 'key2' = 'val2')");

    Map<String, String> config = getTableConfig(tableName);
    assertEquals("val1", config.get("key1"));
    assertEquals("val2", config.get("key2"));
  }

  @ParameterizedTest
  @CsvSource({"enable_stable_row_ids", "option.enable_stable_row_ids", "ENABLE_STABLE_ROW_IDS"})
  public void testAlterEnableStableRowIds(String key) throws Exception {
    String tableName = generateTableName("alter_enable_srid");
    String fullName = catalogName + ".default." + tableName;

    spark.sql(
        "CREATE TABLE "
            + fullName
            + " (id BIGINT NOT NULL) TBLPROPERTIES ('enable_stable_row_ids' = 'false')");
    spark.sql("INSERT INTO " + fullName + " VALUES (1), (2)");

    Identifier ident = Identifier.of(new String[] {"default"}, tableName);
    LanceDataset before = (LanceDataset) catalog.loadTable(ident);
    try (var dataset = Utils.openDatasetBuilder(before.readOptions()).build()) {
      assertFalse(dataset.hasStableRowIds());
    }

    catalog.alterTable(
        ident, TableChange.setProperty(key, "true"), TableChange.setProperty("team", "analytics"));

    LanceDataset after = (LanceDataset) catalog.loadTable(ident);
    long versionAfterMigration;
    try (var dataset = Utils.openDatasetBuilder(after.readOptions()).build()) {
      assertTrue(dataset.hasStableRowIds());
      assertEquals("analytics", dataset.getConfig().get("team"));
      assertFalse(
          dataset.getConfig().keySet().stream()
              .anyMatch(k -> k.equalsIgnoreCase("enable_stable_row_ids")),
          "enable_stable_row_ids should not be persisted in dataset config");
      versionAfterMigration = dataset.version();
    }

    // Re-running with padded 'true' is an idempotent no-op.
    catalog.alterTable(ident, TableChange.setProperty(key, " TRUE "));
    try (var dataset = Utils.openDatasetBuilder(after.readOptions()).build()) {
      assertTrue(dataset.hasStableRowIds());
      assertEquals(versionAfterMigration, dataset.version());
    }
  }

  @ParameterizedTest
  @CsvSource({"enable_stable_row_ids", "option.enable_stable_row_ids"})
  public void testAlterDisableOrUnsetStableRowIdsRejected(String key) throws Exception {
    String tableName = generateTableName("alter_reject_srid");
    String fullName = catalogName + ".default." + tableName;

    spark.sql("CREATE TABLE " + fullName + " (id BIGINT NOT NULL)");
    Identifier ident = Identifier.of(new String[] {"default"}, tableName);

    UnsupportedOperationException disableEx =
        assertThrows(
            UnsupportedOperationException.class,
            () -> catalog.alterTable(ident, TableChange.setProperty(key, "false")));
    assertTrue(disableEx.getMessage().contains("enable_stable_row_ids"));

    UnsupportedOperationException unsetEx =
        assertThrows(
            UnsupportedOperationException.class,
            () -> catalog.alterTable(ident, TableChange.removeProperty(key)));
    assertTrue(unsetEx.getMessage().contains("enable_stable_row_ids"));

    IllegalArgumentException invalidEx =
        assertThrows(
            IllegalArgumentException.class,
            () -> catalog.alterTable(ident, TableChange.setProperty(key, "yes")));
    assertTrue(invalidEx.getMessage().contains("enable_stable_row_ids"));
  }

  @ParameterizedTest(name = "pathBased={0}")
  @CsvSource({"false", "true"})
  public void testAlterFiltersProperties(boolean pathBased) throws Exception {
    String tableName = generateTableName("alter_filter");
    String path = tempDir.resolve(tableName + ".lance").toString();
    Identifier ident =
        Identifier.of(
            pathBased ? new String[0] : new String[] {"default"}, pathBased ? path : tableName);
    String fullName = catalogName + (pathBased ? ".`" + path + "`" : ".default." + tableName);
    spark.sql("CREATE TABLE " + fullName + " (id INT) USING lance");
    List<String> excluded =
        List.of(
            "storage.secret_access_key",
            "OPTION.option.Storage.session_token",
            "transaction_properties",
            "OPTION.Transaction_Properties.request",
            "OPTION.Provider");
    List<TableChange> changes = new ArrayList<>();
    excluded.forEach(key -> changes.add(TableChange.setProperty(key, "ignored")));
    changes.add(TableChange.setProperty("App.Owner", "old"));
    changes.add(TableChange.setProperty("option.App.Owner", "analytics"));
    changes.add(TableChange.setProperty("OPTION.Content.lance.encoding", "blob"));
    changes.add(TableChange.setProperty("option.max_row_per_file", "2"));
    changes.add(TableChange.setProperty("max_row_per_file", "1"));
    catalog.alterTable(ident, changes.toArray(new TableChange[0]));

    LanceDataset loaded = (LanceDataset) catalog.loadTable(ident);
    try (org.lance.Dataset dataset = Utils.openDatasetBuilder(loaded.readOptions()).build()) {
      Map<String, String> config = dataset.getConfig();
      excluded.forEach(key -> assertFalse(config.containsKey(key), key));
      assertEquals("analytics", config.get("App.Owner"));
      assertEquals("blob", config.get("Content.lance.encoding"));
      assertEquals("2", config.get("max_row_per_file"));
      assertFalse(config.containsKey("option.App.Owner"));
      assertFalse(config.containsKey("OPTION.Content.lance.encoding"));
      assertFalse(config.containsKey("option.max_row_per_file"));
      assertFalse(config.containsKey("app.owner"));
      assertFalse(config.containsKey("content.lance.encoding"));
      assertEquals(2, dataset.version());
    }
    catalog.alterTable(ident, TableChange.setProperty("storage.secret_access_key", "ignored"));
    try (org.lance.Dataset dataset = Utils.openDatasetBuilder(loaded.readOptions()).build()) {
      assertEquals(2, dataset.version());
      // Simulate an old manifest written before property filtering.
      Map<String, String> legacyConfig = new HashMap<>(dataset.getConfig());
      legacyConfig.put("option.storage.secret_access_key", "old");
      dataset.updateConfig(legacyConfig);
    }
    catalog.alterTable(ident, TableChange.removeProperty("option.storage.secret_access_key"));
    try (org.lance.Dataset dataset = Utils.openDatasetBuilder(loaded.readOptions()).build()) {
      assertFalse(dataset.getConfig().containsKey("option.storage.secret_access_key"));
      assertEquals("analytics", dataset.getConfig().get("App.Owner"));
    }
  }

  @Test
  public void testUnsetTableProperties() throws Exception {
    String tableName = generateTableName("unset_props");
    String fullName = catalogName + ".default." + tableName;

    spark.sql("CREATE TABLE " + fullName + " (id BIGINT NOT NULL, name STRING)");
    spark.sql("ALTER TABLE " + fullName + " SET TBLPROPERTIES ('key1' = 'val1', 'key2' = 'val2')");
    spark.sql("ALTER TABLE " + fullName + " UNSET TBLPROPERTIES ('key1')");

    Map<String, String> config = getTableConfig(tableName);
    assertFalse(config.containsKey("key1"));
    assertEquals("val2", config.get("key2"));
  }

  @Test
  public void testSetPropertiesOnNonExistentTableFails() {
    String tableName = generateTableName("nonexistent_props");
    String fullName = catalogName + ".default." + tableName;

    // When the table doesn't exist, it throws ExtendedAnalysisException with
    // TABLE_OR_VIEW_NOT_FOUND — the catalog's renameTable() is never reached.
    AnalysisException ex =
        assertThrows(
            AnalysisException.class,
            () -> {
              spark.sql("ALTER TABLE " + fullName + " SET TBLPROPERTIES ('key1' = 'val1')");
            });
    assertEquals("TABLE_OR_VIEW_NOT_FOUND", ex.getErrorClass());
  }

  @Test
  public void testOverwriteExistingProperty() throws Exception {
    String tableName = generateTableName("overwrite_props");
    String fullName = catalogName + ".default." + tableName;

    spark.sql("CREATE TABLE " + fullName + " (id BIGINT NOT NULL, name STRING)");
    spark.sql("ALTER TABLE " + fullName + " SET TBLPROPERTIES ('key1' = 'original')");
    spark.sql("ALTER TABLE " + fullName + " SET TBLPROPERTIES ('key1' = 'updated')");

    Map<String, String> config = getTableConfig(tableName);
    assertEquals("updated", config.get("key1"));
  }

  @Test
  public void testAlterTableWithEmptyChanges() throws Exception {
    String tableName = generateTableName("empty_changes");
    String fullName = catalogName + ".default." + tableName;

    spark.sql("CREATE TABLE " + fullName + " (id BIGINT NOT NULL, name STRING)");
    spark.sql("ALTER TABLE " + fullName + " SET TBLPROPERTIES ('key1' = 'val1', 'key2' = 'val2')");

    // Call alterTable with no changes — should be a no-op
    Identifier ident = Identifier.of(new String[] {"default"}, tableName);
    catalog.alterTable(ident);

    Map<String, String> config = getTableConfig(tableName);
    assertEquals("val1", config.get("key1"));
    assertEquals("val2", config.get("key2"));
  }

  @Test
  public void testUnsetNonExistentProperty() throws Exception {
    String tableName = generateTableName("unset_missing");
    String fullName = catalogName + ".default." + tableName;

    spark.sql("CREATE TABLE " + fullName + " (id BIGINT NOT NULL, name STRING)");
    spark.sql("ALTER TABLE " + fullName + " SET TBLPROPERTIES ('key1' = 'val1')");

    // Unsetting a property that was never set should not fail
    spark.sql("ALTER TABLE " + fullName + " UNSET TBLPROPERTIES ('nonexistent_key')");

    Map<String, String> config = getTableConfig(tableName);
    assertEquals("val1", config.get("key1"));
  }

  @Test
  public void testSetAndUnsetViaAlterTableApi() throws Exception {
    String tableName = generateTableName("set_unset_api");
    String fullName = catalogName + ".default." + tableName;

    spark.sql("CREATE TABLE " + fullName + " (id BIGINT NOT NULL, name STRING)");
    spark.sql("ALTER TABLE " + fullName + " SET TBLPROPERTIES ('a' = '1', 'b' = '2', 'c' = '3')");

    // Call alterTable with both SET and UNSET changes in one invocation
    Identifier ident = Identifier.of(new String[] {"default"}, tableName);
    catalog.alterTable(ident, TableChange.setProperty("d", "4"), TableChange.removeProperty("b"));

    Map<String, String> config = getTableConfig(tableName);
    assertEquals("1", config.get("a"));
    assertFalse(config.containsKey("b"));
    assertEquals("3", config.get("c"));
    assertEquals("4", config.get("d"));
  }

  @Test
  public void testPropertiesSurviveDataOperations() throws Exception {
    String tableName = generateTableName("props_survive");
    String fullName = catalogName + ".default." + tableName;

    spark.sql("CREATE TABLE " + fullName + " (id BIGINT NOT NULL, name STRING)");
    spark.sql("ALTER TABLE " + fullName + " SET TBLPROPERTIES ('key1' = 'val1')");

    // Perform data operations
    spark.sql("INSERT INTO " + fullName + " VALUES (1, 'Alice')");
    spark.sql("INSERT INTO " + fullName + " VALUES (2, 'Bob')");

    // Properties should still be present after data operations
    Map<String, String> config = getTableConfig(tableName);
    assertEquals("val1", config.get("key1"));
  }

  @Test
  public void testUnsupportedTableChangeThrows() throws Exception {
    String tableName = generateTableName("unsupported_change");
    String fullName = catalogName + ".default." + tableName;

    spark.sql("CREATE TABLE " + fullName + " (id BIGINT NOT NULL, name STRING)");

    Identifier ident = Identifier.of(new String[] {"default"}, tableName);
    UnsupportedOperationException ex =
        assertThrows(
            UnsupportedOperationException.class,
            () -> {
              catalog.alterTable(ident, TableChange.renameColumn(new String[] {"name"}, "renamed"));
            });
    assertTrue(ex.getMessage().contains("Only ADD COLUMNS and SET/UNSET TBLPROPERTIES"));
  }

  @Test
  public void testAddColumnsPreservesRowsAndAllowsWrites() {
    String fullName = catalogName + ".default." + generateTableName("add_columns");
    spark.sql("CREATE TABLE " + fullName + " (id INT, name STRING)");
    spark.sql("INSERT INTO " + fullName + " VALUES (1, 'one'), (2, 'two')");
    spark.sql(
        "ALTER TABLE "
            + fullName
            + " ADD COLUMNS (score FLOAT COMMENT 'score', details STRUCT<label: STRING>)");

    Dataset<Row> updated = spark.sql("SELECT * FROM " + fullName + " ORDER BY id");
    assertArrayEquals(new String[] {"id", "name", "score", "details"}, updated.columns());
    List<Row> rows = updated.collectAsList();
    assertEquals(2, rows.size());
    assertEquals(1, rows.get(0).getInt(0));
    assertEquals("one", rows.get(0).getString(1));
    assertTrue(rows.get(0).isNullAt(2));
    assertTrue(rows.get(0).isNullAt(3));
    assertTrue(rows.get(1).isNullAt(2));
    assertTrue(rows.get(1).isNullAt(3));
    assertEquals("score", updated.schema().apply("score").getComment().get());

    spark.sql(
        "INSERT INTO "
            + fullName
            + " VALUES (3, 'three', CAST(1.5 AS FLOAT), named_struct('label', 'new'))");
    Row inserted =
        spark.sql("SELECT score, details.label FROM " + fullName + " WHERE id = 3").head();
    assertEquals(1.5f, inserted.getFloat(0));
    assertEquals("new", inserted.getString(1));
    assertArrayEquals(
        new String[] {"id", "name"},
        spark.sql("SELECT * FROM " + fullName + " VERSION AS OF 2").columns());
  }

  @Test
  public void testAddColumnsRejectsUnsupportedChangesWithoutMutation() throws Exception {
    String tableName = generateTableName("add_columns_invalid");
    String fullName = catalogName + ".default." + tableName;
    spark.sql("CREATE TABLE " + fullName + " (id INT, data STRUCT<value: STRING>)");
    Identifier ident = Identifier.of(new String[] {"default"}, tableName);
    long version = getLatestVersion(tableName).getId();
    TableChange valid = TableChange.addColumn(new String[] {"new_col"}, DataTypes.StringType);
    TableChange[] invalid = {
      TableChange.addColumn(new String[] {"data", "nested"}, DataTypes.StringType),
      TableChange.addColumn(new String[] {"required"}, DataTypes.StringType, false),
      TableChange.addColumn(
          new String[] {"positioned"},
          DataTypes.StringType,
          true,
          null,
          TableChange.ColumnPosition.first(),
          null),
      TableChange.addColumn(
          new String[] {"with_default"},
          DataTypes.StringType,
          true,
          null,
          null,
          new ColumnDefaultValue("'value'", Expressions.literal("value"))),
      TableChange.addColumn(
          new String[] {"nonnullable_child"},
          new StructType().add("required", DataTypes.StringType, false))
    };
    for (TableChange change : invalid) {
      assertThrows(
          UnsupportedOperationException.class, () -> catalog.alterTable(ident, valid, change));
    }
    assertThrows(
        UnsupportedOperationException.class,
        () -> catalog.alterTable(ident, valid, TableChange.setProperty("key", "value")));
    assertEquals(version, getLatestVersion(tableName).getId());
    assertArrayEquals(new String[] {"id", "data"}, spark.table(fullName).columns());
    assertFalse(getTableConfig(tableName).containsKey("key"));
  }

  @Test
  public void testAddColumnsAppliesFutureColumnProperties() {
    String fullName = catalogName + ".default." + generateTableName("add_vector");
    spark.sql("CREATE TABLE " + fullName + " (id INT)");
    spark.sql("INSERT INTO " + fullName + " VALUES (1)");
    spark.sql(
        "ALTER TABLE "
            + fullName
            + " SET TBLPROPERTIES ('features.arrow.fixed-size-list.size' = '3')");
    spark.sql("ALTER TABLE " + fullName + " ADD COLUMNS (features ARRAY<FLOAT>)");

    Dataset<Row> table = spark.table(fullName);
    assertEquals(
        3L,
        table
            .schema()
            .apply("features")
            .metadata()
            .getLong(VectorUtils.ARROW_FIXED_SIZE_LIST_SIZE_KEY));
    assertTrue(table.head().isNullAt(1));
    spark.sql(
        "INSERT INTO "
            + fullName
            + " VALUES (2, ARRAY(CAST(1 AS FLOAT), CAST(2 AS FLOAT), CAST(3 AS FLOAT)))");
    Row inserted = spark.sql("SELECT features FROM " + fullName + " WHERE id = 2").head();
    assertEquals(List.of(1.0f, 2.0f, 3.0f), inserted.getList(0));
  }

  @Test
  public void testAddColumnsWithDuplicateDoesNotPartiallyCommit() throws Exception {
    String tableName = generateTableName("add_duplicate");
    String fullName = catalogName + ".default." + tableName;
    spark.sql("CREATE TABLE " + fullName + " (id INT)");
    Identifier ident = Identifier.of(new String[] {"default"}, tableName);
    long version = getLatestVersion(tableName).getId();
    assertThrows(
        RuntimeException.class,
        () ->
            catalog.alterTable(
                ident,
                TableChange.addColumn(new String[] {"new_col"}, DataTypes.StringType),
                TableChange.addColumn(new String[] {"id"}, DataTypes.StringType)));
    assertEquals(version, getLatestVersion(tableName).getId());
    assertArrayEquals(new String[] {"id"}, spark.table(fullName).columns());
  }

  @Test
  public void testShowTablePropertiesEmpty() throws Exception {
    String tableName = generateTableName("show_props_empty");
    String fullName = catalogName + ".default." + tableName;

    spark.sql("CREATE TABLE " + fullName + " (id BIGINT NOT NULL, name STRING)");

    List<Row> rows = spark.sql("SHOW TBLPROPERTIES " + fullName).collectAsList();
    // A fresh table has no user-set properties, but Lance may add internal
    // config keys (e.g. lance.auto_cleanup.*) and reports manifest-backed enable_stable_row_ids.
    Map<String, String> props = new HashMap<>();
    for (Row row : rows) {
      String key = row.getString(0);
      props.put(key, row.getString(1));
      assertTrue(
          key.startsWith("lance.")
              || LanceSparkCatalogConfig.TABLE_OPT_ENABLE_STABLE_ROW_IDS.equals(key),
          "Unexpected non-internal property on fresh table: " + key);
    }
    assertEquals(
        Boolean.toString(LanceSparkCatalogConfig.defaultEnableStableRowIds()),
        props.get(LanceSparkCatalogConfig.TABLE_OPT_ENABLE_STABLE_ROW_IDS));
  }

  @Test
  public void testShowTablePropertiesReportsManifestStableRowIds() throws Exception {
    String tableName = generateTableName("show_srid");
    String fullName = catalogName + ".default." + tableName;
    Identifier ident = Identifier.of(new String[] {"default"}, tableName);

    spark.sql(
        "CREATE TABLE "
            + fullName
            + " (id BIGINT NOT NULL) TBLPROPERTIES ('enable_stable_row_ids' = 'true')");
    assertEquals(
        "true",
        spark
            .sql("SHOW TBLPROPERTIES " + fullName + " ('enable_stable_row_ids')")
            .first()
            .getString(1));

    // Stale config contradicting the manifest must not override SHOW TBLPROPERTIES.
    LanceDataset loaded = (LanceDataset) catalog.loadTable(ident);
    try (org.lance.Dataset ds = Utils.openDatasetBuilder(loaded.readOptions()).build()) {
      assertTrue(ds.hasStableRowIds());
      assertFalse(
          ds.getConfig().containsKey(LanceSparkCatalogConfig.TABLE_OPT_ENABLE_STABLE_ROW_IDS));
      Map<String, String> stale = new HashMap<>(ds.getConfig());
      stale.put(LanceSparkCatalogConfig.TABLE_OPT_ENABLE_STABLE_ROW_IDS, "false");
      ds.updateConfig(stale);
    }
    spark.sql("REFRESH TABLE " + fullName);
    assertEquals(
        "true",
        spark
            .sql("SHOW TBLPROPERTIES " + fullName + " ('enable_stable_row_ids')")
            .first()
            .getString(1));
    LanceDataset reloaded = (LanceDataset) catalog.loadTable(ident);
    assertTrue(reloaded.hasStableRowIds());
    assertEquals(
        "true", reloaded.properties().get(LanceSparkCatalogConfig.TABLE_OPT_ENABLE_STABLE_ROW_IDS));
    // Even with stale enable_stable_row_ids=false in dataset config, write-option validation trusts
    // the typed manifest field and rejects contradicting false while accepting true.
    assertThrows(
        UnsupportedOperationException.class,
        () ->
            spark
                .sql("SELECT 1L AS id")
                .writeTo(fullName)
                .option(LanceSparkCatalogConfig.TABLE_OPT_ENABLE_STABLE_ROW_IDS, "false")
                .append());
    spark
        .sql("SELECT 1L AS id")
        .writeTo(fullName)
        .option(LanceSparkCatalogConfig.TABLE_OPT_ENABLE_STABLE_ROW_IDS, " true ")
        .append();

    // Dataset created outside Spark with stable row IDs also reports true via SHOW TBLPROPERTIES.
    String externalPath = tempDir.resolve(generateTableName("ext_srid") + ".lance").toString();
    Schema arrowSchema =
        new Schema(
            Collections.singletonList(
                new Field("id", FieldType.nullable(new ArrowType.Int(32, true)), null)));
    org.lance.Dataset.write()
        .allocator(LanceRuntime.allocator())
        .uri(externalPath)
        .schema(arrowSchema)
        .enableStableRowIds(true)
        .execute()
        .close();
    String extFullName = catalogName + ".`" + externalPath + "`";
    assertEquals(
        "true",
        spark
            .sql("SHOW TBLPROPERTIES " + extFullName + " ('enable_stable_row_ids')")
            .first()
            .getString(1));
  }

  @ParameterizedTest(name = "pathBased={0}, createOrReplace={1}, initialStable={2}")
  @CsvSource({
    "false, false, false",
    "false, false, true",
    "true, false, true",
    "false, true, false",
    "false, true, true",
    "true, true, false"
  })
  public void testReplaceTableStableRowIdsValidation(
      boolean pathBased, boolean createOrReplace, boolean initialStable) throws Exception {
    String tableName = generateTableName("replace_srid");
    String path = tempDir.resolve(tableName + ".lance").toString();
    Identifier ident =
        Identifier.of(
            pathBased ? new String[0] : new String[] {"default"}, pathBased ? path : tableName);
    String fullName = catalogName + (pathBased ? ".`" + path + "`" : ".default." + tableName);
    String replaceKeyword = createOrReplace ? "CREATE OR REPLACE TABLE " : "REPLACE TABLE ";

    spark.sql(
        "CREATE TABLE "
            + fullName
            + " USING lance TBLPROPERTIES ('enable_stable_row_ids' = '"
            + initialStable
            + "') AS SELECT 1 AS id");

    // Contradicting enable_stable_row_ids (true->false or false->true) must be rejected.
    String contradicting = Boolean.toString(!initialStable);
    UnsupportedOperationException ex =
        assertThrows(
            UnsupportedOperationException.class,
            () ->
                spark.sql(
                    replaceKeyword
                        + fullName
                        + " USING lance TBLPROPERTIES ('enable_stable_row_ids' = '"
                        + contradicting
                        + "') AS SELECT 2 AS id"));
    assertTrue(ex.getMessage().contains(LanceSparkCatalogConfig.TABLE_OPT_ENABLE_STABLE_ROW_IDS));
    // Verify original data and manifest state were not mutated.
    assertEquals(List.of(RowFactory.create(1)), spark.table(fullName).collectAsList());

    // Matching enable_stable_row_ids succeeds and preserves manifest state.
    spark.sql(
        replaceKeyword
            + fullName
            + " USING lance TBLPROPERTIES ('enable_stable_row_ids' = '"
            + initialStable
            + "') AS SELECT 2 AS id");
    assertEquals(List.of(RowFactory.create(2)), spark.table(fullName).collectAsList());

    // Omitting enable_stable_row_ids preserves existing manifest state.
    spark.sql(replaceKeyword + fullName + " USING lance AS SELECT 3 AS id");
    assertEquals(List.of(RowFactory.create(3)), spark.table(fullName).collectAsList());
    spark.sql("REFRESH TABLE " + fullName);
    assertEquals(
        Boolean.toString(initialStable),
        spark
            .sql("SHOW TBLPROPERTIES " + fullName + " ('enable_stable_row_ids')")
            .first()
            .getString(1));
    LanceDataset loaded = (LanceDataset) catalog.loadTable(ident);
    try (org.lance.Dataset ds = Utils.openDatasetBuilder(loaded.readOptions()).build()) {
      assertEquals(initialStable, ds.hasStableRowIds());
    }
  }

  @Test
  public void testDataFrameStableRowIdsTablePropertyAndWriteOptionValidation() throws Exception {
    Dataset<Row> df = spark.sql("SELECT 1 AS id");

    // 1. V2 writeTo().tableProperty(...) works for both catalog tables and path identifiers.
    for (boolean pathBased : new boolean[] {false, true}) {
      String tableName = generateTableName("df_srid_prop");
      String path = tempDir.resolve(tableName + ".lance").toString();
      Identifier ident =
          Identifier.of(
              pathBased ? new String[0] : new String[] {"default"}, pathBased ? path : tableName);
      String fullName = catalogName + (pathBased ? ".`" + path + "`" : ".default." + tableName);

      df.writeTo(fullName)
          .using("lance")
          .tableProperty(LanceSparkCatalogConfig.TABLE_OPT_ENABLE_STABLE_ROW_IDS, "true")
          .create();

      LanceDataset loaded = (LanceDataset) catalog.loadTable(ident);
      try (org.lance.Dataset ds = Utils.openDatasetBuilder(loaded.readOptions()).build()) {
        assertTrue(ds.hasStableRowIds());
      }
      assertEquals(
          "true",
          spark
              .sql("SHOW TBLPROPERTIES " + fullName + " ('enable_stable_row_ids')")
              .first()
              .getString(1));
    }

    // 2. V1 path write (df.write.format("lance").option("enable_stable_row_ids", "true").save)
    // enables stable row IDs on new tables without storing the flag on LanceSparkWriteOptions.
    String v1Path = tempDir.resolve(generateTableName("df_v1_srid") + ".lance").toString();
    df.write()
        .format("lance")
        .option(LanceSparkCatalogConfig.TABLE_OPT_ENABLE_STABLE_ROW_IDS, "true")
        .save(v1Path);
    try (org.lance.Dataset ds =
        Utils.openDatasetBuilder(LanceSparkReadOptions.from(v1Path)).build()) {
      assertTrue(ds.hasStableRowIds());
    }

    // 3. V2 writeTo().option("enable_stable_row_ids", "true").replace() on an existing non-stable
    // table fails fast with UnsupportedOperationException.
    String existingTable = catalogName + ".default." + generateTableName("df_append_srid");
    spark.sql(
        "CREATE TABLE "
            + existingTable
            + " USING lance TBLPROPERTIES ('enable_stable_row_ids' = 'false') AS SELECT 1 AS id");
    UnsupportedOperationException badReplace =
        assertThrows(
            UnsupportedOperationException.class,
            () ->
                df.writeTo(existingTable)
                    .using("lance")
                    .option(LanceSparkCatalogConfig.TABLE_OPT_ENABLE_STABLE_ROW_IDS, "true")
                    .replace());
    assertTrue(
        badReplace.getMessage().contains(LanceSparkCatalogConfig.TABLE_OPT_ENABLE_STABLE_ROW_IDS));

    // 4. Appending to an existing non-stable table with contradicting enable_stable_row_ids fails
    // fast, while a matching option succeeds.
    UnsupportedOperationException badAppend =
        assertThrows(
            UnsupportedOperationException.class,
            () ->
                df.writeTo(existingTable)
                    .option(LanceSparkCatalogConfig.TABLE_OPT_ENABLE_STABLE_ROW_IDS, "true")
                    .append());
    assertTrue(
        badAppend
            .getMessage()
            .contains(
                "Remove the "
                    + LanceSparkCatalogConfig.TABLE_OPT_ENABLE_STABLE_ROW_IDS
                    + " write option"));
    df.writeTo(existingTable)
        .option(LanceSparkCatalogConfig.TABLE_OPT_ENABLE_STABLE_ROW_IDS, " false ")
        .append();
    assertEquals(2L, spark.table(existingTable).count());

    // 5. Invalid enable_stable_row_ids values are rejected on CREATE, CREATE OR REPLACE, REPLACE,
    // and write options rather than silently treated as false, and failed CREATE / CREATE OR
    // REPLACE leaves no orphaned namespace declaration so retrying with a valid value succeeds.
    String invalidCreateName = generateTableName("invalid_srid");
    String invalidCreateTable = catalogName + ".default." + invalidCreateName;
    Identifier invalidCreateIdent = Identifier.of(new String[] {"default"}, invalidCreateName);
    IllegalArgumentException invalidCreate =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                spark.sql(
                    "CREATE TABLE "
                        + invalidCreateTable
                        + " (id INT) USING lance TBLPROPERTIES ('enable_stable_row_ids' = 'yes')"));
    assertTrue(
        invalidCreate
            .getMessage()
            .contains(LanceSparkCatalogConfig.TABLE_OPT_ENABLE_STABLE_ROW_IDS));
    assertFalse(catalog.tableExists(invalidCreateIdent));
    spark.sql(
        "CREATE TABLE "
            + invalidCreateTable
            + " (id INT) USING lance TBLPROPERTIES ('enable_stable_row_ids' = 'true')");
    assertTrue(((LanceDataset) catalog.loadTable(invalidCreateIdent)).hasStableRowIds());

    String invalidCorName = generateTableName("invalid_cor_srid");
    String invalidCorTable = catalogName + ".default." + invalidCorName;
    Identifier invalidCorIdent = Identifier.of(new String[] {"default"}, invalidCorName);
    IllegalArgumentException invalidCor =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                spark.sql(
                    "CREATE OR REPLACE TABLE "
                        + invalidCorTable
                        + " USING lance TBLPROPERTIES ('enable_stable_row_ids' = 'yes')"
                        + " AS SELECT 1 AS id"));
    assertTrue(
        invalidCor.getMessage().contains(LanceSparkCatalogConfig.TABLE_OPT_ENABLE_STABLE_ROW_IDS));
    assertFalse(catalog.tableExists(invalidCorIdent));
    spark.sql(
        "CREATE OR REPLACE TABLE "
            + invalidCorTable
            + " USING lance TBLPROPERTIES ('enable_stable_row_ids' = 'true')"
            + " AS SELECT 1 AS id");
    assertTrue(((LanceDataset) catalog.loadTable(invalidCorIdent)).hasStableRowIds());

    IllegalArgumentException invalidReplace =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                spark.sql(
                    "REPLACE TABLE "
                        + existingTable
                        + " USING lance TBLPROPERTIES ('enable_stable_row_ids' = 'yes')"
                        + " AS SELECT 1 AS id"));
    assertTrue(
        invalidReplace
            .getMessage()
            .contains(LanceSparkCatalogConfig.TABLE_OPT_ENABLE_STABLE_ROW_IDS));

    IllegalArgumentException invalidWriteOpt =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                df.writeTo(existingTable)
                    .option(LanceSparkCatalogConfig.TABLE_OPT_ENABLE_STABLE_ROW_IDS, "1")
                    .append());
    assertTrue(
        invalidWriteOpt
            .getMessage()
            .contains(LanceSparkCatalogConfig.TABLE_OPT_ENABLE_STABLE_ROW_IDS));
  }

  @Test
  public void testShowTableProperties() throws Exception {
    String tableName = generateTableName("show_props");
    String fullName = catalogName + ".default." + tableName;

    spark.sql("CREATE TABLE " + fullName + " (id BIGINT NOT NULL, name STRING)");
    spark.sql(
        "ALTER TABLE " + fullName + " SET TBLPROPERTIES ('team' = 'data-eng', 'version' = '2.0')");

    List<Row> rows = spark.sql("SHOW TBLPROPERTIES " + fullName).collectAsList();
    Map<String, String> props = new HashMap<>();
    for (Row row : rows) {
      props.put(row.getString(0), row.getString(1));
    }
    assertEquals("data-eng", props.get("team"));
    assertEquals("2.0", props.get("version"));
  }

  @Test
  public void testShowTablePropertiesByKey() throws Exception {
    String tableName = generateTableName("show_props_key");
    String fullName = catalogName + ".default." + tableName;

    spark.sql("CREATE TABLE " + fullName + " (id BIGINT NOT NULL, name STRING)");
    spark.sql(
        "ALTER TABLE " + fullName + " SET TBLPROPERTIES ('team' = 'data-eng', 'version' = '2.0')");

    List<Row> rows = spark.sql("SHOW TBLPROPERTIES " + fullName + " ('team')").collectAsList();
    assertEquals(1, rows.size());
    assertEquals("team", rows.get(0).getString(0));
    assertEquals("data-eng", rows.get(0).getString(1));
  }

  @Test
  public void testShowTablePropertiesByNonExistentKey() throws Exception {
    String tableName = generateTableName("show_props_missing_key");
    String fullName = catalogName + ".default." + tableName;

    spark.sql("CREATE TABLE " + fullName + " (id BIGINT NOT NULL, name STRING)");
    spark.sql("ALTER TABLE " + fullName + " SET TBLPROPERTIES ('team' = 'data-eng')");

    List<Row> rows =
        spark.sql("SHOW TBLPROPERTIES " + fullName + " ('nonexistent')").collectAsList();
    assertEquals(1, rows.size());
    // Spark returns the key with a message like "does not have property"
    String value = rows.get(0).getString(1);
    assertTrue(
        value.contains("does not have property"), "Expected informational message, got: " + value);
  }

  @Test
  public void testShowTablePropertiesOnNonExistentTableFails() {
    String tableName = generateTableName("show_props_nonexistent");
    String fullName = catalogName + ".default." + tableName;

    AnalysisException ex =
        assertThrows(
            AnalysisException.class,
            () -> {
              spark.sql("SHOW TBLPROPERTIES " + fullName);
            });
    assertEquals("TABLE_OR_VIEW_NOT_FOUND", ex.getErrorClass());
  }

  @Test
  public void testRenameTable() throws Exception {
    String oldName = generateTableName("rename_old");
    String newName = generateTableName("rename_new");
    String fullOld = catalogName + ".default." + oldName;
    String fullNew = catalogName + ".default." + newName;

    // Create and populate table
    spark.sql("CREATE TABLE " + fullOld + " (id BIGINT NOT NULL, name STRING)");
    spark.sql("INSERT INTO " + fullOld + " VALUES (1, 'test')");

    // Spark passes the RENAME TO target to the catalog unresolved, so it must be written
    // relative to the catalog; a catalog prefix would be taken as a namespace level.
    spark.sql("ALTER TABLE " + fullOld + " RENAME TO default." + newName);

    // Verify new table exists and has data
    Dataset<Row> result = spark.sql("SELECT * FROM " + fullNew);
    List<Row> rows = result.collectAsList();
    assertEquals(1, rows.size());
    assertEquals(1L, rows.get(0).getLong(0));
    assertEquals("test", rows.get(0).getString(1));

    // Verify old table no longer exists.
    // Spark's analyzer catches NoSuchTableException from the catalog and re-throws as
    // ExtendedAnalysisException(TABLE_OR_VIEW_NOT_FOUND) — the original exception is discarded.
    AnalysisException ex =
        assertThrows(
            AnalysisException.class,
            () -> {
              spark.sql("SELECT * FROM " + fullOld).collectAsList();
            });
    assertEquals("TABLE_OR_VIEW_NOT_FOUND", ex.getErrorClass());
  }

  @Test
  public void testRenameNonExistentTableFails() throws Exception {
    String oldName = generateTableName("nonexistent");
    String newName = generateTableName("new_target");
    String fullOld = catalogName + ".default." + oldName;
    String fullNew = catalogName + ".default." + newName;

    // Spark's analyzer resolves the source table before executing the rename plan.
    // When the table doesn't exist, it throws ExtendedAnalysisException with
    // TABLE_OR_VIEW_NOT_FOUND — the catalog's renameTable() is never reached.
    AnalysisException ex =
        assertThrows(
            AnalysisException.class,
            () -> {
              spark.sql("ALTER TABLE " + fullOld + " RENAME TO " + fullNew);
            });
    assertEquals("TABLE_OR_VIEW_NOT_FOUND", ex.getErrorClass());
  }

  @Test
  public void testRenameTableToExistingNameFails() throws Exception {
    String name1 = generateTableName("rename_src");
    String name2 = generateTableName("rename_dst");
    String full1 = catalogName + ".default." + name1;
    String full2 = catalogName + ".default." + name2;

    spark.sql("CREATE TABLE " + full1 + " (id BIGINT NOT NULL)");
    spark.sql("CREATE TABLE " + full2 + " (id BIGINT NOT NULL)");

    // The catalog's renameTable() translates the Lance TABLE_ALREADY_EXISTS error into Spark's
    // TableAlreadyExistsException. Spark then re-throws as AnalysisException — the original
    // catalog exception is not preserved as a cause.
    AnalysisException ex =
        assertThrows(
            AnalysisException.class,
            () -> {
              spark.sql("ALTER TABLE " + full1 + " RENAME TO default." + name2);
            });
    assertEquals("TABLE_OR_VIEW_ALREADY_EXISTS", ex.getErrorClass());
  }

  @ParameterizedTest(name = "pathBased={0}, operation={1}")
  @CsvSource({
    "false, CREATE",
    "true, CREATE",
    "false, CTAS",
    "true, CTAS",
    "false, CORTAS",
    "true, CORTAS"
  })
  public void testCreatePersistsTableProperties(boolean pathBased, String operation)
      throws Exception {
    String tableName = generateTableName("create_properties");
    String path = tempDir.resolve(tableName + ".lance").toString();
    Identifier ident =
        Identifier.of(
            pathBased ? new String[0] : new String[] {"default"}, pathBased ? path : tableName);
    String fullName = catalogName + (pathBased ? ".`" + path + "`" : ".default." + tableName);
    boolean ordinaryCreate = operation.equals("CREATE");
    String create = operation.equals("CORTAS") ? "CREATE OR REPLACE TABLE " : "CREATE TABLE ";
    spark.sql(
        create
            + fullName
            + (ordinaryCreate ? " (id INT)" : "")
            + " USING lance OPTIONS ('app.option' = 'from-options',"
            + " 'storage.secret_access_key' = 'test-secret',"
            + " 'option.storage.secret_access_key' = 'nested-secret',"
            + " 'option.transaction_properties.request' = 'nested-request',"
            + " 'transaction_properties.request' = 'create-test', 'max_row_per_file' = '2',"
            + " 'max_rows_per_group' = '2', 'max_bytes_per_file' = '1048576', 'batch_size' = '2',"
            + " 'App.Label' = 'MixedCase')"
            + " TBLPROPERTIES ('app.owner' = 'analytics',"
            + " 'OPTION.Provider' = 'ignored',"
            + " 'OPTION.Storage.session_token' = 'test-token')"
            + (ordinaryCreate ? "" : " AS SELECT 1 AS id"));

    spark.sql("REFRESH TABLE " + fullName);
    LanceDataset loaded = (LanceDataset) catalog.loadTable(ident);
    assertEquals("analytics", loaded.properties().get("app.owner"));
    assertEquals("from-options", loaded.properties().get("app.option"));
    try (org.lance.Dataset dataset = Utils.openDatasetBuilder(loaded.readOptions()).build()) {
      assertEquals("analytics", dataset.getConfig().get("app.owner"));
      assertEquals("from-options", dataset.getConfig().get("app.option"));
      assertEquals("MixedCase", dataset.getConfig().get("App.Label"));
      assertFalse(dataset.getConfig().containsKey("app.label"));
      assertEquals("2", dataset.getConfig().get("max_row_per_file"));
      assertEquals("2", dataset.getConfig().get("max_rows_per_group"));
      assertEquals("1048576", dataset.getConfig().get("max_bytes_per_file"));
      assertEquals("2", dataset.getConfig().get("batch_size"));
      assertFalse(dataset.getConfig().containsValue("nested-secret"));
      assertFalse(dataset.getConfig().containsValue("nested-request"));
      assertTrue(dataset.getConfig().keySet().stream().noneMatch(key -> key.startsWith("option.")));
      for (String key :
          List.of(
              "storage.secret_access_key",
              "option.storage.secret_access_key",
              "transaction_properties.request",
              "option.transaction_properties.request",
              "OPTION.Provider",
              "OPTION.Storage.session_token")) {
        assertFalse(dataset.getConfig().containsKey(key), key);
      }
      assertFalse(dataset.getConfig().containsKey(TableCatalog.PROP_PROVIDER));
      assertFalse(dataset.getConfig().containsKey(TableCatalog.PROP_LOCATION));
      assertEquals(1, dataset.version());
      assertEquals(ordinaryCreate ? 0 : 1, dataset.countRows());
    }
    spark.sql("INSERT INTO " + fullName + " VALUES (2)");
    assertEquals(ordinaryCreate ? 1 : 2, spark.table(fullName).count());
  }

  @ParameterizedTest(name = "optionFirst={0}")
  @CsvSource({"false", "true"})
  public void testOptionPrecedence(boolean optionFirst) throws Exception {
    String tableName = generateTableName("option_precedence");
    Map<String, String> properties = new LinkedHashMap<>();
    properties.put(
        optionFirst ? "option.App.Owner" : "App.Owner", optionFirst ? "option" : "table");
    properties.put(
        optionFirst ? "App.Owner" : "option.App.Owner", optionFirst ? "table" : "option");
    catalog.createTable(
        Identifier.of(new String[] {"default"}, tableName),
        new StructType().add("id", DataTypes.IntegerType),
        new Transform[0],
        properties);
    assertEquals(Map.of("App.Owner", "option"), getTableConfig(tableName));
  }

  @ParameterizedTest(name = "pathBased={0}, createOrReplace={1}")
  @CsvSource({"false, false", "true, false", "false, true", "true, true"})
  public void testReplaceMergesTableProperties(boolean pathBased, boolean createOrReplace)
      throws Exception {
    String tableName = generateTableName("replace_properties");
    String path = tempDir.resolve(tableName + ".lance").toString();
    Identifier ident =
        Identifier.of(
            pathBased ? new String[0] : new String[] {"default"}, pathBased ? path : tableName);
    String fullName = catalogName + (pathBased ? ".`" + path + "`" : ".default." + tableName);
    spark.sql(
        "CREATE TABLE "
            + fullName
            + " USING lance TBLPROPERTIES ('app.owner' = 'old', 'app.retained' = 'keep')"
            + " AS SELECT 1 AS id");
    LanceDataset original = (LanceDataset) catalog.loadTable(ident);
    Map<String, String> updates = Collections.singletonMap("app.owner", "new");
    StagingTableCatalog staging = (StagingTableCatalog) catalog;
    StagedTable aborted =
        createOrReplace
            ? staging.stageCreateOrReplace(ident, original.schema(), new Transform[0], updates)
            : staging.stageReplace(ident, original.schema(), new Transform[0], updates);
    assertEquals("new", aborted.properties().get("app.owner"));
    assertEquals("keep", aborted.properties().get("app.retained"));
    aborted.abortStagedChanges();
    try (org.lance.Dataset dataset = Utils.openDatasetBuilder(original.readOptions()).build()) {
      assertEquals("old", dataset.getConfig().get("app.owner"));
      assertEquals(1, dataset.version());
      assertEquals(1, dataset.countRows());
    }

    spark.sql(
        (createOrReplace ? "CREATE OR REPLACE TABLE " : "REPLACE TABLE ")
            + fullName
            + " USING lance OPTIONS ('storage.secret_access_key' = 'test-secret',"
            + " 'transaction_properties' = '{\"request\":\"replace-test\"}',"
            + " 'max_row_per_file' = '2')"
            + " TBLPROPERTIES ('app.owner' = 'new', 'app.added' = 'yes',"
            + " 'OPTION.Provider' = 'ignored')"
            + " AS SELECT 2 AS id");
    spark.sql("REFRESH TABLE " + fullName);
    LanceDataset loaded = (LanceDataset) catalog.loadTable(ident);
    assertEquals("keep", loaded.properties().get("app.retained"));
    try (org.lance.Dataset dataset = Utils.openDatasetBuilder(loaded.readOptions()).build()) {
      assertEquals("new", dataset.getConfig().get("app.owner"));
      assertEquals("keep", dataset.getConfig().get("app.retained"));
      assertEquals("yes", dataset.getConfig().get("app.added"));
      assertEquals("2", dataset.getConfig().get("max_row_per_file"));
      assertFalse(dataset.getConfig().containsKey("option.max_row_per_file"));
      for (String key :
          List.of(
              "storage.secret_access_key",
              "option.storage.secret_access_key",
              "OPTION.Provider",
              "transaction_properties",
              "option.transaction_properties")) {
        assertFalse(dataset.getConfig().containsKey(key), key);
      }
      assertEquals(2, dataset.version());
    }
    assertEquals(List.of(RowFactory.create(2)), spark.table(fullName).collectAsList());
  }

  @Test
  public void testConcurrentCreateDoesNotOverwrite() throws Exception {
    String path = tempDir.resolve(generateTableName("concurrent_create") + ".lance").toString();
    Identifier ident = Identifier.of(new String[0], path);
    String fullName = catalogName + ".`" + path + "`";
    StagedTable pending =
        ((StagingTableCatalog) catalog)
            .stageCreate(
                ident,
                new StructType().add("id", DataTypes.IntegerType),
                new Transform[0],
                Collections.singletonMap("app.owner", "loser"));
    spark.sql(
        "CREATE TABLE "
            + fullName
            + " USING lance TBLPROPERTIES ('app.owner' = 'winner') AS SELECT 7 AS id");
    assertThrows(RuntimeException.class, pending::commitStagedChanges);
    pending.abortStagedChanges();
    LanceDataset loaded = (LanceDataset) catalog.loadTable(ident);
    try (org.lance.Dataset dataset = Utils.openDatasetBuilder(loaded.readOptions()).build()) {
      assertEquals(1, dataset.version());
      assertEquals("winner", dataset.getConfig().get("app.owner"));
    }
    assertEquals(List.of(RowFactory.create(7)), spark.table(fullName).collectAsList());
  }

  @Test
  public void testFailedCreateCleansUpDeclaration() {
    String fullName = catalogName + ".default." + generateTableName("failed_create");
    assertThrows(
        RuntimeException.class,
        () ->
            spark.sql(
                "CREATE TABLE "
                    + fullName
                    + " (id INT) USING lance TBLPROPERTIES ('file_format_version' = 'invalid-format')"));
    spark.sql("CREATE TABLE " + fullName + " (id INT) USING lance");
    spark.sql("INSERT INTO " + fullName + " VALUES (1), (2)");
    assertEquals(2, spark.table(fullName).count());
  }

  @Test
  public void testCtasCreatesAndPopulatesTable() throws Exception {
    String fullName = catalogName + ".default." + generateTableName("ctas");

    spark.sql(
        "CREATE TABLE "
            + fullName
            + " USING lance AS SELECT * FROM VALUES (1, 'a'), (2, 'b') AS t(id, name)");

    assertTrue(checkDataset(2, fullName));
  }

  @Test
  public void testReplaceTableRewritesData() throws Exception {
    String fullName = catalogName + ".default." + generateTableName("replace");

    spark.sql("CREATE TABLE " + fullName + " (id BIGINT NOT NULL, name STRING)");
    spark.sql("INSERT INTO " + fullName + " VALUES (1, 'old'), (2, 'old')");
    assertTrue(checkDataset(2, fullName));

    spark.sql(
        "REPLACE TABLE "
            + fullName
            + " USING lance AS SELECT * FROM VALUES (9, 'new') AS t(id, name)");

    List<Row> rows = spark.sql("SELECT id FROM " + fullName).collectAsList();
    assertEquals(1, rows.size());
    assertEquals(9, rows.get(0).getInt(0));
  }

  @Test
  public void testCreateOrReplaceCreatesNewTable() throws Exception {
    String fullName = catalogName + ".default." + generateTableName("cor_new");

    spark.sql(
        "CREATE OR REPLACE TABLE "
            + fullName
            + " USING lance AS SELECT * FROM VALUES (1, 'a'), (2, 'b'), (3, 'c') AS t(id, name)");

    assertTrue(checkDataset(3, fullName));
  }

  @Test
  public void testCreateOrReplaceOverwritesExistingTable() throws Exception {
    String fullName = catalogName + ".default." + generateTableName("cor_existing");

    spark.sql("CREATE TABLE " + fullName + " (id BIGINT NOT NULL, name STRING)");
    spark.sql("INSERT INTO " + fullName + " VALUES (1, 'old'), (2, 'old'), (3, 'old')");
    assertTrue(checkDataset(3, fullName));

    spark.sql(
        "CREATE OR REPLACE TABLE "
            + fullName
            + " USING lance AS SELECT * FROM VALUES (7, 'new') AS t(id, name)");

    assertTrue(checkDataset(1, fullName));
  }

  @Test
  public void testCreateExistingTableThrows() throws Exception {
    String fullName = catalogName + ".default." + generateTableName("dup");

    spark.sql("CREATE TABLE " + fullName + " (id BIGINT NOT NULL)");

    AnalysisException ex =
        assertThrows(
            AnalysisException.class,
            () -> spark.sql("CREATE TABLE " + fullName + " (id BIGINT NOT NULL)"));
    assertEquals("TABLE_OR_VIEW_ALREADY_EXISTS", ex.getErrorClass());
  }

  @Test
  public void testListFunctionsAtRootAreLoadable() throws Exception {
    FunctionCatalog functions = (FunctionCatalog) catalog;
    Identifier[] rootFunctions = functions.listFunctions(new String[0]);
    assertEquals(5, rootFunctions.length);
    for (Identifier function : rootFunctions) {
      assertNotNull(functions.loadFunction(function));
    }
  }

  @Test
  public void testListFunctionsForNonRootNamespaceIsEmpty() throws Exception {
    FunctionCatalog functions = (FunctionCatalog) catalog;
    assertEquals(0, functions.listFunctions(new String[] {"default"}).length);
  }

  @Test
  public void testCreateExistingNamespaceThrows() throws Exception {
    SupportsNamespaces namespaces = (SupportsNamespaces) catalog;
    String[] namespace = {"dup_ns_" + UUID.randomUUID().toString().replace("-", "")};
    namespaces.createNamespace(namespace, Collections.emptyMap());

    assertThrows(
        NamespaceAlreadyExistsException.class,
        () -> namespaces.createNamespace(namespace, Collections.emptyMap()));
  }

  @Test
  public void testLoadMissingNamespaceMetadataThrows() {
    SupportsNamespaces namespaces = (SupportsNamespaces) catalog;
    String[] namespace = {"missing_" + UUID.randomUUID().toString().replace("-", "")};

    assertThrows(NoSuchNamespaceException.class, () -> namespaces.loadNamespaceMetadata(namespace));
  }

  @Test
  public void testMissingNamespaceDoesNotExist() {
    SupportsNamespaces namespaces = (SupportsNamespaces) catalog;
    String[] namespace = {"missing_" + UUID.randomUUID().toString().replace("-", "")};

    assertFalse(namespaces.namespaceExists(namespace));
  }

  private boolean checkDataset(int expectedSize, String tableName) {
    Dataset<Row> actual = spark.sql("SELECT * FROM " + tableName);
    List<Row> res = actual.collectAsList();

    return expectedSize == res.size();
  }

  private Version getLatestVersion(String tableName) throws Exception {
    Identifier ident = Identifier.of(new String[] {"default"}, tableName);
    LanceDataset lanceTable = (LanceDataset) catalog.loadTable(ident);
    LanceSparkReadOptions readOptions = lanceTable.readOptions();
    try (org.lance.Dataset dataset = openLatestDataset(readOptions)) {
      return dataset.getVersion();
    }
  }

  private Map<String, String> getTableConfig(String tableName) throws Exception {
    Identifier ident = Identifier.of(new String[] {"default"}, tableName);
    LanceDataset lanceTable = (LanceDataset) catalog.loadTable(ident);
    LanceSparkReadOptions readOptions = lanceTable.readOptions();
    try (org.lance.Dataset dataset = openLatestDataset(readOptions)) {
      return dataset.getConfig();
    }
  }

  private org.lance.Dataset openLatestDataset(LanceSparkReadOptions readOptions) {
    if (readOptions.hasNamespace()) {
      return org.lance.Dataset.open()
          .allocator(LanceRuntime.allocator())
          .namespaceClient(readOptions.getNamespace())
          .tableId(readOptions.getTableId())
          .readOptions(readOptions.toReadOptions())
          .build();
    }
    return org.lance.Dataset.open()
        .allocator(LanceRuntime.allocator())
        .uri(readOptions.getDatasetUri())
        .readOptions(readOptions.toReadOptions())
        .build();
  }
}
