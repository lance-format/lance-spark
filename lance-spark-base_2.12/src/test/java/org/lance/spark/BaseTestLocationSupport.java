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

import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.catalog.TableCatalog;
import org.apache.spark.sql.connector.expressions.Transform;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests for {@code CREATE TABLE ... LOCATION} support in {@link BaseLanceNamespaceSparkCatalog}.
 *
 * <p>Custom LOCATION (both creating a new dataset at a path and registering an existing one) is
 * only meaningful for namespace backends that accept caller-supplied locations, such as the
 * REST/Gravitino backend. The {@code DirectoryNamespace} backend used by these unit tests owns its
 * storage layout and requires every table to live at a server-assigned, hash-prefixed path under
 * the catalog root: it rejects a custom location for a new table outright, and only round-trips
 * locations relative to the catalog root, so an absolute external location registers but is not
 * readable. The positive create-new and register-existing paths are therefore exercised by
 * integration tests against a live REST namespace server; the tests below cover the
 * directory-backend regression (no LOCATION) and the directory-backend boundaries.
 */
public abstract class BaseTestLocationSupport extends BaseTestSparkDirectoryNamespace {

  @Test
  public void testCreateTableWithoutLocationUnchanged() {
    String tableName = generateTableName("loc_managed");
    String fullName = catalogName + ".default." + tableName;

    spark.sql("CREATE TABLE " + fullName + " (id INT, name STRING)");
    spark.sql("INSERT INTO " + fullName + " VALUES (1, 'alice'), (2, 'bob')");

    Dataset<Row> result = spark.sql("SELECT * FROM " + fullName + " ORDER BY id");
    List<Row> rows = result.collectAsList();
    assertEquals(2, rows.size());
    assertEquals(1, rows.get(0).getInt(0));
    assertEquals("alice", rows.get(0).getString(1));
    assertEquals(2, rows.get(1).getInt(0));
    assertEquals("bob", rows.get(1).getString(1));
  }

  @Test
  public void testCreateTableWithLocationOnNewPathRejectedByDirectoryNamespace() {
    String fullName = catalogName + ".default." + generateTableName("loc_new");
    String customLocation = tempDir.resolve("custom_new.lance").toString();

    // DirectoryNamespace assigns its own storage path, so declaring a table at a custom location
    // is rejected. The catalog wraps this in a runtime exception.
    Exception ex =
        assertThrows(
            Exception.class,
            () ->
                spark.sql(
                    "CREATE TABLE "
                        + fullName
                        + " (id INT) USING lance LOCATION '"
                        + customLocation
                        + "'"));
    assertTrue(
        rootCauseMessage(ex).contains("must be at location"),
        "Expected DirectoryNamespace to reject a custom location, but got: " + ex);
  }

  @Test
  public void testCreateTableRegisteringExistingDatasetNotReadableOnDirectoryNamespace() {
    // Produce a real Lance dataset by creating a managed table, then read back its absolute path.
    String src = generateTableName("loc_src");
    String srcFull = catalogName + ".default." + src;
    spark.sql(
        "CREATE TABLE "
            + srcFull
            + " (id INT, name STRING) TBLPROPERTIES ('app.owner' = 'original')");
    spark.sql("INSERT INTO " + srcFull + " VALUES (1, 'alice')");
    String existingLocation = locationOf(srcFull);

    // Pointing LOCATION at the existing dataset takes the register-existing branch. The
    // DirectoryNamespace records the location as a path relative to the catalog root, so an
    // absolute external location does not round-trip: registration is accepted but the table is
    // not readable. (REST backends accept absolute external locations; see class doc.)
    String regFull = catalogName + ".default." + generateTableName("loc_reg");
    spark.sql(
        "CREATE TABLE "
            + regFull
            + " (id INT, name STRING) USING lance LOCATION '"
            + existingLocation
            + "' TBLPROPERTIES ('app.owner' = 'registration')");
    assertEquals(
        "original",
        spark.sql("SHOW TBLPROPERTIES " + srcFull + " ('app.owner')").first().getString(1));
    assertThrows(Exception.class, () -> spark.sql("SELECT * FROM " + regFull).collectAsList());
  }

  @ParameterizedTest(name = "initialStable={0}")
  @ValueSource(booleans = {false, true})
  public void testRegisterExistingDatasetStableRowIdsValidation(boolean initialStable)
      throws Exception {
    String externalPath = tempDir.resolve(generateTableName("reg_srid") + ".lance").toString();
    Schema arrowSchema =
        new Schema(
            Collections.singletonList(
                new Field("id", FieldType.nullable(new ArrowType.Int(32, true)), null)));
    org.lance.Dataset.write()
        .allocator(LanceRuntime.allocator())
        .uri(externalPath)
        .schema(arrowSchema)
        .enableStableRowIds(initialStable)
        .execute()
        .close();

    // Registering an existing dataset with a contradicting enable_stable_row_ids property must fail
    // without leaving the table registered.
    String badTable = generateTableName("reg_srid_bad");
    String badFullName = catalogName + ".default." + badTable;
    String contradicting = Boolean.toString(!initialStable);
    UnsupportedOperationException ex =
        assertThrows(
            UnsupportedOperationException.class,
            () ->
                spark.sql(
                    "CREATE TABLE "
                        + badFullName
                        + " (id INT) USING lance LOCATION '"
                        + externalPath
                        + "' TBLPROPERTIES ('enable_stable_row_ids' = '"
                        + contradicting
                        + "')"));
    assertTrue(ex.getMessage().contains(LanceSparkCatalogConfig.TABLE_OPT_ENABLE_STABLE_ROW_IDS));
    assertTrue(ex.getMessage().contains("registering an existing dataset"));
    assertFalse(catalog.tableExists(Identifier.of(new String[] {"default"}, badTable)));

    // Registering with a matching (including whitespace-padded) property succeeds and preserves the
    // manifest setting on the returned LanceDataset. Use a file: URI to match what Spark SQL
    // passes to TableCatalog.createTable for LOCATION clauses.
    String externalUri = "file:" + externalPath;
    StructType sparkSchema = new StructType().add("id", DataTypes.IntegerType);
    Map<String, String> matchingProps = new HashMap<>();
    matchingProps.put(TableCatalog.PROP_LOCATION, externalUri);
    matchingProps.put(
        LanceSparkCatalogConfig.TABLE_OPT_ENABLE_STABLE_ROW_IDS, " " + initialStable + " ");
    LanceDataset registered =
        (LanceDataset)
            catalog.createTable(
                Identifier.of(new String[] {"default"}, generateTableName("reg_srid_match")),
                sparkSchema,
                new Transform[0],
                matchingProps);
    assertEquals(initialStable, registered.hasStableRowIds());
    assertEquals(
        Boolean.toString(initialStable),
        registered.properties().get(LanceSparkCatalogConfig.TABLE_OPT_ENABLE_STABLE_ROW_IDS));

    // Registering without specifying enable_stable_row_ids inherits the existing manifest setting.
    Map<String, String> omittedProps = new HashMap<>();
    omittedProps.put(TableCatalog.PROP_LOCATION, externalUri);
    LanceDataset inherited =
        (LanceDataset)
            catalog.createTable(
                Identifier.of(new String[] {"default"}, generateTableName("reg_srid_omit")),
                sparkSchema,
                new Transform[0],
                omittedProps);
    assertEquals(initialStable, inherited.hasStableRowIds());
    assertEquals(
        Boolean.toString(initialStable),
        inherited.properties().get(LanceSparkCatalogConfig.TABLE_OPT_ENABLE_STABLE_ROW_IDS));
  }

  /** Reads the on-disk location of an already-created table via DESCRIBE EXTENDED. */
  private String locationOf(String fullTableName) {
    List<Row> rows =
        spark
            .sql("DESCRIBE EXTENDED " + fullTableName)
            .filter("col_name = 'Location'")
            .collectAsList();
    return rows.get(0).getString(1);
  }

  private static String rootCauseMessage(Throwable t) {
    Throwable cur = t;
    StringBuilder sb = new StringBuilder();
    while (cur != null) {
      if (cur.getMessage() != null) {
        sb.append(cur.getMessage()).append(' ');
      }
      cur = cur.getCause();
    }
    return sb.toString();
  }
}
