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

import org.apache.spark.sql.AnalysisException;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.catalog.TableChange;
import org.apache.spark.sql.types.DataTypes;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.io.IOException;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Test for BaseLanceNamespaceSparkCatalog using DirectoryNamespace implementation. */
public abstract class BaseTestSparkDirectoryNamespace extends SparkLanceNamespaceTestBase {

  @Override
  protected String getNsImpl() {
    return "dir";
  }

  @Override
  protected Map<String, String> getAdditionalNsConfigs() {
    Map<String, String> configs = new HashMap<>();
    configs.put("root", tempDir.toString());
    // Default is multi-level namespace mode (manifest mode)
    // No need to set single_level_ns since false is the default
    return configs;
  }

  @BeforeEach
  @Override
  void setup() throws IOException {
    super.setup();
    // Create the "default" namespace explicitly so that DirectoryNamespace uses manifest mode
    // instead of directory listing mode. This is required for deregisterTable to work correctly.
    spark.sql("CREATE NAMESPACE " + catalogName + ".default");
  }

  @Test
  public void testAddColumnsRejectsLegacyFormat() throws Exception {
    String tableName = generateTableName("add_legacy");
    String fullName = catalogName + ".default." + tableName;
    spark.sql(
        "CREATE TABLE " + fullName + " (id INT) TBLPROPERTIES ('file_format_version' = 'LEGACY')");
    spark.sql("INSERT INTO " + fullName + " VALUES (1)");

    Identifier ident = Identifier.of(new String[] {"default"}, tableName);
    assertThrows(
        RuntimeException.class,
        () ->
            catalog.alterTable(
                ident, TableChange.addColumn(new String[] {"extra"}, DataTypes.StringType)));
    assertEquals(1, spark.table(fullName).count());
    assertEquals(1, spark.table(fullName).columns().length);
  }

  @Test
  public void testTableUsesHashPrefixedPathInNamespace() {
    String tableName = generateTableName("hash_path_test");
    String fullName = catalogName + ".default." + tableName;

    // Create table in default namespace
    spark.sql("CREATE TABLE " + fullName + " (id BIGINT NOT NULL, name STRING)");

    // Verify table exists
    assertTrue(
        catalog.tableExists(
            org.apache.spark.sql.connector.catalog.Identifier.of(
                new String[] {"default"}, tableName)));

    // Verify the table is NOT stored with simple naming like {table_name}.lance
    File simpleNameDir = new File(tempDir.toFile(), tableName + ".lance");
    assertFalse(
        simpleNameDir.exists(),
        "Table should NOT be stored at "
            + simpleNameDir.getPath()
            + " - manifest mode should use hash-prefixed paths");

    // Verify there's a directory with hash-prefixed naming pattern: {hash}_{namespace}${table_name}
    File[] files = tempDir.toFile().listFiles();
    boolean foundHashPrefixedDir = false;
    String expectedSuffix = "_default$" + tableName;
    for (File file : files) {
      if (file.isDirectory() && file.getName().contains(expectedSuffix)) {
        foundHashPrefixedDir = true;
        // Verify it matches the pattern: 8 hex chars followed by underscore then object_id
        String name = file.getName();
        String prefix = name.substring(0, name.indexOf(expectedSuffix));
        assertTrue(
            prefix.matches("[0-9a-f]{8}"),
            "Directory prefix should be 8 hex chars, got: " + prefix);
        break;
      }
    }
    assertTrue(
        foundHashPrefixedDir,
        "Should find a hash-prefixed directory ending with " + expectedSuffix);
  }

  @Test
  @Override
  public void testRenameTable() {
    String oldName = generateTableName("rename_old");
    String fullOld = catalogName + ".default." + oldName;
    String fullNew = catalogName + ".default." + generateTableName("rename_new");

    spark.sql("CREATE TABLE " + fullOld + " (id BIGINT NOT NULL, name STRING)");

    // DirectoryNamespace does not support rename. The Lance namespace layer throws
    // o.l.n.e.UnsupportedOperationException directly — Spark does not intercept or
    // wrap this exception type, so it propagates as-is.
    UnsupportedOperationException ex1 =
        assertThrows(
            UnsupportedOperationException.class,
            () -> {
              spark.sql("ALTER TABLE " + fullOld + " RENAME TO " + fullNew);
            });
    assertTrue(
        ex1.getMessage().contains("Not supported"),
        "Expected 'Not supported' but got: " + ex1.getMessage());
  }

  @Test
  @Override
  public void testRenameNonExistentTableFails() {
    String fullOld = catalogName + ".default." + generateTableName("nonexistent");
    String fullNew = catalogName + ".default." + generateTableName("new_target");

    // Spark's analyzer resolves the source table before the rename execution plan runs.
    // When the table doesn't exist, the analyzer throws ExtendedAnalysisException with
    // TABLE_OR_VIEW_NOT_FOUND — the catalog's renameTable() is never reached,
    // so the "unsupported" error is never triggered.
    AnalysisException ex =
        assertThrows(
            AnalysisException.class,
            () -> {
              spark.sql("ALTER TABLE " + fullOld + " RENAME TO " + fullNew);
            });
    assertEquals("TABLE_OR_VIEW_NOT_FOUND", ex.getErrorClass());
  }

  @Test
  @Override
  public void testRenameTableToExistingNameFails() {
    String full1 = catalogName + ".default." + generateTableName("rename_src");
    String full2 = catalogName + ".default." + generateTableName("rename_dst");

    spark.sql("CREATE TABLE " + full1 + " (id BIGINT NOT NULL)");
    spark.sql("CREATE TABLE " + full2 + " (id BIGINT NOT NULL)");

    // DirectoryNamespace does not support rename — same error regardless of whether
    // the target exists. The Lance namespace layer rejects the operation before
    // checking for conflicts.
    UnsupportedOperationException ex =
        assertThrows(
            UnsupportedOperationException.class,
            () -> {
              spark.sql("ALTER TABLE " + full1 + " RENAME TO " + full2);
            });
    assertTrue(
        ex.getMessage().contains("Not supported"),
        "Expected 'Not supported' but got: " + ex.getMessage());
  }

  @Test
  public void testCatalogConfiguredViaSparkSqlSetWithQuotes() throws Exception {
    String quotedCatalog = "lance_quoted_cat";
    Path quotedRoot = tempDir.resolve("quoted_root");
    String tableName = generateTableName("quoted_tbl");
    String fullTable = quotedCatalog + ".default." + tableName;

    spark.sql(
        "SET spark.sql.catalog." + quotedCatalog + " = org.lance.spark.LanceNamespaceSparkCatalog");
    spark.sql("SET spark.sql.catalog." + quotedCatalog + ".impl = 'dir'");
    spark.sql("SET spark.sql.catalog." + quotedCatalog + ".root = '" + quotedRoot + "'");
    spark.sql("SET spark.sql.catalog." + quotedCatalog + ".single_level_ns = 'true'");
    spark.sql("SET spark.sql.catalog." + quotedCatalog + ".batch_size = '2'");
    spark.sql("SET spark.sql.catalog." + quotedCatalog + ".use_scalar_index = \"false\"");
    spark.sql("SET spark.sql.catalog." + quotedCatalog + ".max_row_per_file = '1'");
    spark.sql("SET spark.sql.catalog." + quotedCatalog + ".enable_stable_row_ids = 'true'");
    try {
      spark.sql("CREATE TABLE " + fullTable + " (id INT NOT NULL)");
      spark.sql("INSERT INTO " + fullTable + " VALUES (1), (2), (3)");
      assertEquals(3L, spark.table(fullTable).count());

      BaseLanceNamespaceSparkCatalog lanceCatalog =
          (BaseLanceNamespaceSparkCatalog)
              spark.sessionState().catalogManager().catalog(quotedCatalog);
      assertTrue(lanceCatalog.getCatalogConfig().isEnableStableRowIds());

      LanceDataset table =
          (LanceDataset) lanceCatalog.loadTable(Identifier.of(new String[] {"default"}, tableName));
      assertEquals(2, table.readOptions().getBatchSize());
      assertFalse(table.readOptions().isUseScalarIndex());
      assertEquals("2", table.readOptions().getStorageOptions().get("batch_size"));
    } finally {
      spark.conf().unset("spark.sql.catalog." + quotedCatalog);
      spark.conf().unset("spark.sql.catalog." + quotedCatalog + ".impl");
      spark.conf().unset("spark.sql.catalog." + quotedCatalog + ".root");
      spark.conf().unset("spark.sql.catalog." + quotedCatalog + ".single_level_ns");
      spark.conf().unset("spark.sql.catalog." + quotedCatalog + ".batch_size");
      spark.conf().unset("spark.sql.catalog." + quotedCatalog + ".use_scalar_index");
      spark.conf().unset("spark.sql.catalog." + quotedCatalog + ".max_row_per_file");
      spark.conf().unset("spark.sql.catalog." + quotedCatalog + ".enable_stable_row_ids");
    }
  }
}
