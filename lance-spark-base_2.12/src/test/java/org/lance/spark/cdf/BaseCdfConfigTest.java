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
package org.lance.spark.cdf;

import org.lance.Dataset;
import org.lance.spark.LanceDataset;
import org.lance.spark.LanceSparkCatalogConfig;
import org.lance.spark.utils.Utils;

import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.catalog.TableCatalog;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Integration tests for enable_stable_row_ids configuration at catalog level vs TBLPROPERTIES
 * level.
 *
 * <p>Each test manages its own SparkSession to control catalog-level configuration independently.
 */
public abstract class BaseCdfConfigTest {
  protected String catalogName = "lance_cfg";

  @TempDir protected Path tempDir;

  @Test
  public void testCatalogLevelConfigWithoutTblProperties() {
    // Catalog-level enable_stable_row_ids=true, no TBLPROPERTIES override
    SparkSession spark =
        SparkSession.builder()
            .appName("lance-cdf-config-test-catalog")
            .master("local")
            .config(
                "spark.sql.catalog." + catalogName, "org.lance.spark.LanceNamespaceSparkCatalog")
            .config("spark.sql.catalog." + catalogName + ".impl", "dir")
            .config("spark.sql.catalog." + catalogName + ".root", tempDir.toString())
            .config("spark.sql.catalog." + catalogName + ".enable_stable_row_ids", "true")
            .getOrCreate();

    try {
      spark.sql("CREATE NAMESPACE IF NOT EXISTS " + catalogName + ".default");
      String tableName = "cdf_cfg_" + UUID.randomUUID().toString().replace("-", "");
      String fqn = catalogName + ".default." + tableName;

      // CREATE TABLE without TBLPROPERTIES — relies on catalog default
      spark.sql(String.format("CREATE TABLE %s (id INT NOT NULL, name STRING, value INT)", fqn));
      assertEquals(
          "true",
          spark
              .sql(String.format("SHOW TBLPROPERTIES %s ('enable_stable_row_ids')", fqn))
              .first()
              .getString(1));

      // v2: Insert
      spark.sql(String.format("INSERT INTO %s VALUES (1, 'Alice', 100), (2, 'Bob', 200)", fqn));

      // v3: Update
      spark.sql(String.format("UPDATE %s SET value = value + 10 WHERE id = 1", fqn));

      // Verify version columns are populated
      List<Row> rows =
          spark
              .sql(
                  String.format(
                      "SELECT id, name, value, _row_created_at_version, _row_last_updated_at_version "
                          + "FROM %s ORDER BY id",
                      fqn))
              .collectAsList();

      assertEquals(2, rows.size());

      // Alice: updated in v3 — created tracks actual insert version (v2)
      Row alice = rows.get(0);
      assertEquals(1, alice.getInt(0));
      assertEquals(110, alice.getInt(2));
      assertEquals(2L, alice.getLong(3)); // created
      assertEquals(3L, alice.getLong(4)); // updated

      // Bob: untouched after fragment rewrite — reports actual insert version (v2)
      Row bob = rows.get(1);
      assertEquals(2, bob.getInt(0));
      assertEquals(200, bob.getInt(2));
      assertEquals(2L, bob.getLong(3)); // created
      assertEquals(2L, bob.getLong(4)); // updated
    } finally {
      spark.stop();
    }
  }

  @Test
  public void testTblPropertiesOverridesCatalogDefault() {
    // Catalog-level enable_stable_row_ids NOT SET (defaults to false),
    // TBLPROPERTIES overrides to true
    SparkSession spark =
        SparkSession.builder()
            .appName("lance-cdf-config-test-override")
            .master("local")
            .config(
                "spark.sql.catalog." + catalogName, "org.lance.spark.LanceNamespaceSparkCatalog")
            .config("spark.sql.catalog." + catalogName + ".impl", "dir")
            .config("spark.sql.catalog." + catalogName + ".root", tempDir.toString())
            .getOrCreate();

    try {
      spark.sql("CREATE NAMESPACE IF NOT EXISTS " + catalogName + ".default");
      String tableName = "cdf_cfg_" + UUID.randomUUID().toString().replace("-", "");
      String fqn = catalogName + ".default." + tableName;

      // CREATE TABLE with TBLPROPERTIES overriding catalog default (false -> true)
      spark.sql(
          String.format(
              "CREATE TABLE %s (id INT NOT NULL, name STRING, value INT) "
                  + "TBLPROPERTIES ('enable_stable_row_ids' = 'true')",
              fqn));

      // v2: Insert
      spark.sql(String.format("INSERT INTO %s VALUES (1, 'Alice', 100), (2, 'Bob', 200)", fqn));

      // v3: Update
      spark.sql(String.format("UPDATE %s SET value = value + 10 WHERE id = 1", fqn));

      // Verify version columns are populated
      List<Row> rows =
          spark
              .sql(
                  String.format(
                      "SELECT id, name, value, _row_created_at_version, _row_last_updated_at_version "
                          + "FROM %s ORDER BY id",
                      fqn))
              .collectAsList();

      assertEquals(2, rows.size());

      // Alice: updated in v3 — created tracks actual insert version (v2)
      Row alice = rows.get(0);
      assertEquals(1, alice.getInt(0));
      assertEquals(110, alice.getInt(2));
      assertEquals(2L, alice.getLong(3)); // created
      assertEquals(3L, alice.getLong(4)); // updated

      // Bob: untouched after fragment rewrite — reports actual insert version (v2)
      Row bob = rows.get(1);
      assertEquals(2, bob.getInt(0));
      assertEquals(200, bob.getInt(2));
      assertEquals(2L, bob.getLong(3)); // created
      assertEquals(2L, bob.getLong(4)); // updated
    } finally {
      spark.stop();
    }
  }

  @Test
  public void testManifestTrustedOverCatalogDefaultAndStaleConfig() throws Exception {
    // Catalog default is enable_stable_row_ids=true, but the table is created with false.
    SparkSession spark =
        SparkSession.builder()
            .appName("lance-cdf-config-test-manifest-truth")
            .master("local")
            .config(
                "spark.sql.catalog." + catalogName, "org.lance.spark.LanceNamespaceSparkCatalog")
            .config("spark.sql.catalog." + catalogName + ".impl", "dir")
            .config("spark.sql.catalog." + catalogName + ".root", tempDir.toString())
            .config("spark.sql.catalog." + catalogName + ".enable_stable_row_ids", "true")
            .getOrCreate();

    try {
      spark.sql("CREATE NAMESPACE IF NOT EXISTS " + catalogName + ".default");
      String tableName = "manifest_false_" + UUID.randomUUID().toString().replace("-", "");
      String fqn = catalogName + ".default." + tableName;
      Identifier ident = Identifier.of(new String[] {"default"}, tableName);
      TableCatalog catalog =
          (TableCatalog) spark.sessionState().catalogManager().catalog(catalogName);

      spark.sql(
          String.format(
              "CREATE TABLE %s (id INT NOT NULL, value INT) "
                  + "TBLPROPERTIES ('enable_stable_row_ids' = 'false')",
              fqn));
      spark.sql(String.format("INSERT INTO %s VALUES (1, 10), (2, 20)", fqn));

      // Inject a contradicting stale config entry into the dataset config.
      LanceDataset loaded = (LanceDataset) catalog.loadTable(ident);
      try (Dataset ds = Utils.openDatasetBuilder(loaded.readOptions()).build()) {
        assertFalse(ds.hasStableRowIds());
        Map<String, String> stale = new HashMap<>(ds.getConfig());
        stale.put(LanceSparkCatalogConfig.TABLE_OPT_ENABLE_STABLE_ROW_IDS, "true");
        ds.updateConfig(stale);
      }

      spark.sql("REFRESH TABLE " + fqn);
      assertEquals(
          "false",
          spark
              .sql(String.format("SHOW TBLPROPERTIES %s ('enable_stable_row_ids')", fqn))
              .first()
              .getString(1));

      // UPDATE must trust the manifest (false), not the stale config or catalog default (true).
      spark.sql(String.format("UPDATE %s SET value = 15 WHERE id = 1", fqn));
      try (Dataset ds = Utils.openDatasetBuilder(loaded.readOptions()).build()) {
        assertFalse(ds.hasStableRowIds());
      }

      // REPLACE TABLE without enable_stable_row_ids must preserve manifest state (false),
      // even though the catalog default is true.
      spark.sql(String.format("REPLACE TABLE %s USING lance AS SELECT 1 AS id, 99 AS value", fqn));
      try (Dataset ds = Utils.openDatasetBuilder(loaded.readOptions()).build()) {
        assertFalse(ds.hasStableRowIds());
      }
      spark.sql("REFRESH TABLE " + fqn);
      assertEquals(
          "false",
          spark
              .sql(String.format("SHOW TBLPROPERTIES %s ('enable_stable_row_ids')", fqn))
              .first()
              .getString(1));

      // Explicitly contradicting REPLACE TABLE (false -> true) is rejected.
      assertThrows(
          UnsupportedOperationException.class,
          () ->
              spark.sql(
                  String.format(
                      "REPLACE TABLE %s USING lance "
                          + "TBLPROPERTIES ('enable_stable_row_ids' = 'true') "
                          + "AS SELECT 1 AS id, 100 AS value",
                      fqn)));
    } finally {
      spark.stop();
    }
  }

  @Test
  public void testManifestTrueTrustedOverFalseDefaultAndStaleConfig() throws Exception {
    // Catalog default is false, table is created with enable_stable_row_ids=true.
    SparkSession spark =
        SparkSession.builder()
            .appName("lance-cdf-config-test-manifest-true")
            .master("local")
            .config(
                "spark.sql.catalog." + catalogName, "org.lance.spark.LanceNamespaceSparkCatalog")
            .config("spark.sql.catalog." + catalogName + ".impl", "dir")
            .config("spark.sql.catalog." + catalogName + ".root", tempDir.toString())
            .getOrCreate();

    try {
      spark.sql("CREATE NAMESPACE IF NOT EXISTS " + catalogName + ".default");
      String tableName = "manifest_true_" + UUID.randomUUID().toString().replace("-", "");
      String fqn = catalogName + ".default." + tableName;
      Identifier ident = Identifier.of(new String[] {"default"}, tableName);
      TableCatalog catalog =
          (TableCatalog) spark.sessionState().catalogManager().catalog(catalogName);

      spark.sql(
          String.format(
              "CREATE TABLE %s (id INT NOT NULL, value INT) "
                  + "TBLPROPERTIES ('enable_stable_row_ids' = 'true')",
              fqn));
      spark.sql(String.format("INSERT INTO %s VALUES (1, 10), (2, 20)", fqn));
      long rowIdBefore =
          spark.sql(String.format("SELECT _rowid FROM %s WHERE id = 1", fqn)).first().getLong(0);

      // Inject a contradicting stale config entry into the dataset config.
      LanceDataset loaded = (LanceDataset) catalog.loadTable(ident);
      try (Dataset ds = Utils.openDatasetBuilder(loaded.readOptions()).build()) {
        assertTrue(ds.hasStableRowIds());
        Map<String, String> stale = new HashMap<>(ds.getConfig());
        stale.put(LanceSparkCatalogConfig.TABLE_OPT_ENABLE_STABLE_ROW_IDS, "false");
        ds.updateConfig(stale);
      }

      spark.sql("REFRESH TABLE " + fqn);
      assertEquals(
          "true",
          spark
              .sql(String.format("SHOW TBLPROPERTIES %s ('enable_stable_row_ids')", fqn))
              .first()
              .getString(1));

      // UPDATE must trust the manifest (true) and preserve _rowid and version tracking.
      spark.sql(String.format("UPDATE %s SET value = 15 WHERE id = 1", fqn));
      Row updated =
          spark
              .sql(
                  String.format(
                      "SELECT _rowid, _row_created_at_version, _row_last_updated_at_version "
                          + "FROM %s WHERE id = 1",
                      fqn))
              .first();
      assertEquals(rowIdBefore, updated.getLong(0));
      assertEquals(2L, updated.getLong(1));
      assertTrue(updated.getLong(2) > 2L);

      // REPLACE TABLE without enable_stable_row_ids preserves manifest state (true)
      // even though the catalog default is false.
      spark.sql(String.format("REPLACE TABLE %s USING lance AS SELECT 1 AS id, 99 AS value", fqn));
      try (Dataset ds = Utils.openDatasetBuilder(loaded.readOptions()).build()) {
        assertTrue(ds.hasStableRowIds());
      }
      spark.sql("REFRESH TABLE " + fqn);
      assertEquals(
          "true",
          spark
              .sql(String.format("SHOW TBLPROPERTIES %s ('enable_stable_row_ids')", fqn))
              .first()
              .getString(1));

      // Explicitly contradicting REPLACE TABLE (true -> false) is rejected.
      assertThrows(
          UnsupportedOperationException.class,
          () ->
              spark.sql(
                  String.format(
                      "REPLACE TABLE %s USING lance "
                          + "TBLPROPERTIES ('enable_stable_row_ids' = 'false') "
                          + "AS SELECT 1 AS id, 100 AS value",
                      fqn)));
    } finally {
      spark.stop();
    }
  }
}
