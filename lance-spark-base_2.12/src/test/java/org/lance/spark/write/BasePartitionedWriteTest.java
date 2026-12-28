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

import org.lance.spark.LanceRuntime;
import org.lance.spark.clustering.ClusteringKeys;
import org.lance.spark.clustering.ClusteringSchemes;
import org.lance.spark.clustering.ClusteringSchemesTest.TestProvider;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.connector.expressions.Transform;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Integration test verifying that writes with identity sharding produce fragments where data is
 * clustered by the sharding column. When the number of Spark write tasks exceeds the number of
 * distinct sharding values, each fragment contains exactly one sharding value.
 */
public abstract class BasePartitionedWriteTest {
  protected String catalogName = "lance_part_write_test";
  protected SparkSession spark;

  @TempDir Path tempDir;

  @BeforeEach
  public void setup() {
    Path rootPath = tempDir.resolve(UUID.randomUUID().toString());
    rootPath.toFile().mkdirs();
    String testRoot = rootPath.toString();
    spark =
        SparkSession.builder()
            .appName("lance-partitioned-write-test")
            .master("local[4]")
            .config(
                "spark.sql.catalog." + catalogName, "org.lance.spark.LanceNamespaceSparkCatalog")
            .config(
                "spark.sql.extensions", "org.lance.spark.extensions.LanceSparkSessionExtensions")
            .config("spark.sql.catalog." + catalogName + ".impl", "dir")
            .config("spark.sql.catalog." + catalogName + ".root", testRoot)
            .config("spark.sql.catalog." + catalogName + ".single_level_ns", "true")
            .getOrCreate();
  }

  @AfterEach
  public void tearDown() throws IOException {
    if (spark != null) {
      spark.close();
    }
  }

  @Test
  public void testHashCollisionsBreakSinglePartitionPerFragment() {
    // Force only 2 shuffle partitions so many distinct partition values MUST hash-collide
    // into the same Spark write task. ClusteredDistribution is typically satisfied by hash
    // partitioning, so with (distinct values) > (shuffle partitions) collisions are
    // unavoidable. AQE coalesce is disabled to keep the 2-partition shape deterministic.
    spark.conf().set("spark.sql.shuffle.partitions", "2");
    spark.conf().set("spark.sql.adaptive.coalescePartitions.enabled", "false");

    String tableName = "part_collide_" + UUID.randomUUID().toString().replace("-", "");
    String fullTable = catalogName + ".default." + tableName;

    spark.sql(
        String.format(
            "CREATE TABLE %s (id INT, region STRING, value DOUBLE) USING lance "
                + "PARTITIONED BY (region)",
            fullTable));

    // 20 distinct regions into 2 buckets => some task will receive multiple regions.
    // Rows-per-region is tiny so all rows in a task comfortably fit in a single fragment —
    // that fragment will therefore span several distinct region values, violating the
    // "one value per fragment" guarantee that SPJ relies on.
    StringBuilder values = new StringBuilder();
    int numRegions = 20;
    int rowsPerRegion = 2;
    for (int r = 0; r < numRegions; r++) {
      String region = "region_" + r;
      for (int i = 0; i < rowsPerRegion; i++) {
        if (values.length() > 0) {
          values.append(",");
        }
        int id = r * rowsPerRegion + i;
        values.append(String.format("(%d, '%s', %f)", id, region, id * 1.5));
      }
    }
    spark.sql(String.format("INSERT INTO %s (id, region, value) VALUES %s", fullTable, values));

    Dataset<Row> fragRegions =
        spark.sql(
            String.format(
                "SELECT _fragid, COUNT(DISTINCT region) AS distinct_regions "
                    + "FROM %s GROUP BY _fragid",
                fullTable));

    List<Row> rows = fragRegions.collectAsList();
    assertFalse(rows.isEmpty(), "Should have at least one fragment");

    // Correctness claim: each fragment holds exactly one region — even under forced
    // hash collisions. This only holds because the writer rolls a fresh fragment at
    // every partition-value transition in the sorted stream; `Distributions.clustered`
    // alone does not imply one-value-per-fragment.
    for (Row row : rows) {
      long distinctRegions = row.getLong(1);
      assertEquals(
          1,
          distinctRegions,
          String.format(
              "Fragment %d contains %d distinct regions — writer failed to roll on "
                  + "partition-value boundary",
              row.getInt(0), distinctRegions));
    }
  }

  @Test
  public void testSecondShardingKeyLeavesNoTableBehind() {
    String table =
        catalogName + ".default.two_keys_" + UUID.randomUUID().toString().replace("-", "");
    assertThrows(
        UnsupportedOperationException.class,
        () ->
            spark.sql(
                String.format(
                    "CREATE TABLE %s (id INT, region STRING) USING lance PARTITIONED BY (id, region)",
                    table)));
    assertFalse(spark.catalog().tableExists(table));

    spark.sql(String.format("CREATE TABLE %s (id INT, region STRING) USING lance", table));
    spark.sql(String.format("INSERT INTO %s VALUES (1, 'east')", table));
    assertThrows(
        UnsupportedOperationException.class,
        () ->
            spark.sql(
                String.format(
                    "CREATE OR REPLACE TABLE %s USING lance PARTITIONED BY (id, region) AS "
                        + "SELECT 2 AS id, 'west' AS region",
                    table)));
    List<Row> rows = spark.table(table).collectAsList();
    assertEquals(1, rows.size());
    assertEquals(1, rows.get(0).getInt(0));
    assertEquals("east", rows.get(0).getString(1));
  }

  @Test
  public void testReplacedTableIsShardedByItsOwnKey() {
    // A single write task receives every region, so only rolling a fragment at each change of the
    // sharding key keeps one region per fragment.
    spark.conf().set("spark.sql.shuffle.partitions", "1");
    String table =
        catalogName + ".default.replace_key_" + UUID.randomUUID().toString().replace("-", "");
    spark.sql(
        String.format(
            "CREATE TABLE %s (id INT, kind STRING) USING lance PARTITIONED BY (kind)", table));
    // The new table has no kind column, so its rows can only be sharded by its own key.
    spark.sql(
        String.format(
            "CREATE OR REPLACE TABLE %s USING lance PARTITIONED BY (region) AS "
                + "SELECT CAST(id AS INT) AS id, CONCAT('region_', id %% 4) AS region "
                + "FROM range(40)",
            table));
    List<Row> fragments =
        spark
            .sql(
                String.format(
                    "SELECT _fragid, COUNT(DISTINCT region) FROM %s GROUP BY _fragid", table))
            .collectAsList();
    assertEquals(4, fragments.size());
    fragments.forEach(fragment -> assertEquals(1L, fragment.getLong(1)));
  }

  @Test
  public void testWriteWithoutPartitionColumnNoDistribution() {
    String tableName = "no_part_write_" + UUID.randomUUID().toString().replace("-", "");
    String fullTable = catalogName + ".default." + tableName;

    // Create table without Spark partitioning/sharding.
    spark.sql(
        String.format(
            "CREATE TABLE %s (id INT, region STRING, value DOUBLE) USING lance", fullTable));

    // Insert data
    String values =
        IntStream.range(0, 20)
            .mapToObj(
                i -> {
                  String region = i % 2 == 0 ? "east" : "west";
                  return String.format("(%d, '%s', %f)", i, region, i * 1.5);
                })
            .collect(Collectors.joining(","));
    spark.sql(String.format("INSERT INTO %s (id, region, value) VALUES %s", fullTable, values));

    // Just verify data was written correctly — no clustering guarantee
    Dataset<Row> result = spark.sql("SELECT * FROM " + fullTable);
    assertEquals(20, result.count());
  }

  @Test
  public void testNewTablesGoToTheNamedClusteringScheme() {
    String prefix =
        catalogName + ".default.scheme_" + UUID.randomUUID().toString().replace("-", "");
    String keyed = "CREATE TABLE %s (id INT, region STRING) USING lance PARTITIONED BY (region)%s";
    String plain = "CREATE TABLE %s (id INT, region STRING) USING lance%s";
    String named = " TBLPROPERTIES ('clustering_scheme' = '" + TestProvider.NAME + "'%s)";
    String builtIn = ClusteringSchemes.defaultProvider().name();

    // The named provider gets the keys, whether PARTITIONED BY or partition_by gives them.
    spark.sql(String.format(keyed, prefix + "_a", String.format(named, "")));
    Transform[] fromClause = TestProvider.lastKeys;
    TestProvider.registered = false;
    spark.sql(
        String.format(plain, prefix + "_b", String.format(named, ", 'partition_by' = 'REGION'")));
    assertArrayEquals(fromClause, TestProvider.lastKeys);
    // Transforms the built-in provider lacks reach the named one from either place too.
    String timed = "CREATE TABLE %s (id INT, ts TIMESTAMP) USING lance%s%s";
    spark.sql(
        String.format(
            timed, prefix + "_y", " PARTITIONED BY (years(ts))", String.format(named, "")));
    String years = ClusteringKeys.render(TestProvider.lastKeys);
    spark.sql(
        String.format(
            timed, prefix + "_z", "", String.format(named, ", 'partition_by' = '" + years + "'")));
    assertEquals("years(ts)", ClusteringKeys.render(TestProvider.lastKeys));
    // So do buckets of several columns and integers of ten digits.
    String wide = "bucket(4, id, region), big(1000000000, id)";
    spark.sql(
        String.format(
            plain, prefix + "_v", " PARTITIONED BY (" + wide + ")" + String.format(named, "")));
    Transform[] wideFromClause = TestProvider.lastKeys;
    spark.sql(
        String.format(
            plain, prefix + "_w", String.format(named, ", 'partition_by' = '" + wide + "'")));
    assertArrayEquals(wideFromClause, TestProvider.lastKeys);
    // It registers the table; the keys are not stored as table properties.
    assertTrue(TestProvider.registered);
    try (org.lance.Dataset dataset = open(prefix + "_b")) {
      assertFalse(dataset.getConfig().containsKey(ClusteringKeys.PARTITION_BY));
    }

    // A statement that names no provider gets the session's.
    TestProvider.lastKeys = null;
    spark.conf().set(ClusteringSchemes.DEFAULT_SCHEME_CONF, TestProvider.NAME);
    try {
      // CTAS lays out its rows by the definition: one task, a fragment per region.
      spark.conf().set("spark.sql.shuffle.partitions", "1");
      spark.sql(
          String.format(
              "CREATE TABLE %s_c USING lance PARTITIONED BY (region) AS SELECT * FROM VALUES"
                  + " (1, 'east'), (2, 'west'), (3, 'east'), (4, 'west') AS v(id, region)",
              prefix));
      assertArrayEquals(fromClause, TestProvider.lastKeys);
      List<Row> fragments =
          spark
              .sql("SELECT _fragid, COUNT(DISTINCT region) FROM " + prefix + "_c GROUP BY _fragid")
              .collectAsList();
      assertEquals(2, fragments.size());
      fragments.forEach(fragment -> assertEquals(1L, fragment.getLong(1)));

      // A table replaced by one with keys stays with the built-in provider that shards it.
      spark.sql(
          String.format(
              keyed, prefix + "_d", " TBLPROPERTIES ('clustering_scheme' = '" + builtIn + "')"));
      TestProvider.lastKeys = null;
      spark.sql(
          String.format(
              "CREATE OR REPLACE TABLE %s_d USING lance PARTITIONED BY (bucket(4, id)) AS"
                  + " SELECT 1 AS id, 'east' AS region",
              prefix));
      assertNull(TestProvider.lastKeys);
      Map<String, String> shown = shownProperties(prefix + "_d");
      assertEquals(builtIn, shown.get("clustering_scheme"));
      assertEquals("bucket(4, id)", shown.get("partition_by"));

      // A statement without keys looks up no provider, so a default that is not installed
      // leaves plain tables alone.
      spark.conf().set(ClusteringSchemes.DEFAULT_SCHEME_CONF, "no.such.provider");
      spark.sql(String.format(plain, prefix + "_e", ""));
      assertFalse(shownProperties(prefix + "_e").containsKey("clustering_scheme"));
    } finally {
      spark.conf().unset(ClusteringSchemes.DEFAULT_SCHEME_CONF);
    }

    // Each of these fails before anything is created.
    String failed = prefix + "_f";
    assertFails(String.format(plain, failed, String.format(named, "")), "no keys");
    assertFails(
        String.format(keyed, failed, " TBLPROPERTIES ('clustering_scheme' = 'no.such')"),
        "no.such");
    assertFails(
        String.format(keyed, failed, " TBLPROPERTIES ('partition_by' = 'id')"),
        "different partition keys");
    assertFails(
        String.format(plain, failed, " TBLPROPERTIES ('partition_by' = 'regoin')"), "regoin");
    assertFalse(spark.catalog().tableExists(failed));
  }

  @Test
  public void testNamedProviderOrganizesItsTableUntilReplaced() {
    String table = catalogName + ".default.owned_" + UUID.randomUUID().toString().replace("-", "");
    String shufflePartitions = spark.conf().get("spark.sql.shuffle.partitions");
    spark.conf().set("spark.sql.shuffle.partitions", "1");
    try {
      spark.sql(
          "CREATE TABLE "
              + table
              + " USING lance PARTITIONED BY (region) TBLPROPERTIES ('clustering_scheme' = '"
              + TestProvider.NAME
              + "') AS SELECT * FROM VALUES (1, 'east'), (2, 'west') AS v(id, region)");
      TestProvider.LOAD_CALLS.set(0);
      // One task writes both regions; the provider's layout still gives each its own fragments.
      spark.sql(
          "INSERT INTO "
              + table
              + " SELECT CAST(id AS INT), IF(id % 2 = 0, 'east', 'west') FROM range(4, 8, 1, 1)");
      assertTrue(TestProvider.LOAD_CALLS.get() > 0);
      // So do the rows a MERGE inserts, which go through the row-level write.
      spark.sql(
          "MERGE INTO "
              + table
              + " t USING (SELECT * FROM VALUES (1, 'east'), (8, 'east'), (9, 'west')"
              + " AS v(id, region)) s ON t.id = s.id"
              + " WHEN MATCHED THEN DELETE WHEN NOT MATCHED THEN INSERT *");
      assertEquals(7, spark.table(table).count());
      assertEquals(
          0,
          spark
              .sql(
                  "SELECT _fragid FROM "
                      + table
                      + " GROUP BY _fragid HAVING count(DISTINCT region) > 1")
              .count());
      assertEquals(TestProvider.NAME, shownProperties(table).get("clustering_scheme"));
      assertEquals("region", shownProperties(table).get("partition_by"));

      // Replaced by a table with keys, it stays with its provider without naming it.
      spark.sql(
          "CREATE OR REPLACE TABLE "
              + table
              + " USING lance PARTITIONED BY (kind) AS SELECT 1 AS id, 'a' AS kind");
      assertEquals(TestProvider.NAME, shownProperties(table).get("clustering_scheme"));
      assertEquals("kind", shownProperties(table).get("partition_by"));

      // Replaced by a table without keys, it is a plain table, which no provider is asked about.
      spark.sql("CREATE OR REPLACE TABLE " + table + " USING lance AS SELECT 2 AS id");
      TestProvider.LOAD_CALLS.set(0);
      spark.sql("INSERT INTO " + table + " SELECT 3 AS id");
      assertEquals(2, spark.table(table).count());
      assertEquals(0, TestProvider.LOAD_CALLS.get());
      try (org.lance.Dataset replaced = open(table)) {
        assertFalse(replaced.getTableMetadata().containsKey(TestProvider.KEY_COLUMN));
      }
      assertFalse(shownProperties(table).containsKey("clustering_scheme"));
      assertFalse(shownProperties(table).containsKey("partition_by"));
    } finally {
      spark.conf().set("spark.sql.shuffle.partitions", shufflePartitions);
    }
  }

  @Test
  public void testPartitionKeysAreSetOnlyWhenATableIsCreated() {
    String table = catalogName + ".default.keys_" + UUID.randomUUID().toString().replace("-", "");
    spark.sql(
        String.format(
            "CREATE TABLE %s (id INT, region STRING) USING lance PARTITIONED BY (region)", table));
    String alter = "ALTER TABLE " + table + " ";
    for (String change :
        new String[] {
          "SET TBLPROPERTIES ('partition_by' = 'id')",
          "UNSET TBLPROPERTIES ('partition_by')",
          "SET TBLPROPERTIES ('clustering_scheme' = 'org.lance.spark.sharding')"
        }) {
      assertFails(alter + change, "can only be set when a table is created or replaced");
    }
  }

  private void assertFails(String sql, String message) {
    Exception e = assertThrows(Exception.class, () -> spark.sql(sql));
    assertTrue(e.getMessage().contains(message), e.getMessage());
  }

  private Map<String, String> shownProperties(String table) {
    return spark.sql("SHOW TBLPROPERTIES " + table).collectAsList().stream()
        .collect(Collectors.toMap(row -> row.getString(0), row -> row.getString(1)));
  }

  private org.lance.Dataset open(String table) {
    String location =
        spark
            .sql("DESCRIBE TABLE EXTENDED " + table)
            .filter("col_name = 'Location'")
            .first()
            .getString(1);
    return org.lance.Dataset.open().allocator(LanceRuntime.allocator()).uri(location).build();
  }
}
