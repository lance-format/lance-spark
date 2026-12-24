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
package org.lance.spark.join;

import org.lance.spark.LanceDataSource;
import org.lance.spark.LanceSparkReadOptions;
import org.lance.spark.TestUtils;

import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Integration tests for fragment-aware join optimization.
 *
 * <p>The optimization applies when the fragment ID can be extracted from both join keys: always for
 * {@code _rowaddr}, but for {@code _rowid} only when the table does not have stable row IDs.
 *
 * <p>The {@code base} and {@code stable} views hold the same rows ({@code x} = 0..3) without and
 * with stable row IDs. In {@code base}, rows 0 and 1 are in fragment 0 and rows 2 and 3 are in
 * fragment 1, so {@code _rowid} equals {@code x} only for the first two rows. In {@code stable},
 * {@code _rowid} equals {@code x} for every row.
 */
public abstract class BaseFragmentAwareJoinTest {
  private static SparkSession spark;

  @TempDir static Path tempDir;

  @BeforeAll
  static void setup() {
    spark =
        SparkSession.builder()
            .appName("fragment-aware-join-test")
            .master("local[4]")
            .config("spark.sql.catalog.lance", "org.lance.spark.LanceNamespaceSparkCatalog")
            .config(
                "spark.sql.extensions", "org.lance.spark.extensions.LanceSparkSessionExtensions")
            .getOrCreate();
    String stableUri = tempDir.resolve("stable.lance").toString();
    TestUtils.TestTable1Config.writeWithStableRowIds(spark, stableUri);
    createView("base", TestUtils.TestTable1Config.datasetUri);
    createView("stable", stableUri);
  }

  @AfterAll
  static void tearDown() {
    if (spark != null) {
      spark.stop();
    }
  }

  private static void createView(String name, String uri) {
    spark
        .read()
        .format(LanceDataSource.name)
        .option(LanceSparkReadOptions.CONFIG_DATASET_URI, uri)
        .load()
        .selectExpr("x", "_rowid", "_rowaddr", "_fragid")
        .createOrReplaceTempView(name);
  }

  /**
   * Checks whether the join is optimized, and that both of the columns it selects hold {@code
   * expected}.
   */
  private static void checkJoin(String query, boolean optimized, Long... expected) {
    String plan = spark.sql(query).queryExecution().optimizedPlan().toString();
    assertEquals(optimized, plan.contains("_lance_frag_id"), query + "\n" + plan);
    assertEquals(optimized, plan.contains("RepartitionByExpression"), query + "\n" + plan);

    List<Row> rows = spark.sql(query + " ORDER BY 2").collectAsList();
    for (int i = 0; i < 2; i++) {
      int column = i;
      assertEquals(
          Arrays.asList(expected),
          rows.stream().map(row -> row.getLong(column)).collect(Collectors.toList()),
          query);
    }
  }

  @Test
  public void testJoinOptimized() {
    checkJoin(
        "SELECT a.x, b.x FROM base a JOIN base b ON a._rowid = b._rowid", true, 0L, 1L, 2L, 3L);
    checkJoin(
        "SELECT /*+ FRAGMENT_AWARE_JOIN(b) */ a.x, b.x "
            + "FROM (SELECT x, _rowid AS id FROM base WHERE x > 1) a JOIN base b ON a.id = b._rowid",
        true,
        2L,
        3L);
    // _rowaddr encodes the fragment ID even with stable row IDs.
    checkJoin(
        "SELECT a.x, b.x FROM stable a JOIN stable b ON a._rowaddr = b._rowaddr",
        true,
        0L,
        1L,
        2L,
        3L);
    // Only a _rowid column of the stable table disables the optimization, not its other columns.
    checkJoin("SELECT a.x, b.x FROM stable a JOIN base b ON a.x = b._rowid", true, 0L, 1L);
  }

  @Test
  public void testJoinNotOptimized() {
    checkJoin("SELECT a.x, b.x FROM base a JOIN base b ON a.x = b.x", false, 0L, 1L, 2L, 3L);
    // A stable _rowid on either side of the join.
    checkJoin("SELECT a.x, b.x FROM stable a JOIN base b ON a._rowid = b._rowid", false, 0L, 1L);
    checkJoin(
        "SELECT /*+ FRAGMENT_AWARE_JOIN(b) */ a.x, b.x "
            + "FROM base a JOIN stable b ON a._rowid = b._rowid",
        false,
        0L,
        1L);
    // A stable _rowid traced through an alias, a union, and an aggregate.
    checkJoin(
        "SELECT a.id, b.x FROM (SELECT x AS id FROM base UNION SELECT _rowid FROM stable) a "
            + "JOIN base b ON a.id = b._rowid",
        false,
        0L,
        1L);
  }

  /** Without stable row IDs, _rowid equals _rowaddr and encodes the fragment ID. */
  @Test
  public void testFragmentIdExtraction() {
    List<Row> rows =
        spark
            .sql("SELECT _rowid, _rowaddr, _fragid, shiftright(_rowid, 32) FROM base")
            .collectAsList();
    assertEquals(4, rows.size());
    for (Row row : rows) {
      assertEquals(row.getLong(1), row.getLong(0));
      assertEquals(row.getInt(2), row.getLong(3));
      assertEquals(row.getInt(2), FragmentAwareJoinUtils.extractFragmentId(row.getLong(0)));
    }
  }
}
