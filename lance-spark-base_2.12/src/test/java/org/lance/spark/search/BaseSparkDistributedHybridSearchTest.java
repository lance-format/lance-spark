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
package org.lance.spark.search;

import org.lance.spark.LanceSparkSQLProperties;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Integration tests for distributed hybrid search: {@link
 * LanceSparkSQLProperties#SEARCH_DISTRIBUTED_ENABLED} routes both sides of {@code HYBRID_SEARCH}
 * through distributed Spark tasks instead of the namespace {@code queryTable} endpoint.
 *
 * <p>The {@code lance_dist_hybrid} catalog rejects {@code queryTable} calls; the directory catalog
 * {@code lance_dist_hybrid_dir} serves them.
 */
public abstract class BaseSparkDistributedHybridSearchTest {
  private static final String QUERYLESS_CATALOG = "lance_dist_hybrid";
  private static final String DIR_CATALOG = "lance_dist_hybrid_dir";
  private SparkSession spark;

  @TempDir Path tempDir;

  @BeforeEach
  void setup() {
    spark =
        SparkSession.builder()
            .appName("lance-distributed-hybrid-search-test")
            .master("local[2]")
            .config(
                "spark.sql.catalog." + QUERYLESS_CATALOG,
                "org.lance.spark.LanceNamespaceSparkCatalog")
            .config(
                "spark.sql.catalog." + QUERYLESS_CATALOG + ".impl",
                QueryUnavailableNamespace.class.getName())
            .config(
                "spark.sql.catalog." + QUERYLESS_CATALOG + ".root", tempDir.resolve("a").toString())
            .config(
                "spark.sql.catalog." + DIR_CATALOG, "org.lance.spark.LanceNamespaceSparkCatalog")
            .config("spark.sql.catalog." + DIR_CATALOG + ".impl", "dir")
            .config("spark.sql.catalog." + DIR_CATALOG + ".root", tempDir.resolve("b").toString())
            .config(
                "spark.sql.extensions", "org.lance.spark.extensions.LanceSparkSessionExtensions")
            .getOrCreate();
    spark.sql("CREATE NAMESPACE " + QUERYLESS_CATALOG + ".default");
    spark.sql("CREATE NAMESPACE " + DIR_CATALOG + ".default");
  }

  @AfterEach
  void tearDown() throws IOException {
    if (spark != null) {
      spark.close();
    }
  }

  @Test
  void distributedFlagRoutesHybridSearch() {
    String table = createTable(QUERYLESS_CATALOG);
    // The positional form leaves search_columns out, so the full-text side has to find the
    // indexed column itself.
    String sql =
        String.format(
            "SELECT id FROM HYBRID_SEARCH('%s', array(0.0, 0.0, 0.0, 0.0), 'lance', 4) "
                + "ORDER BY _relevance_score DESC",
            table);

    spark.conf().set(LanceSparkSQLProperties.SEARCH_DISTRIBUTED_ENABLED, "false");
    Exception failure = assertThrows(Exception.class, () -> spark.sql(sql).collectAsList());
    assertTrue(
        rootMessage(failure).contains(QueryUnavailableNamespace.ERROR_MESSAGE),
        "default dispatch must reach the namespace queryTable: " + rootMessage(failure));

    spark.conf().set(LanceSparkSQLProperties.SEARCH_DISTRIBUTED_ENABLED, "true");
    assertEquals(Arrays.asList(1, 3, 2, 4), spark.sql(sql).as(Encoders.INT()).collectAsList());
  }

  @Test
  void distributedHybridSearchOnEmptyTableReturnsZeroRows() {
    String table = QUERYLESS_CATALOG + ".default.empty_hybrid";
    spark.sql(
        "CREATE TABLE "
            + table
            + " (id INT, body STRING, vector ARRAY<FLOAT>) USING lance "
            + "TBLPROPERTIES ('vector.arrow.fixed-size-list.size'='2')");
    spark.sql("ALTER TABLE " + table + " CREATE INDEX body_fts USING fts (body)");
    spark.conf().set(LanceSparkSQLProperties.SEARCH_DISTRIBUTED_ENABLED, "true");

    String sql = "SELECT id FROM HYBRID_SEARCH('" + table + "', array(0.0, 0.0), 'lance', 5)";
    assertTrue(spark.sql(sql).collectAsList().isEmpty());
  }

  @Test
  void distributedHybridSearchMatchesNamespaceRoute() {
    String table = createTable(DIR_CATALOG);
    String sql =
        String.format(
            "SELECT id, _distance, _score, _relevance_score FROM HYBRID_SEARCH('%s', "
                + "array(0.0, 0.0, 0.0, 0.0), 'lance', 4) "
                + "ORDER BY _relevance_score DESC, id",
            table);

    spark.conf().set(LanceSparkSQLProperties.SEARCH_DISTRIBUTED_ENABLED, "false");
    List<Row> namespaceRows = spark.sql(sql).collectAsList();
    spark.conf().set(LanceSparkSQLProperties.SEARCH_DISTRIBUTED_ENABLED, "true");
    List<Row> distributedRows = spark.sql(sql).collectAsList();

    assertEquals(namespaceRows.size(), distributedRows.size());
    for (int i = 0; i < namespaceRows.size(); i++) {
      Row expected = namespaceRows.get(i);
      Row actual = distributedRows.get(i);
      assertEquals(expected.getInt(0), actual.getInt(0), "row " + i);
      assertEquals(expected.isNullAt(1), actual.isNullAt(1), "distance of row " + i);
      // A row that only one side returned carries null for the other side's metric.
      assertEquals(expected.isNullAt(2), actual.isNullAt(2), "score of row " + i);
      for (int column = 1; column <= 3; column++) {
        if (!expected.isNullAt(column)) {
          assertEquals(
              expected.getFloat(column),
              actual.getFloat(column),
              1e-6f,
              "column " + column + " of row " + i);
        }
      }
    }
  }

  @Test
  void hybridSearchBreaksTiesByBestRankThenRowId() {
    Assumptions.assumeFalse(
        spark.version().startsWith("3.4."),
        "Spark 3.4 table-valued functions do not support named arguments");
    String table = DIR_CATALOG + ".default.dist_hybrid_tie";
    spark.sql(
        "CREATE TABLE "
            + table
            + " (id INT, body STRING, vector ARRAY<FLOAT>) USING lance "
            + "TBLPROPERTIES ('vector.arrow.fixed-size-list.size'='2')");
    // Separate inserts give ids 2, 3, 1 increasing Lance row ids, not business-id order.
    spark.sql("INSERT INTO " + table + " VALUES (2, 'lance spark', array(0.0, 1.0))");
    spark.sql("INSERT INTO " + table + " VALUES (3, 'spark spark spark', array(5.0, 5.0))");
    spark.sql("INSERT INTO " + table + " VALUES (1, 'lance spark', array(1.0, 0.0))");
    spark.sql("ALTER TABLE " + table + " CREATE INDEX body_fts USING fts (body)");
    spark.conf().set(LanceSparkSQLProperties.SEARCH_DISTRIBUTED_ENABLED, "true");

    List<Row> rows =
        spark
            .sql(
                "SELECT _rowid, _score, _relevance_score FROM HYBRID_SEARCH(table => '"
                    + table
                    + "', query_vector => array(0.0, 0.0), query => 'lance', "
                    + "search_columns => array('body'), candidates => 2, num_results => 3, "
                    + "with_row_id => true) ORDER BY (id = 3), _rowid")
            .collectAsList();

    assertEquals(3, rows.size());
    assertEquals(rows.get(1).getFloat(1), rows.get(0).getFloat(1), 1e-6f, "tied text scores");
    assertTrue(rows.get(0).getLong(0) < rows.get(1).getLong(0), "distinct tied row ids");
    assertEquals(2.0f / 60, rows.get(0).getFloat(2), 1e-6f);
    assertEquals(2.0f / 61, rows.get(1).getFloat(2), 1e-6f);
    assertTrue(rows.get(2).isNullAt(1), "id 3 does not match the text query");
    assertEquals(1.0f / 62, rows.get(2).getFloat(2), 1e-6f);

    // Candidate ids in rank order: vector [1, 2], text [3, 2].
    String page =
        "SELECT id FROM HYBRID_SEARCH(table => '"
            + table
            + "', query_vector => array(1.0, 0.0), query => 'spark', "
            + "search_columns => array('body'), candidates => 2, num_results => 2, rrf_k => ";
    // At rrf_k=1 all scores tie; at rrf_k=2 id 2 wins with 2/3 versus 1/2.
    assertEquals(Arrays.asList(3, 1), spark.sql(page + "1)").as(Encoders.INT()).collectAsList());
    assertEquals(Arrays.asList(2, 3), spark.sql(page + "2)").as(Encoders.INT()).collectAsList());
  }

  @Test
  void hybridSearchPreservesVectorDimensions() {
    String table = createTable(DIR_CATALOG);
    String sql =
        "SELECT vector FROM HYBRID_SEARCH('" + table + "', array(0.0, 0.0, 0.0, 0.0), 'lance', 4)";
    for (boolean distributed : new boolean[] {false, true}) {
      spark.conf().set(LanceSparkSQLProperties.SEARCH_DISTRIBUTED_ENABLED, distributed);
      assertEquals(
          4L,
          spark.sql(sql).schema().apply("vector").metadata().getLong("arrow.fixed-size-list.size"));
    }
  }

  @Test
  void distributedHybridSearchNamedArguments() {
    Assumptions.assumeFalse(
        spark.version().startsWith("3.4."),
        "Spark 3.4 table-valued functions do not support named arguments");
    String table = createTable(QUERYLESS_CATALOG);
    spark.conf().set(LanceSparkSQLProperties.SEARCH_DISTRIBUTED_ENABLED, "true");
    String call =
        String.format(
            "FROM HYBRID_SEARCH(table => '%s', query_vector => array(0.0, 0.0, 0.0, 0.0), "
                + "query => 'lance', search_columns => array('body'), "
                + "with_row_id => true, ",
            table);

    Dataset<Row> page =
        spark.sql(
            "SELECT * "
                + call
                + "columns => array('_score', 'id'), num_results => 2, "
                + "offset => 1, candidates => 4) ORDER BY _relevance_score DESC");
    assertEquals(
        Arrays.asList("_score", "id", "_distance", "_relevance_score", "_rowid"),
        Arrays.asList(page.columns()));
    List<Row> paged = page.collectAsList();
    assertEquals(
        Arrays.asList(3, 2),
        paged.stream().map(row -> row.<Integer>getAs("id")).collect(Collectors.toList()),
        "offset skips the best row");
    assertTrue(paged.get(0).<Long>getAs("_rowid") >= 0);

    List<Row> filtered =
        spark
            .sql(
                "SELECT id "
                    + call
                    + "num_results => 2, filter => 'array_has_any([id], [3, 4])', "
                    + "prefilter => true) "
                    + "ORDER BY _relevance_score DESC")
            .collectAsList();
    assertEquals(
        Arrays.asList(3, 4),
        filtered.stream().map(row -> row.getInt(0)).collect(Collectors.toList()),
        "the filter applies to both sides");

    IllegalArgumentException rejected =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                spark
                    .sql("SELECT id " + call + "num_results => 2, filter => 'id >= 3')")
                    .collectAsList());
    assertTrue(
        rejected.getMessage().contains("Distributed HYBRID_SEARCH with a filter requires"),
        rejected.getMessage());
  }

  @Test
  void emptyFilterIsEquivalentToOmittingIt() {
    Assumptions.assumeFalse(spark.version().startsWith("3.4."), "requires named arguments");
    String table = createTable(QUERYLESS_CATALOG);
    spark.conf().set(LanceSparkSQLProperties.SEARCH_DISTRIBUTED_ENABLED, "true");
    String sql =
        "SELECT id, _distance, _score, _relevance_score FROM HYBRID_SEARCH(table => '"
            + table
            + "', query_vector => array(0.0, 0.0, 0.0, 0.0), query => 'lance'";
    List<Row> expected = spark.sql(sql + ") ORDER BY id").collectAsList();
    assertEquals(4, expected.size());
    assertEquals(expected, spark.sql(sql + ", filter => '') ORDER BY id").collectAsList());
  }

  @Test
  void distributedHybridSearchStaysLocalWhenTheFlagIsClearedBeforePlanning() {
    String table = createTable(QUERYLESS_CATALOG);
    spark.conf().set(LanceSparkSQLProperties.SEARCH_DISTRIBUTED_ENABLED, "true");
    // The route is fixed when the statement is analyzed; the full-text scan is planned later.
    org.apache.spark.sql.Dataset<Row> result =
        spark.sql(
            String.format(
                "SELECT id FROM HYBRID_SEARCH('%s', array(0.0, 0.0, 0.0, 0.0), 'lance', 4) "
                    + "ORDER BY _relevance_score DESC",
                table));
    spark.conf().set(LanceSparkSQLProperties.SEARCH_DISTRIBUTED_ENABLED, "false");

    assertEquals(
        Arrays.asList(1, 3, 2, 4),
        result.collectAsList().stream().map(row -> row.getInt(0)).collect(Collectors.toList()),
        "the full-text side must not fall back to the namespace queryTable");
  }

  @Test
  void bothSidesReadTheSnapshotChosenDuringAnalysis() {
    String table = createTable(QUERYLESS_CATALOG);
    spark.conf().set(LanceSparkSQLProperties.SEARCH_DISTRIBUTED_ENABLED, "true");
    String sql =
        "SELECT id FROM HYBRID_SEARCH('"
            + table
            + "', array(0.0, 0.0, 0.0, 0.0), 'lance', 5) ORDER BY id";
    Dataset<Row> result = spark.sql(sql);
    result.queryExecution().optimizedPlan();
    spark.sql("INSERT INTO " + table + " VALUES (5, 'lance', array(0.0, 0.0, 0.0, 0.0))");

    assertEquals(Arrays.asList(1, 2, 3, 4), result.as(Encoders.INT()).collectAsList());
    assertEquals(Arrays.asList(1, 2, 3, 4, 5), spark.sql(sql).as(Encoders.INT()).collectAsList());
  }

  @Test
  void userRankColumnsDoNotAffectFusion() {
    String table = DIR_CATALOG + ".default.rank_names";
    spark.sql(
        "CREATE TABLE "
            + table
            + " (id INT, body STRING, vector ARRAY<FLOAT>, "
            + "_hybrid_vector_rank INT, rank INT, _RELEVANCE_SCORE FLOAT) USING lance "
            + "TBLPROPERTIES ('vector.arrow.fixed-size-list.size' = '2')");
    spark.sql(
        "INSERT INTO "
            + table
            + " VALUES (1, 'other', array(0.0, 0.0), 900, 800, 0.0), "
            + "(2, 'other', array(1.0, 1.0), 800, 700, 0.0), "
            + "(3, 'lance', array(3.0, 3.0), 700, 600, 0.0)");
    spark.sql("ALTER TABLE " + table + " CREATE INDEX body_fts USING fts (body)");
    String sql =
        "SELECT id, _hybrid_vector_rank, rank, _relevance_score FROM HYBRID_SEARCH('"
            + table
            + "', array(0.0, 0.0), 'lance', 3)";
    spark.conf().set(LanceSparkSQLProperties.SEARCH_DISTRIBUTED_ENABLED, "false");
    List<Row> expected = spark.sql(sql).collectAsList();
    assertEquals(3, expected.size());
    assertTrue(expected.stream().allMatch(row -> row.getFloat(3) > 0.0f));
    spark.conf().set(LanceSparkSQLProperties.SEARCH_DISTRIBUTED_ENABLED, "true");
    assertEquals(expected, spark.sql(sql).collectAsList());
  }

  @Test
  void defaultSearchColumnsIncludeNestedIndexes() {
    String table = QUERYLESS_CATALOG + ".default.nested";
    spark.sql(
        "CREATE TABLE "
            + table
            + " (id INT, title STRING, payload STRUCT<body:STRING>, "
            + "vector ARRAY<FLOAT>) USING lance TBLPROPERTIES ('vector.arrow.fixed-size-list.size'='2')");
    spark.sql(
        "INSERT INTO "
            + table
            + " VALUES (1, 'other', named_struct('body', 'lance'), "
            + "array(1.0, 1.0)), (2, 'lance', named_struct('body', 'other'), array(2.0, 2.0))");
    spark.sql("ALTER TABLE " + table + " CREATE INDEX title_fts USING fts (title)");
    spark.sql("ALTER TABLE " + table + " CREATE INDEX body_fts USING fts (payload.body)");
    spark.conf().set(LanceSparkSQLProperties.SEARCH_DISTRIBUTED_ENABLED, "true");
    String projection = "SELECT id, _score FROM HYBRID_SEARCH(";
    String suffix = ") WHERE _score IS NOT NULL ORDER BY id";
    List<Row> hits =
        spark
            .sql(projection + "'" + table + "', array(0.0, 0.0), 'lance', 2" + suffix)
            .collectAsList();
    assertEquals(
        Arrays.asList(1, 2), hits.stream().map(r -> r.getInt(0)).collect(Collectors.toList()));
    if (!spark.version().startsWith("3.4.")) {
      assertEquals(
          hits,
          spark
              .sql(
                  projection
                      + "table => '"
                      + table
                      + "', query_vector => "
                      + "array(0.0, 0.0), query => 'lance', search_columns => array(), num_results => 2"
                      + suffix)
              .collectAsList());
    }
  }

  @Test
  void defaultSearchColumnsUseRowGranularityNotColumnType() {
    String table = DIR_CATALOG + ".default.fts_granularity";
    spark.sql(
        "CREATE TABLE "
            + table
            + " (id INT, tags ARRAY<STRING>, words ARRAY<STRING>, "
            + "vector ARRAY<FLOAT>) USING lance TBLPROPERTIES ('vector.arrow.fixed-size-list.size'='2')");
    spark.sql(
        "INSERT INTO "
            + table
            + " VALUES (1, array('lance'), array('other'), array(0.0, 0.0)), "
            + "(2, array('other'), array('lance'), array(1.0, 1.0))");
    spark.sql("ALTER TABLE " + table + " CREATE INDEX tags_fts USING fts (tags)");
    spark.sql(
        "ALTER TABLE "
            + table
            + " CREATE INDEX words_fts USING fts (words) "
            + "WITH (document_granularity = 'list_element')");
    String sql =
        "SELECT id FROM HYBRID_SEARCH('"
            + table
            + "', array(0.0, 0.0), 'lance', 2) WHERE _score IS NOT NULL";
    for (boolean distributed : new boolean[] {false, true}) {
      spark.conf().set(LanceSparkSQLProperties.SEARCH_DISTRIBUTED_ENABLED, distributed);
      assertEquals(List.of(1), spark.sql(sql).as(Encoders.INT()).collectAsList());
    }
  }

  @Test
  void distributedHybridSearchWithoutFullTextIndexFails() {
    String fullName = QUERYLESS_CATALOG + ".default.dist_hybrid_no_index";
    spark.sql(
        String.format(
            "CREATE TABLE %s (id INT, body STRING, vector ARRAY<FLOAT>) USING lance "
                + "TBLPROPERTIES ('vector.arrow.fixed-size-list.size' = '4')",
            fullName));
    spark.sql(
        String.format(
            "INSERT INTO %s VALUES (1, 'lance vector search', array(0.0, 0.0, 0.0, 0.0))",
            fullName));
    spark.conf().set(LanceSparkSQLProperties.SEARCH_DISTRIBUTED_ENABLED, "true");

    Exception failure =
        assertThrows(
            Exception.class,
            () ->
                spark
                    .sql(
                        String.format(
                            "SELECT id FROM HYBRID_SEARCH('%s', "
                                + "array(0.0, 0.0, 0.0, 0.0), 'lance', 1)",
                            fullName))
                    .collectAsList());
    assertTrue(
        rootMessage(failure).contains("requires a full-text index"),
        "unexpected failure: " + rootMessage(failure));

    if (!spark.version().startsWith("3.4.")) {
      String invalid =
          "SELECT id FROM HYBRID_SEARCH(table => '"
              + fullName
              + "', query_vector => array(0.0, 0.0, 0.0, 0.0), query => 'lance', filter => 'id > 0')";
      Exception rejected = assertThrows(Exception.class, () -> spark.sql(invalid).collectAsList());
      assertTrue(
          rootMessage(rejected).contains("requires a full-text index"), rootMessage(rejected));
    }
  }

  /**
   * Four rows in two fragments. For the query vector at the origin and the text {@code 'lance'},
   * the vector side ranks the ids 1, 2, 4, 3 and the full-text side matches ids 1 and 3, with a
   * different term frequency in each.
   */
  private String createTable(String catalog) {
    String fullName = catalog + ".default.dist_hybrid";
    spark.sql(
        String.format(
            "CREATE TABLE %s (id INT, body STRING, vector ARRAY<FLOAT>) USING lance "
                + "TBLPROPERTIES ('vector.arrow.fixed-size-list.size' = '4')",
            fullName));
    spark.sql(
        String.format(
            "INSERT INTO %s VALUES "
                + "(1, 'lance lance vector search', array(0.0, 0.0, 0.0, 0.0)), "
                + "(2, 'spark connector table function', array(1.0, 1.0, 1.0, 1.0))",
            fullName));
    spark.sql(
        String.format(
            "INSERT INTO %s VALUES "
                + "(3, 'lance full text search engine', array(10.0, 10.0, 10.0, 10.0)), "
                + "(4, 'document about something else', array(5.0, 5.0, 5.0, 5.0))",
            fullName));
    spark.sql(
        String.format(
            "ALTER TABLE %s CREATE INDEX body_fts USING fts (body) WITH ("
                + "base_tokenizer='simple', language='English', max_token_length=40, "
                + "lower_case=true, stem=false, remove_stop_words=false, ascii_folding=false, "
                + "with_position=true)",
            fullName));
    return fullName;
  }

  private static String rootMessage(Throwable throwable) {
    Throwable root = throwable;
    while (root.getCause() != null) {
      root = root.getCause();
    }
    return String.valueOf(root.getMessage());
  }
}
