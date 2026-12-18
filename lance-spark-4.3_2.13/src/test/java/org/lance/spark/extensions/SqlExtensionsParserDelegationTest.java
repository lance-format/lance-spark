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
package org.lance.spark.extensions;

import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.catalyst.parser.ParseException;
import org.apache.spark.sql.catalyst.parser.PositionalParameterContext;
import org.apache.spark.sql.catalyst.parser.SqlStatementSplitResult;
import org.apache.spark.sql.catalyst.plans.logical.LanceDropTag;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import scala.collection.immutable.List$;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;

/**
 * Verifies that the Lance SQL extensions parser stays transparent for plain Spark SQL. Every {@link
 * org.apache.spark.sql.catalyst.parser.ParserInterface} method the extension does not intercept has
 * to reach the delegate, otherwise enabling the extension breaks SQL that has nothing to do with
 * Lance.
 */
public class SqlExtensionsParserDelegationTest {

  private SparkSession spark;

  @BeforeEach
  public void setup() {
    spark =
        SparkSession.builder()
            .appName("lance-parser-delegation-test")
            .master("local[1]")
            .config(
                "spark.sql.extensions", "org.lance.spark.extensions.LanceSparkSessionExtensions")
            .config("spark.sql.catalog.lance", "org.lance.spark.LanceNamespaceSparkCatalog")
            .getOrCreate();
  }

  @AfterEach
  public void tearDown() throws IOException {
    if (spark != null) {
      spark.close();
    }
  }

  @Test
  public void testParameterizedQueryKeepsItsParameters() {
    List<Row> rows =
        spark.sql("select id from range(5) where id = ?", new Object[] {2}).collectAsList();

    Assertions.assertEquals(1, rows.size());
    Assertions.assertEquals(2L, rows.get(0).getLong(0));
  }

  @Test
  public void testInvalidSqlPreservesParseError() {
    Assertions.assertThrows(
        ParseException.class, () -> spark.sessionState().sqlParser().parsePlan("SELECT (1 + )"));
    Assertions.assertThrows(
        ParseException.class, () -> spark.sql("SELECT (? + )", new Object[] {2}));
  }

  @Test
  public void testRejectsPartialExtensionCommands() throws Exception {
    var parser = spark.sessionState().sqlParser();
    var params = new PositionalParameterContext(List$.MODULE$.empty());
    String drop = "ALTER TABLE t DROP TAG ";
    for (String sql :
        List.of(
            drop + "stable-old", drop + "stable!", "VACUUM t WITH (before_version = 7) DRY RUN")) {
      Assertions.assertThrows(ParseException.class, () -> parser.parsePlan(sql));
      Assertions.assertThrows(
          ParseException.class, () -> parser.parsePlanWithParameters(sql, params));
    }
    for (String tag : List.of("stable-old", "stable!")) {
      String sql = drop + "`" + tag + "`;  ";
      Assertions.assertEquals(tag, ((LanceDropTag) parser.parsePlan(sql)).tagName());
      Assertions.assertEquals(
          tag, ((LanceDropTag) parser.parsePlanWithParameters(sql, params)).tagName());
    }
  }

  @Test
  public void testRoutineParamIsDelegated() throws Exception {
    StructType params = spark.sessionState().sqlParser().parseRoutineParam("x INT, y STRING");

    Assertions.assertEquals(2, params.size());
    Assertions.assertEquals("x", params.fields()[0].name());
    Assertions.assertEquals("y", params.fields()[1].name());
  }

  @Test
  public void testTableNameTimeTravelReadsTheVersion(@TempDir Path tempDir) {
    String path = tempDir.resolve("versions.lance").toString();
    spark.range(2).write().format("lance").save(path);
    spark.range(2, 5).write().format("lance").mode("append").save(path);

    Assertions.assertEquals(2, spark.read().table("lance.`" + path + "`@v1").count());
    Assertions.assertEquals(5, spark.read().table("lance.`" + path + "`").count());
  }

  @Test
  public void testSplitStatementsIsDelegated() {
    SqlStatementSplitResult result =
        spark.sessionState().sqlParser().splitStatements("SELECT 1; SELECT ';'; SELECT 3");

    Assertions.assertEquals(2, result.completeStatements().size());
    Assertions.assertEquals("SELECT ';'", result.completeStatements().apply(1).statement());
  }
}
