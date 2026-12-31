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
package org.lance.spark.read;

import org.lance.spark.LanceDataSource;
import org.lance.spark.LanceSparkReadOptions;
import org.lance.spark.TestUtils;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;

public abstract class BaseSparkConnectorReadWithRowIdTest {
  private static SparkSession spark;
  private static String dbPath;
  private static Dataset<Row> data;

  @BeforeAll
  static void setup() {
    spark =
        SparkSession.builder()
            .appName("spark-lance-connector-test")
            .master("local")
            .config("spark.sql.catalog.lance", "org.lance.spark.LanceNamespaceSparkCatalog")
            .getOrCreate();
    dbPath = TestUtils.TestTable1Config.dbPath;
    data =
        spark
            .read()
            .format(LanceDataSource.name)
            .option(
                LanceSparkReadOptions.CONFIG_DATASET_URI,
                TestUtils.getDatasetUri(dbPath, TestUtils.TestTable1Config.datasetName))
            .load();
  }

  @AfterAll
  static void tearDown() {
    if (spark != null) {
      spark.stop();
    }
  }

  private void validateData(Dataset<Row> data, List<List<Long>> expectedValues) {
    List<Row> rows = data.collectAsList();
    assertEquals(expectedValues.size(), rows.size());

    for (int i = 0; i < rows.size(); i++) {
      Row row = rows.get(i);
      List<Long> expectedRow = expectedValues.get(i);
      assertEquals(expectedRow.size(), row.size());

      for (int j = 0; j < expectedRow.size(); j++) {
        long expectedValue = expectedRow.get(j);
        long actualValue = row.getLong(j);
        assertEquals(expectedValue, actualValue, "Mismatch at row " + i + " column " + j);
      }
    }
  }

  @Test
  public void readAllWithoutRowId() {
    validateData(data, TestUtils.TestTable1Config.expectedValues);
  }

  @Test
  public void readAllWithRowId() {
    validateData(
        data.select("x", "y", "b", "c", "_rowid"),
        TestUtils.TestTable1Config.expectedValuesWithRowId);
  }

  @Test
  public void select() {
    validateData(
        data.select("y", "b", "_rowid"),
        TestUtils.TestTable1Config.expectedValuesWithRowId.stream()
            .map(row -> Arrays.asList(row.get(1), row.get(2), row.get(4)))
            .collect(Collectors.toList()));
  }

  @Test
  public void filterSelect() {
    validateData(
        data.select("y", "b", "_rowid").filter("y > 3"),
        TestUtils.TestTable1Config.expectedValuesWithRowId.stream()
            .map(
                row ->
                    Arrays.asList(
                        row.get(1),
                        row.get(2),
                        row.get(4))) // "y" is at index 1, "b" is at index 2, "_rowid" is at index 4
            .filter(row -> row.get(0) > 3)
            .collect(Collectors.toList()));
  }

  @Test
  public void filterSelectByRowId() {
    validateData(
        data.select("y", "b", "_rowid").filter("_rowid > 3"),
        TestUtils.TestTable1Config.expectedValuesWithRowId.stream()
            .map(
                row ->
                    Arrays.asList(
                        row.get(1),
                        row.get(2),
                        row.get(4))) // "y" is at index 1, "b" is at index 2, "_rowid" is at index 4
            .filter(row -> row.get(2) > 3)
            .collect(Collectors.toList()));
  }

  @Test
  public void orderByMetadataColumnsWithLimit() {
    List<List<Long>> expectedDesc =
        TestUtils.TestTable1Config.expectedValuesWithRowId.stream()
            .sorted((a, b) -> Long.compare(b.get(4), a.get(4)))
            .limit(2)
            .map(row -> Arrays.asList(row.get(0), row.get(4)))
            .collect(Collectors.toList());
    validateData(
        data.select("x", "_rowid").orderBy(data.col("_rowid").desc()).limit(2), expectedDesc);
    validateData(
        data.select("x", "_rowid").orderBy(data.col("_rowaddr").desc()).limit(2), expectedDesc);
    validateData(
        data.select("x", "_rowid")
            .orderBy(data.col("_fragid").desc(), data.col("_rowid").desc())
            .limit(2),
        expectedDesc);
    validateData(
        data.select("x", "_rowid")
            .orderBy(data.col("_fragid").asc(), data.col("_rowid").desc())
            .limit(2),
        Arrays.asList(Arrays.asList(1L, 1L), Arrays.asList(0L, 0L)));
  }

  @Test
  public void filterSelectByFragmentId() {
    validateData(
        data.select("x", "y").filter("_fragid = 0"),
        Arrays.asList(Arrays.asList(0L, 0L), Arrays.asList(1L, 2L)));
    validateData(
        data.select("x", "y").filter("_fragid = 1 AND y > 4"),
        Arrays.asList(Arrays.asList(3L, 6L)));
    assertEquals(0, data.select("x").filter("_fragid = 999").count());
  }

  @Test
  public void storedFragmentIdColumnShadowsMetadataColumn(@TempDir Path tempDir) {
    String storedUri = tempDir.resolve("stored_fragid.lance").toString();
    StructType storedSchema =
        new StructType().add("x", DataTypes.LongType).add("_fragid", DataTypes.IntegerType);
    spark
        .createDataFrame(
            Arrays.asList(RowFactory.create(1L, 99), RowFactory.create(2L, 100)), storedSchema)
        .coalesce(1)
        .write()
        .format(LanceDataSource.name)
        .save(storedUri);

    for (boolean arrowBatchReads : new boolean[] {false, true}) {
      Dataset<Row> stored =
          spark
              .read()
              .format(LanceDataSource.name)
              .option(
                  LanceSparkReadOptions.CONFIG_ARROW_BATCH_READS, Boolean.toString(arrowBatchReads))
              .load(storedUri);

      List<Row> all = stored.orderBy("x").collectAsList();
      assertEquals(2, all.size());
      assertEquals(99, all.get(0).getInt(1));
      assertEquals(100, all.get(1).getInt(1));

      List<Row> filtered = stored.filter("_fragid = 99").collectAsList();
      assertEquals(1, filtered.size());
      assertEquals(1L, filtered.get(0).getLong(0));
      assertEquals(99, filtered.get(0).getInt(1));

      List<Row> topN = stored.orderBy(stored.col("_fragid").desc()).limit(1).collectAsList();
      assertEquals(1, topN.size());
      assertEquals(2L, topN.get(0).getLong(0));
      assertEquals(100, topN.get(0).getInt(1));
    }
  }
}
