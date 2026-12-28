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
import org.lance.spark.utils.RowAddressUtils;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

public abstract class BaseSparkConnectorReadWithRowAddressTest {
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
  public void readAllWithoutRowAddr() {
    validateData(data, TestUtils.TestTable1Config.expectedValues);
  }

  @Test
  public void readAllWithRowAddr() {
    validateData(
        data.select("x", "y", "b", "c", "_rowaddr"),
        TestUtils.TestTable1Config.expectedValuesWithRowAddress);
  }

  @Test
  public void select() {
    validateData(
        data.select("y", "b", "_rowaddr"),
        TestUtils.TestTable1Config.expectedValuesWithRowAddress.stream()
            .map(row -> Arrays.asList(row.get(1), row.get(2), row.get(4)))
            .collect(Collectors.toList()));
  }

  @Test
  public void filterSelect() {
    validateData(
        data.select("y", "b", "_rowaddr").filter("y > 3"),
        TestUtils.TestTable1Config.expectedValuesWithRowAddress.stream()
            .map(
                row ->
                    Arrays.asList(
                        row.get(1),
                        row.get(2),
                        row.get(
                            4))) // "y" is at index 1, "b" is at index 2, "_rowaddr" is at index 4
            .filter(row -> row.get(0) > 3)
            .collect(Collectors.toList()));
  }

  @Test
  public void filterSelectByRowAddr() {
    validateData(
        data.select("y", "b", "_rowaddr").filter("_rowaddr > 3"),
        TestUtils.TestTable1Config.expectedValuesWithRowAddress.stream()
            .map(
                row ->
                    Arrays.asList(
                        row.get(1),
                        row.get(2),
                        row.get(
                            4))) // "y" is at index 1, "b" is at index 2, "_rowaddr" is at index 4
            .filter(row -> row.get(2) > 3)
            .collect(Collectors.toList()));
  }

  @Test
  public void testFragmentIdMatchesRowAddress() {
    List<Row> results =
        data.selectExpr(
                "_rowaddr", "_fragid", "shiftrightunsigned(_rowaddr, 32) as extracted_frag_id")
            .collectAsList();
    assertFalse(results.isEmpty(), "Should have results");

    for (Row row : results) {
      long rowAddr = row.getLong(0);
      int nativeFragId = row.getInt(1);
      long extractedFragId = row.getLong(2);

      assertEquals(
          nativeFragId,
          extractedFragId,
          String.format(
              "Extracted fragment ID (%d) should match native _fragid (%d) for rowaddr %d",
              extractedFragId, nativeFragId, rowAddr));
      assertEquals(
          nativeFragId,
          RowAddressUtils.extractFragmentId(rowAddr),
          String.format(
              "RowAddressUtils.extractFragmentId should match native _fragid (%d) for rowaddr %d",
              nativeFragId, rowAddr));
    }
  }
}
