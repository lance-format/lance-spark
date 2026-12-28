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

import org.lance.Dataset;
import org.lance.Transaction;
import org.lance.namespace.LanceNamespace;
import org.lance.spark.read.LanceInputPartition;
import org.lance.spark.read.LanceSplit;
import org.lance.spark.utils.Optional;
import org.lance.spark.utils.Utils;

import org.apache.arrow.memory.BufferAllocator;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.Serializable;
import java.net.URL;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

public class TestUtils {
  public static Map<String, String> readTransactionProperties(LanceSparkReadOptions readOptions) {
    try (Dataset dataset = Utils.openDatasetBuilder(readOptions).build();
        Transaction transaction = dataset.readTransaction().orElseThrow(AssertionError::new)) {
      return transaction.transactionProperties().orElse(Collections.emptyMap());
    }
  }

  public static boolean hasStableRowIds(LanceSparkReadOptions readOptions) {
    try (Dataset dataset = Utils.openDatasetBuilder(readOptions).build()) {
      return dataset.hasStableRowIds();
    }
  }

  /**
   * Temporarily sets or clears {@link LanceSparkCatalogConfig#TEST_DEFAULT_STABLE_ROW_IDS_PROPERTY}
   * for {@code action}. Callers should annotate their test class or method with
   * {@code @ResourceLock(Resources.SYSTEM_PROPERTIES)}.
   */
  public static void withDefaultStableRowIdsProperty(String value, Runnable action) {
    String previous =
        System.getProperty(LanceSparkCatalogConfig.TEST_DEFAULT_STABLE_ROW_IDS_PROPERTY);
    try {
      if (value == null) {
        System.clearProperty(LanceSparkCatalogConfig.TEST_DEFAULT_STABLE_ROW_IDS_PROPERTY);
      } else {
        System.setProperty(LanceSparkCatalogConfig.TEST_DEFAULT_STABLE_ROW_IDS_PROPERTY, value);
      }
      action.run();
    } finally {
      if (previous == null) {
        System.clearProperty(LanceSparkCatalogConfig.TEST_DEFAULT_STABLE_ROW_IDS_PROPERTY);
      } else {
        System.setProperty(LanceSparkCatalogConfig.TEST_DEFAULT_STABLE_ROW_IDS_PROPERTY, previous);
      }
    }
  }

  public static class TestTable1Config {
    public static final String dbPath;
    public static final String datasetName = "test_dataset1";
    public static final String datasetUri;
    public static final List<List<Long>> expectedValues =
        Arrays.asList(
            Arrays.asList(0L, 0L, 0L, 0L),
            Arrays.asList(1L, 2L, 3L, -1L),
            Arrays.asList(2L, 4L, 6L, -2L),
            Arrays.asList(3L, 6L, 9L, -3L));
    public static final List<List<Long>> expectedValuesWithRowId =
        Arrays.asList(
            Arrays.asList(0L, 0L, 0L, 0L, 0L),
            Arrays.asList(1L, 2L, 3L, -1L, 1L),
            Arrays.asList(2L, 4L, 6L, -2L, (1L << 32) + 0L),
            Arrays.asList(3L, 6L, 9L, -3L, (1L << 32) + 1L));
    public static final List<List<Long>> expectedValuesWithRowAddress =
        Arrays.asList(
            Arrays.asList(0L, 0L, 0L, 0L, 0L),
            Arrays.asList(1L, 2L, 3L, -1L, 1L),
            Arrays.asList(2L, 4L, 6L, -2L, (1L << 32) + 0L),
            Arrays.asList(3L, 6L, 9L, -3L, (1L << 32) + 1L));
    // For the copy written by writeWithStableRowIds: Lance reads the row version columns only from
    // a table with stable row ids, which this table does not have.
    public static final List<List<Long>> expectedValuesWithCdfVersionColumns =
        Arrays.asList(
            Arrays.asList(0L, 0L, 0L, 0L, 1L, 1L),
            Arrays.asList(1L, 2L, 3L, -1L, 1L, 1L),
            Arrays.asList(2L, 4L, 6L, -2L, 1L, 1L),
            Arrays.asList(3L, 6L, 9L, -3L, 1L, 1L));
    public static final LanceSparkReadOptions readOptions;

    public static final StructType schema =
        new StructType(
            new StructField[] {
              DataTypes.createStructField("x", DataTypes.LongType, true),
              DataTypes.createStructField("y", DataTypes.LongType, true),
              DataTypes.createStructField("b", DataTypes.LongType, true),
              DataTypes.createStructField("c", DataTypes.LongType, true),
            });

    public static final LanceInputPartition inputPartition;

    static {
      URL resource = TestUtils.class.getResource("/example_db");
      if (resource != null) {
        dbPath = resource.toString();
      } else {
        throw new IllegalArgumentException("example_db not found in resources directory");
      }
      datasetUri = getDatasetUri(dbPath, datasetName);
      readOptions = LanceSparkReadOptions.from(datasetUri);
      inputPartition =
          new LanceInputPartition(
              schema,
              0 /* partitionId */,
              new LanceSplit(Arrays.asList(0, 1)),
              readOptions,
              Optional.empty() /* whereCondition */,
              Optional.empty() /* limit */,
              Optional.empty() /* offset */,
              Optional.empty() /* topNSortOrders */,
              Optional.empty() /* pushedAggregation */,
              "test" /* scanId */,
              null /* initialStorageOptions */,
              null /* namespaceImpl */,
              null /* namespaceProperties */,
              null /* partitionKeyRow */);
    }

    /**
     * Writes the rows of this table to {@code uri} in one commit with stable row ids, so every row
     * is created and last updated at version 1.
     */
    public static void writeWithStableRowIds(SparkSession spark, String uri) {
      List<Row> rows =
          expectedValues.stream()
              .map(values -> RowFactory.create(values.toArray()))
              .collect(Collectors.toList());
      spark
          .createDataFrame(rows, schema)
          .write()
          .format(LanceDataSource.name)
          .option(LanceSparkCatalogConfig.TABLE_OPT_ENABLE_STABLE_ROW_IDS, "true")
          .save(uri);
    }
  }

  /** Serializes and deserializes {@code value}, as Spark does when it ships it between JVMs. */
  @SuppressWarnings("unchecked")
  public static <T extends Serializable> T roundTrip(T value)
      throws IOException, ClassNotFoundException {
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    try (ObjectOutputStream output = new ObjectOutputStream(bytes)) {
      output.writeObject(value);
    }
    try (ObjectInputStream input =
        new ObjectInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
      return (T) input.readObject();
    }
  }

  public static String getDatasetUri(String dbPath, String datasetUri) {
    StringBuilder sb = new StringBuilder().append(dbPath);
    if (!dbPath.endsWith("/")) {
      sb.append("/");
    }
    if (dbPath.equals(TestTable1Config.dbPath) && datasetUri.startsWith("test_dataset")) {
      return sb.append(datasetUri).append(".lance").toString();
    }
    return sb.append(datasetUri).toString();
  }

  public static void clearOpenTelemetry() {
    LanceRuntime.clearOpenTelemetry();
  }

  /**
   * A non-functional {@link LanceNamespace} stub for toBuilder identity and serialization tests:
   * assigned to the transient {@code LanceSparkWriteOptions#namespace} field before serialization,
   * it must be {@code null} after deserialization.
   */
  public static LanceNamespace stubNamespace() {
    return new LanceNamespace() {
      @Override
      public void initialize(Map<String, String> properties, BufferAllocator allocator) {}

      @Override
      public String namespaceId() {
        return "stub";
      }
    };
  }
}
