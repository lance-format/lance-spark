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

import org.lance.WriteParams;
import org.lance.spark.LanceSparkWriteOptions;
import org.lance.spark.clustering.WriteKind;
import org.lance.spark.clustering.WriteLayout;
import org.lance.spark.utils.BlobSourceContext;
import org.lance.spark.write.metric.LanceWriteMetrics;

import org.apache.spark.sql.connector.distributions.Distribution;
import org.apache.spark.sql.connector.expressions.SortOrder;
import org.apache.spark.sql.connector.metric.CustomMetric;
import org.apache.spark.sql.connector.write.BatchWrite;
import org.apache.spark.sql.connector.write.RequiresDistributionAndOrdering;
import org.apache.spark.sql.connector.write.SupportsTruncate;
import org.apache.spark.sql.connector.write.Write;
import org.apache.spark.sql.connector.write.WriteBuilder;
import org.apache.spark.sql.connector.write.streaming.StreamingWrite;
import org.apache.spark.sql.types.StructType;

import java.util.Collections;
import java.util.List;
import java.util.Map;

/**
 * Spark write implementation for Lance tables.
 *
 * <p>When the table is partitioned, this write asks Spark to distribute and sort the input rows by
 * the table's {@link WriteLayout} and rolls fragments where the layout's key changes. This keeps
 * each Lance fragment within one partition, which is the prerequisite for Storage-Partitioned Joins
 * (SPJ) on the read path.
 */
public class SparkWrite implements Write, RequiresDistributionAndOrdering {
  private final LanceSparkWriteOptions writeOptions;
  private final StructType schema;

  /** Returns the write options used by this SparkWrite. Visible for testing. */
  LanceSparkWriteOptions getWriteOptions() {
    return writeOptions;
  }

  private final boolean overwrite;

  /**
   * Initial storage options fetched from namespace.describeTable() on the driver. These are passed
   * to workers so they can reuse the credentials without calling describeTable again.
   */
  private final Map<String, String> initialStorageOptions;

  /** Namespace configuration for credential refresh on workers. */
  private final String namespaceImpl;

  private final Map<String, String> namespaceProperties;
  private final List<String> tableId;
  private final boolean managedVersioning;
  private final StagedCommit stagedCommit;

  private final WriteLayout layout;

  /** Per-source blob credential/open contexts keyed by source dataset URI. */
  private final Map<String, BlobSourceContext> blobSourceContexts;

  SparkWrite(
      StructType schema,
      LanceSparkWriteOptions writeOptions,
      boolean overwrite,
      Map<String, String> initialStorageOptions,
      String namespaceImpl,
      Map<String, String> namespaceProperties,
      List<String> tableId,
      boolean managedVersioning,
      StagedCommit stagedCommit,
      WriteLayout layout,
      Map<String, BlobSourceContext> blobSourceContexts) {
    this.schema = schema;
    this.writeOptions = writeOptions;
    this.overwrite = overwrite;
    this.initialStorageOptions = initialStorageOptions;
    this.namespaceImpl = namespaceImpl;
    this.namespaceProperties = namespaceProperties;
    this.tableId = tableId;
    this.managedVersioning = managedVersioning;
    this.stagedCommit = stagedCommit;
    this.layout = layout;
    this.blobSourceContexts =
        blobSourceContexts == null ? Collections.emptyMap() : blobSourceContexts;
  }

  @Override
  public Distribution requiredDistribution() {
    return layout.distribution();
  }

  @Override
  public SortOrder[] requiredOrdering() {
    return layout.ordering();
  }

  @Override
  public boolean distributionStrictlyRequired() {
    return layout.distributionStrictlyRequired();
  }

  /** Not {@code @Override}: also compiled against Spark 3.4, which lacks this method. */
  public long advisoryPartitionSizeInBytes() {
    return layout.advisoryPartitionSizeInBytes();
  }

  @Override
  public CustomMetric[] supportedCustomMetrics() {
    return LanceWriteMetrics.allMetrics();
  }

  @Override
  public BatchWrite toBatch() {
    return new LanceBatchWrite(
        schema,
        writeOptions,
        overwrite,
        initialStorageOptions,
        namespaceImpl,
        namespaceProperties,
        tableId,
        managedVersioning,
        stagedCommit,
        layout.keyFunction(),
        blobSourceContexts);
  }

  @Override
  public StreamingWrite toStreaming() {
    throw new UnsupportedOperationException();
  }

  /** Spark write builder. */
  public static class SparkWriteBuilder implements SupportsTruncate, WriteBuilder {
    private final LanceSparkWriteOptions writeOptions;
    private final StructType schema;
    private boolean overwrite = false;
    private StagedCommit stagedCommit;

    /**
     * Initial storage options fetched from namespace.describeTable() on the driver. These are
     * passed to workers so they can reuse the credentials without calling describeTable again.
     */
    private final Map<String, String> initialStorageOptions;

    /** Namespace configuration for credential refresh on workers. */
    private final String namespaceImpl;

    private final Map<String, String> namespaceProperties;
    private final List<String> tableId;
    private final boolean managedVersioning;
    private final WriteLayout layout;
    private final Map<String, BlobSourceContext> blobSourceContexts;

    /** Default INSERT layout without reading the table; clustered-table callers pass theirs. */
    public SparkWriteBuilder(
        StructType schema,
        LanceSparkWriteOptions writeOptions,
        Map<String, String> initialStorageOptions,
        String namespaceImpl,
        Map<String, String> namespaceProperties,
        List<String> tableId,
        boolean managedVersioning) {
      this(
          schema,
          writeOptions,
          initialStorageOptions,
          namespaceImpl,
          namespaceProperties,
          tableId,
          managedVersioning,
          WriteLayout.defaultFor(WriteKind.INSERT),
          Collections.emptyMap());
    }

    public SparkWriteBuilder(
        StructType schema,
        LanceSparkWriteOptions writeOptions,
        Map<String, String> initialStorageOptions,
        String namespaceImpl,
        Map<String, String> namespaceProperties,
        List<String> tableId,
        boolean managedVersioning,
        WriteLayout layout,
        Map<String, BlobSourceContext> blobSourceContexts) {
      this.schema = schema;
      this.writeOptions = writeOptions;
      this.initialStorageOptions = initialStorageOptions;
      this.namespaceImpl = namespaceImpl;
      this.namespaceProperties = namespaceProperties;
      this.tableId = tableId;
      this.managedVersioning = managedVersioning;
      this.layout = layout;
      this.blobSourceContexts =
          blobSourceContexts == null ? Collections.emptyMap() : blobSourceContexts;
    }

    public void setStagedCommit(StagedCommit stagedCommit) {
      this.stagedCommit = stagedCommit;
    }

    @Override
    public Write build() {
      LanceSparkWriteOptions options =
          !overwrite
              ? writeOptions
              : writeOptions.toBuilder().writeMode(WriteParams.WriteMode.OVERWRITE).build();

      return new SparkWrite(
          schema,
          options,
          overwrite,
          initialStorageOptions,
          namespaceImpl,
          namespaceProperties,
          tableId,
          managedVersioning,
          stagedCommit,
          layout,
          blobSourceContexts);
    }

    @Override
    public WriteBuilder truncate() {
      this.overwrite = true;
      return this;
    }
  }
}
