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

import org.lance.spark.read.LanceScanBuilder;
import org.lance.spark.utils.BlobSourceContext;
import org.lance.spark.utils.BlobUtils;
import org.lance.spark.write.SparkPositionDeltaWriteBuilder;

import org.apache.spark.sql.connector.expressions.Expressions;
import org.apache.spark.sql.connector.expressions.NamedReference;
import org.apache.spark.sql.connector.read.ScanBuilder;
import org.apache.spark.sql.connector.write.DeltaWriteBuilder;
import org.apache.spark.sql.connector.write.LogicalWriteInfo;
import org.apache.spark.sql.connector.write.RowLevelOperation;
import org.apache.spark.sql.connector.write.SupportsDelta;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

public class LancePositionDeltaOperation
    implements RowLevelOperation, SupportsDelta, TransactionPropertiesOperation {
  private final Command command;
  private final StructType sparkSchema;
  private final LanceSparkReadOptions readOptions;

  /**
   * Initial storage options fetched from namespace.describeTable() on the driver. These are passed
   * to workers so they can reuse the credentials without calling describeTable again.
   */
  private final Map<String, String> initialStorageOptions;

  /** Namespace configuration for credential refresh on workers. */
  private final String namespaceImpl;

  private final Map<String, String> namespaceProperties;

  private final boolean managedVersioning;

  private final String fileFormatVersion;

  private final Map<String, String> tableProperties;

  private final boolean hasStableRowIds;

  private final Map<String, BlobSourceContext> blobSourceContexts;

  public LancePositionDeltaOperation(
      Command command,
      StructType sparkSchema,
      LanceSparkReadOptions readOptions,
      Map<String, String> initialStorageOptions,
      String namespaceImpl,
      Map<String, String> namespaceProperties,
      boolean managedVersioning,
      String fileFormatVersion,
      Map<String, String> tableProperties) {
    this(
        command,
        sparkSchema,
        readOptions,
        initialStorageOptions,
        namespaceImpl,
        namespaceProperties,
        managedVersioning,
        fileFormatVersion,
        tableProperties,
        LanceSparkCatalogConfig.requestedStableRowIds(tableProperties).orElse(false));
  }

  public LancePositionDeltaOperation(
      Command command,
      StructType sparkSchema,
      LanceSparkReadOptions readOptions,
      Map<String, String> initialStorageOptions,
      String namespaceImpl,
      Map<String, String> namespaceProperties,
      boolean managedVersioning,
      String fileFormatVersion,
      Map<String, String> tableProperties,
      boolean hasStableRowIds) {
    this(
        command,
        sparkSchema,
        readOptions,
        initialStorageOptions,
        namespaceImpl,
        namespaceProperties,
        managedVersioning,
        fileFormatVersion,
        tableProperties,
        hasStableRowIds,
        Collections.emptyMap(),
        Collections.emptyMap());
  }

  private LancePositionDeltaOperation(
      Command command,
      StructType sparkSchema,
      LanceSparkReadOptions readOptions,
      Map<String, String> initialStorageOptions,
      String namespaceImpl,
      Map<String, String> namespaceProperties,
      boolean managedVersioning,
      String fileFormatVersion,
      Map<String, String> tableProperties,
      boolean hasStableRowIds,
      Map<String, BlobSourceContext> blobSourceContexts,
      Map<String, String> transactionProperties) {
    this.command = command;
    this.sparkSchema = sparkSchema;
    this.readOptions = readOptions;
    this.initialStorageOptions = initialStorageOptions;
    this.namespaceImpl = namespaceImpl;
    this.namespaceProperties = namespaceProperties;
    this.managedVersioning = managedVersioning;
    this.fileFormatVersion = fileFormatVersion;
    this.tableProperties = tableProperties;
    this.hasStableRowIds = hasStableRowIds;
    this.blobSourceContexts = blobSourceContexts;
    this.transactionProperties = TransactionProperties.snapshot(transactionProperties);
  }

  public LancePositionDeltaOperation withBlobSourceContexts(
      Map<String, BlobSourceContext> contexts) {
    return new LancePositionDeltaOperation(
        command,
        sparkSchema,
        readOptions,
        initialStorageOptions,
        namespaceImpl,
        namespaceProperties,
        managedVersioning,
        fileFormatVersion,
        tableProperties,
        hasStableRowIds,
        contexts,
        transactionProperties);
  }

  private final Map<String, String> transactionProperties;

  public LancePositionDeltaOperation withTransactionProperties(Map<String, String> properties) {
    return new LancePositionDeltaOperation(
        command,
        sparkSchema,
        readOptions,
        initialStorageOptions,
        namespaceImpl,
        namespaceProperties,
        managedVersioning,
        fileFormatVersion,
        tableProperties,
        hasStableRowIds,
        blobSourceContexts,
        properties);
  }

  @Override
  public Command command() {
    return command;
  }

  @Override
  public ScanBuilder newScanBuilder(CaseInsensitiveStringMap caseInsensitiveStringMap) {
    return new LanceScanBuilder(
        sparkSchema, readOptions, initialStorageOptions, namespaceImpl, namespaceProperties);
  }

  @Override
  public DeltaWriteBuilder newWriteBuilder(LogicalWriteInfo logicalWriteInfo) {
    rejectBlobV2Descriptors(logicalWriteInfo.schema());
    // Mirror LanceDataset#newWriteBuilder: the option map has to go through fromOptions so that
    // catalog-level and per-write settings (max_row_per_file, use_large_var_types, batch_size, ...)
    // reach their typed Builder fields. Passing it to storageOptions alone left every typed field
    // at its default, so options that took effect on INSERT were dropped on UPDATE/DELETE/MERGE.
    Map<String, String> mergedOptions = new HashMap<>(readOptions.getStorageOptions());
    mergedOptions.putAll(logicalWriteInfo.options().asCaseSensitiveMap());
    // Internal-only option (see LanceBlobSourceContextRule); never forward it as a storage option.
    mergedOptions.remove(LanceConstant.BLOB_SOURCE_CONTEXTS_KEY);
    LanceSparkWriteOptions.Builder writeOptionsBuilder =
        LanceSparkWriteOptions.builder()
            .datasetUri(readOptions.getDatasetUri())
            .namespace(readOptions.getNamespace())
            .tableId(readOptions.getTableId())
            .catalogName(readOptions.getCatalogName())
            .indexCacheBackend(readOptions.getIndexCacheBackend())
            .metadataCacheBackend(readOptions.getMetadataCacheBackend())
            .fromOptions(mergedOptions);
    // Use the table's file format version unless the options set one explicitly.
    if (!mergedOptions.containsKey(LanceSparkWriteOptions.CONFIG_FILE_FORMAT_VERSION)
        && fileFormatVersion != null) {
      writeOptionsBuilder.fallbackFileFormatVersion(sparkSchema, fileFormatVersion);
    }
    if (!transactionProperties.isEmpty()) {
      writeOptionsBuilder.transactionProperties(transactionProperties);
    }
    LanceSparkWriteOptions writeOptions = writeOptionsBuilder.build();
    Map<String, BlobSourceContext> contexts =
        blobSourceContexts.isEmpty()
            ? BlobSourceContext.decodeFromWriteOptions(logicalWriteInfo.options())
            : blobSourceContexts;
    return new SparkPositionDeltaWriteBuilder(
        sparkSchema,
        writeOptions,
        initialStorageOptions,
        namespaceImpl,
        namespaceProperties,
        managedVersioning,
        readOptions.getTableId(),
        contexts,
        command == Command.DELETE);
  }

  /**
   * A blob v2 column accepts only BINARY on write. If a descriptor struct reaches the delta writer
   * it would serialize as opaque bytes and silently corrupt the column, so any row-level plan the
   * copy-through rewrite could not convert to copy tokens must fail here.
   */
  private void rejectBlobV2Descriptors(StructType writeSchema) {
    for (StructField tableField : sparkSchema.fields()) {
      if (!BlobUtils.isBlobV2SparkField(tableField)) {
        continue;
      }
      for (StructField writeField : writeSchema.fields()) {
        if (writeField.name().equals(tableField.name())
            && writeField.dataType() instanceof StructType) {
          throw new IllegalArgumentException(
              String.format(
                  "Cannot run this MERGE/UPDATE on Lance table %s: blob v2 column '%s' would "
                      + "receive descriptor structs instead of binary data. Assign the column "
                      + "directly from a blob v2 source column (deep copy) or omit it from the "
                      + "command",
                  readOptions.getDatasetUri(), tableField.name()));
        }
      }
    }
  }

  @Override
  public NamedReference[] rowId() {
    NamedReference rowAddr = Expressions.column(LanceConstant.ROW_ADDRESS);
    NamedReference rowId = Expressions.column(LanceConstant.ROW_ID);
    return new NamedReference[] {rowAddr, rowId};
  }

  @Override
  public NamedReference[] requiredMetadataAttributes() {
    NamedReference segmentId = Expressions.column(LanceConstant.FRAGMENT_ID);
    // Request CDF version columns on stable-row-ID tables so row-level commands (UPDATE, MERGE,
    // DELETE) referencing them can resolve them prior to SPARK-60673.
    if (hasStableRowIds) {
      return new NamedReference[] {
        segmentId,
        Expressions.column(LanceConstant.ROW_CREATED_AT_VERSION),
        Expressions.column(LanceConstant.ROW_LAST_UPDATED_AT_VERSION)
      };
    }
    return new NamedReference[] {segmentId};
  }

  @Override
  public boolean representUpdateAsDeleteAndInsert() {
    return false;
  }

  Map<String, BlobSourceContext> blobSourceContexts() {
    return blobSourceContexts;
  }
}
