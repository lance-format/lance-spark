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

import org.lance.CommitBuilder;
import org.lance.Dataset;
import org.lance.FragmentMetadata;
import org.lance.Transaction;
import org.lance.namespace.LanceNamespace;
import org.lance.namespace.model.DeregisterTableRequest;
import org.lance.operation.Operation;
import org.lance.operation.Overwrite;
import org.lance.spark.LanceRuntime;
import org.lance.spark.LanceSparkCatalogConfig;
import org.lance.spark.TransactionProperties;
import org.lance.spark.clustering.ClusteringDefinition;
import org.lance.spark.clustering.ClusteringSchemes;
import org.lance.spark.clustering.TableContext;
import org.lance.spark.utils.FileFormatVersionResolver;

import org.apache.arrow.vector.types.pojo.Schema;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Holds the state needed to commit a staged table operation (CREATE, REPLACE, CREATE_OR_REPLACE).
 * This is created eagerly in the catalog's stage methods so that schema-only operations (no data
 * written) can still commit successfully. Writers update fragments/schema via setters. Staged
 * commits always use Overwrite operation.
 */
public class StagedCommit {
  private static final Logger LOG = LoggerFactory.getLogger(StagedCommit.class);

  private static final String NO_DATASET_URI = null;
  private static final List<FragmentMetadata> NO_INITIAL_FRAGMENTS = Collections.emptyList();

  // The catalog always resolves a concrete true/false before constructing
  // StagedCommitOptions, so there is no null/unset state in the staged path.
  // The non-staged path (LanceBatchWrite) uses boxed Boolean because null means
  // "user didn't specify" and lets lance-core inherit the flag from the manifest.
  private boolean enableStableRowIds;
  private String fileFormatVersion;
  private final String existingDatasetFileFormatVersion;
  private Map<String, String> transactionProperties = Collections.emptyMap();

  public void setTransactionProperties(Map<String, String> properties) {
    this.transactionProperties = TransactionProperties.snapshot(properties);
  }

  private List<FragmentMetadata> fragments;
  private Schema schema;
  private ClusteringDefinition clusteringDefinition;

  /** Dataset for existing tables. Empty for new tables (staged create). */
  private final Optional<Dataset> dataset;

  // For new tables - info needed to create the dataset at commit time
  private final String datasetUri;
  private final Map<String, String> storageOptions;
  private final Map<String, String> tableProperties;

  private final boolean isNewTable;
  private final LanceNamespace namespace;
  private final List<String> tableId;
  private final boolean managedVersioning;

  /** Creates a StagedCommit for an existing table (REPLACE or CREATE_OR_REPLACE on existing). */
  public static StagedCommit forExistingTable(
      final Dataset dataset, final Schema schema, final StagedCommitOptions options) {
    return new StagedCommit(
        Optional.of(dataset), NO_INITIAL_FRAGMENTS, schema, NO_DATASET_URI, options);
  }

  /** Creates a StagedCommit for a new table (CREATE or CREATE_OR_REPLACE on non-existing). */
  public static StagedCommit forNewTable(
      final Schema schema, final String datasetUri, final StagedCommitOptions options) {
    return new StagedCommit(Optional.empty(), NO_INITIAL_FRAGMENTS, schema, datasetUri, options);
  }

  private StagedCommit(
      final Optional<Dataset> dataset,
      final List<FragmentMetadata> fragments,
      final Schema schema,
      final String datasetUri,
      final StagedCommitOptions options) {
    this.dataset = dataset;
    this.fragments = new ArrayList<>(fragments);
    this.schema = schema;
    this.datasetUri = datasetUri;
    this.storageOptions = new HashMap<>(options.getStorageOptions());
    this.storageOptions.keySet().removeIf(TransactionProperties::isOption);
    this.tableProperties = options.getTableProperties();
    this.isNewTable = datasetUri != null;
    this.enableStableRowIds =
        dataset.map(Dataset::hasStableRowIds).orElseGet(options::isEnableStableRowIds);
    this.fileFormatVersion = options.getFileFormatVersion();
    this.existingDatasetFileFormatVersion =
        dataset.map(Dataset::getLanceFileFormatVersion).orElse(null);
    this.namespace = options.getNamespace();
    this.tableId = options.getTableId();
    this.managedVersioning = options.isManagedVersioning();
  }

  public void setFragments(List<FragmentMetadata> fragments) {
    this.fragments = fragments;
  }

  public void setSchema(Schema schema) {
    this.schema = schema;
  }

  public boolean isEnableStableRowIds() {
    return enableStableRowIds;
  }

  public boolean isNewTable() {
    return isNewTable;
  }

  public void setEnableStableRowIds(boolean enableStableRowIds) {
    validateEnableStableRowIds(enableStableRowIds);
    this.enableStableRowIds = enableStableRowIds;
  }

  public void validateEnableStableRowIds(boolean requested) {
    if (!isNewTable && this.enableStableRowIds != requested) {
      throw new UnsupportedOperationException(
          "Cannot change "
              + LanceSparkCatalogConfig.TABLE_OPT_ENABLE_STABLE_ROW_IDS
              + " from "
              + this.enableStableRowIds
              + " to "
              + requested
              + " when replacing an existing table. "
              + LanceSparkCatalogConfig.TABLE_OPT_ENABLE_STABLE_ROW_IDS
              + " is immutable on existing tables.");
    }
  }

  public void setFileFormatVersion(String fileFormatVersion) {
    this.fileFormatVersion = fileFormatVersion;
  }

  /** Sets the definition to register once the table is committed; null when it has none. */
  public void setClusteringDefinition(ClusteringDefinition clusteringDefinition) {
    this.clusteringDefinition = clusteringDefinition;
  }

  /**
   * Merges additional storage options into this staged commit's storage options, for options that
   * were not yet known when this {@code StagedCommit} was constructed.
   *
   * @param extra additional storage options to merge in; a no-op when null or empty. Keys in {@code
   *     extra} take precedence over any existing entry with the same key.
   */
  public void mergeStorageOptions(Map<String, String> extra) {
    if (extra != null && !extra.isEmpty()) {
      this.storageOptions.putAll(extra);
    }
  }

  /** Returns the current storage options. Visible for testing. */
  Map<String, String> getStorageOptions() {
    return storageOptions;
  }

  /** Returns the file format version currently set, or null for Lance's default. */
  String getFileFormatVersion() {
    return fileFormatVersion;
  }

  /**
   * Returns the physical data-file version to write for fragments produced for this staged commit:
   * the explicit version if set, otherwise a compatible version resolved from the existing
   * dataset's default and target schema.
   */
  String getFragmentFileFormatVersion() {
    if (fileFormatVersion != null) {
      return fileFormatVersion;
    }
    return FileFormatVersionResolver.resolveForDataFiles(schema, existingDatasetFileFormatVersion);
  }

  /**
   * Performs the actual commit using the stored dataset and fragments, then gives {@code table} the
   * clustering of the statement: a replaced table first loses what providers kept on it.
   */
  public void commit(final TableContext table) {
    final Dataset committed;
    try {
      committed = dataset.isPresent() ? commitExistingTable() : commitNewTable();
    } catch (IllegalArgumentException e) {
      if (fileFormatVersion == null) {
        throw e;
      }
      throw new IllegalArgumentException(
          "Failed to commit table with file_format_version '"
              + fileFormatVersion
              + "': "
              + e.getMessage(),
          e);
    }
    try (Dataset ignored = committed) {
      final Dataset cleared = ClusteringSchemes.clearDefinitions(table, committed);
      try {
        registerClusteringDefinition(table, cleared);
      } finally {
        if (cleared != committed) {
          cleared.close();
        }
      }
    }
  }

  private Dataset commitNewTable() {
    final Overwrite operation =
        Overwrite.builder()
            .fragments(fragments)
            .schema(schema)
            .configUpsertValues(tableProperties)
            .build();
    final CommitBuilder builder =
        new CommitBuilder(datasetUri, LanceRuntime.allocator()).writeParams(storageOptions);
    if (enableStableRowIds) {
      builder.useStableRowIds(true);
    }
    if (fileFormatVersion != null) {
      builder.storageFormat(fileFormatVersion);
    }
    applyManagedVersioning(builder);
    try (Transaction txn =
        new Transaction.Builder()
            .operation(operation)
            .transactionProperties(transactionProperties)
            .build()) {
      return builder.execute(txn);
    }
  }

  private Dataset commitExistingTable() {
    final Dataset ds = dataset.get();
    final String uri = ds.uri();
    final long version = ds.version();
    ds.close();

    final Overwrite operation =
        Overwrite.builder()
            .fragments(fragments)
            .schema(schema)
            .configUpsertValues(tableProperties)
            .build();
    final CommitBuilder builder =
        new CommitBuilder(uri, LanceRuntime.allocator()).writeParams(storageOptions);
    builder.useStableRowIds(enableStableRowIds);
    if (fileFormatVersion != null) {
      builder.storageFormat(fileFormatVersion);
    }
    applyManagedVersioning(builder);
    return commitOperation(builder, version, operation, transactionProperties);
  }

  private void registerClusteringDefinition(final TableContext table, final Dataset committed) {
    if (clusteringDefinition != null) {
      final Dataset registered = clusteringDefinition.register(table, committed);
      if (registered != committed) {
        registered.close();
      }
    }
  }

  private void applyManagedVersioning(final CommitBuilder builder) {
    if (managedVersioning) {
      builder.namespaceClient(namespace).tableId(tableId).namespaceClientManagedVersioning(true);
    }
  }

  private static Dataset commitOperation(
      final CommitBuilder builder,
      final long readVersion,
      final Operation operation,
      final Map<String, String> transactionProperties) {
    try (Transaction txn =
        new Transaction.Builder()
            .readVersion(readVersion)
            .operation(operation)
            .transactionProperties(transactionProperties)
            .build()) {
      return builder.execute(txn);
    }
  }

  /** Closes the dataset without committing. Used for abort scenarios. */
  public void close() {
    dataset.ifPresent(Dataset::close);
  }

  /**
   * Aborts the staged operation by closing the dataset and deregistering the table if it was newly
   * created.
   */
  public void abort() {
    close();
    if (isNewTable && namespace != null) {
      DeregisterTableRequest req = new DeregisterTableRequest();
      tableId.forEach(req::addIdItem);
      try {
        namespace.deregisterTable(req);
      } catch (Exception e) {
        LOG.warn(
            "Failed to deregister table {} during abort. Manual cleanup may be required.",
            tableId,
            e);
      }
    }
  }
}
