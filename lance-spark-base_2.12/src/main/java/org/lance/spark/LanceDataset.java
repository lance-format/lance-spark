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
import org.lance.spark.clustering.ClusteringDefinition;
import org.lance.spark.clustering.ClusteringKeys;
import org.lance.spark.clustering.ClusteringScheme;
import org.lance.spark.clustering.ClusteringSchemes;
import org.lance.spark.clustering.TableContext;
import org.lance.spark.clustering.WriteKind;
import org.lance.spark.clustering.WriteLayout;
import org.lance.spark.internal.TransactionPropertiesWriteTable;
import org.lance.spark.read.LanceScanBuilder;
import org.lance.spark.utils.BlobSourceContext;
import org.lance.spark.utils.BlobUtils;
import org.lance.spark.utils.Utils;
import org.lance.spark.utils.VectorUtils;
import org.lance.spark.write.AddColumnsBackfillWrite;
import org.lance.spark.write.LanceWriteSchemaValidator;
import org.lance.spark.write.SparkWrite;
import org.lance.spark.write.StagedCommit;
import org.lance.spark.write.UpdateColumnsBackfillWrite;

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableSet;
import org.apache.spark.sql.connector.catalog.MetadataColumn;
import org.apache.spark.sql.connector.catalog.StagedTable;
import org.apache.spark.sql.connector.catalog.SupportsMetadataColumns;
import org.apache.spark.sql.connector.catalog.SupportsRead;
import org.apache.spark.sql.connector.catalog.Table;
import org.apache.spark.sql.connector.catalog.TableCapability;
import org.apache.spark.sql.connector.expressions.Transform;
import org.apache.spark.sql.connector.read.ScanBuilder;
import org.apache.spark.sql.connector.write.LogicalWriteInfo;
import org.apache.spark.sql.connector.write.WriteBuilder;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;
import org.apache.spark.sql.util.LanceArrowUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

/** Lance Spark Dataset. */
public class LanceDataset
    implements SupportsRead, TransactionPropertiesWriteTable, SupportsMetadataColumns, StagedTable {

  private static final Logger LOG = LoggerFactory.getLogger(LanceDataset.class);

  private static final Set<TableCapability> READ_ONLY_CAPABILITIES =
      ImmutableSet.of(TableCapability.BATCH_READ);

  private static final Set<TableCapability> CAPABILITIES =
      ImmutableSet.of(
          TableCapability.BATCH_READ, TableCapability.BATCH_WRITE, TableCapability.TRUNCATE);

  // Blob v2 is read as descriptor structs, but written as BINARY from sparkSchema.
  private static final Set<TableCapability> CAPABILITIES_WITH_BLOB_V2 =
      ImmutableSet.of(
          TableCapability.BATCH_READ,
          TableCapability.BATCH_WRITE,
          TableCapability.TRUNCATE,
          TableCapability.ACCEPT_ANY_SCHEMA);

  public static final MetadataColumn FRAGMENT_ID_COLUMN =
      new MetadataColumn() {
        @Override
        public String name() {
          return LanceConstant.FRAGMENT_ID;
        }

        @Override
        public DataType dataType() {
          return DataTypes.IntegerType;
        }

        @Override
        public boolean isNullable() {
          return false;
        }
      };

  public static final MetadataColumn ROW_ID_COLUMN =
      new MetadataColumn() {
        @Override
        public String name() {
          return LanceConstant.ROW_ID;
        }

        @Override
        public DataType dataType() {
          return DataTypes.LongType;
        }

        @Override
        public boolean isNullable() {
          return false;
        }
      };

  public static final MetadataColumn ROW_ADDRESS_COLUMN =
      new MetadataColumn() {
        @Override
        public String name() {
          return LanceConstant.ROW_ADDRESS;
        }

        @Override
        public DataType dataType() {
          return DataTypes.LongType;
        }

        @Override
        public boolean isNullable() {
          return false;
        }
      };

  public static final MetadataColumn ROW_LAST_UPDATED_AT_VERSION_COLUMN =
      new MetadataColumn() {
        @Override
        public String name() {
          return LanceConstant.ROW_LAST_UPDATED_AT_VERSION;
        }

        @Override
        public DataType dataType() {
          return DataTypes.LongType;
        }
      };

  public static final MetadataColumn ROW_CREATED_AT_VERSION_COLUMN =
      new MetadataColumn() {
        @Override
        public String name() {
          return LanceConstant.ROW_CREATED_AT_VERSION;
        }

        @Override
        public DataType dataType() {
          return DataTypes.LongType;
        }
      };

  /**
   * BM25 relevance score, explicitly projected when a full-text query is active on the scan.
   * Advertised unconditionally because {@code metadataColumns()} is consulted by the analyzer
   * before the query is known to contain FTS; selecting it without a full-text search raises {@code
   * IllegalArgumentException} at scan-build time with a clear diagnostic message.
   */
  public static final MetadataColumn SCORE_COLUMN =
      new MetadataColumn() {
        @Override
        public String name() {
          return LanceConstant.SCORE;
        }

        @Override
        public DataType dataType() {
          return DataTypes.FloatType;
        }

        @Override
        public boolean isNullable() {
          return true;
        }
      };

  public static final MetadataColumn[] METADATA_COLUMNS =
      new MetadataColumn[] {
        ROW_ID_COLUMN,
        ROW_ADDRESS_COLUMN,
        ROW_LAST_UPDATED_AT_VERSION_COLUMN,
        ROW_CREATED_AT_VERSION_COLUMN,
        FRAGMENT_ID_COLUMN,
        SCORE_COLUMN
      };

  protected final LanceSparkReadOptions readOptions;
  protected final StructType sparkSchema;

  /**
   * Initial storage options fetched from namespace.describeTable() on the driver. These are passed
   * to workers so they can reuse the credentials without calling describeTable again.
   */
  private final Map<String, String> initialStorageOptions;

  /** Namespace configuration for credential refresh on workers. */
  private final String namespaceImpl;

  private final Map<String, String> namespaceProperties;
  private final boolean managedVersioning;

  /** Eagerly created staged commit for StagedTable support. Null for non-staged tables. */
  private final StagedCommit stagedCommit;

  /**
   * The file format version for this table. Used to ensure writes use the same version as the
   * table. Null means the default version will be used.
   */
  private final String fileFormatVersion;

  /** Table properties from the Lance dataset config, exposed via {@link #properties()}. */
  private final Map<String, String> tableProperties;

  /**
   * Manifest-backed stable row IDs state captured when loading or registering an existing table.
   * Null when constructed without opening the dataset, or for staged tables (which delegate to
   * {@link StagedCommit#isEnableStableRowIds()}).
   */
  private final Boolean hasStableRowIds;

  /** The definition of a table this statement creates or replaces; null for any other table. */
  private final ClusteringDefinition clusteringDefinition;

  /** The table's scheme, loaded on first use; a plain table has {@link ClusteringScheme#NONE}. */
  private ClusteringScheme clusteringScheme;

  /** The name of the provider the scheme comes from; null for a plain table. */
  private String clusteringSchemeProvider;

  /**
   * Creates a Lance dataset.
   *
   * @param readOptions read options including dataset URI and settings
   * @param sparkSchema spark struct type
   * @param initialStorageOptions initial storage options fetched from namespace.describeTable()
   * @param namespaceImpl namespace implementation type for credential refresh on workers
   * @param namespaceProperties namespace connection properties for credential refresh on workers
   * @param managedVersioning whether namespace manages versioning (commits go through namespace)
   * @param fileFormatVersion the file format version for writes, or null to use default
   */
  public LanceDataset(
      LanceSparkReadOptions readOptions,
      StructType sparkSchema,
      Map<String, String> initialStorageOptions,
      String namespaceImpl,
      Map<String, String> namespaceProperties,
      boolean managedVersioning,
      String fileFormatVersion) {
    this(
        readOptions,
        sparkSchema,
        initialStorageOptions,
        namespaceImpl,
        namespaceProperties,
        managedVersioning,
        null,
        fileFormatVersion,
        Collections.emptyMap(),
        null);
  }

  /**
   * Creates a Lance dataset with staging support.
   *
   * @param readOptions read options including dataset URI and settings
   * @param sparkSchema spark struct type
   * @param initialStorageOptions initial storage options fetched from namespace.describeTable()
   * @param namespaceImpl namespace implementation type for credential refresh on workers
   * @param namespaceProperties namespace connection properties for credential refresh on workers
   * @param managedVersioning whether namespace manages versioning (commits go through namespace)
   * @param stagedCommit the eagerly created staged commit, or null for non-staged tables
   * @param fileFormatVersion the file format version for writes, or null to use default
   * @param tableProperties table properties from Lance dataset config
   * @param clusteringDefinition the definition of a table this statement creates or replaces
   */
  public LanceDataset(
      LanceSparkReadOptions readOptions,
      StructType sparkSchema,
      Map<String, String> initialStorageOptions,
      String namespaceImpl,
      Map<String, String> namespaceProperties,
      boolean managedVersioning,
      StagedCommit stagedCommit,
      String fileFormatVersion,
      Map<String, String> tableProperties,
      ClusteringDefinition clusteringDefinition) {
    this(
        readOptions,
        sparkSchema,
        initialStorageOptions,
        namespaceImpl,
        namespaceProperties,
        managedVersioning,
        stagedCommit,
        fileFormatVersion,
        tableProperties,
        clusteringDefinition,
        null);
  }

  /**
   * Creates a Lance dataset with optional staging support and manifest-backed stable row IDs state.
   *
   * @param readOptions read options including dataset URI and settings
   * @param sparkSchema spark struct type
   * @param initialStorageOptions initial storage options fetched from namespace.describeTable()
   * @param namespaceImpl namespace implementation type for credential refresh on workers
   * @param namespaceProperties namespace connection properties for credential refresh on workers
   * @param managedVersioning whether namespace manages versioning (commits go through namespace)
   * @param stagedCommit the eagerly created staged commit, or null for non-staged tables
   * @param fileFormatVersion the file format version for writes, or null to use default
   * @param tableProperties table properties from Lance dataset config
   * @param clusteringDefinition the definition of a table this statement creates or replaces
   * @param hasStableRowIds manifest stable row IDs state, or null when not loaded from a manifest
   */
  public LanceDataset(
      LanceSparkReadOptions readOptions,
      StructType sparkSchema,
      Map<String, String> initialStorageOptions,
      String namespaceImpl,
      Map<String, String> namespaceProperties,
      boolean managedVersioning,
      StagedCommit stagedCommit,
      String fileFormatVersion,
      Map<String, String> tableProperties,
      ClusteringDefinition clusteringDefinition,
      Boolean hasStableRowIds) {
    this.readOptions = readOptions;
    this.sparkSchema = sparkSchema;
    this.initialStorageOptions = initialStorageOptions;
    this.namespaceImpl = namespaceImpl;
    this.namespaceProperties = namespaceProperties;
    this.managedVersioning = managedVersioning;
    this.stagedCommit = stagedCommit;
    this.fileFormatVersion = fileFormatVersion;
    this.tableProperties = Collections.unmodifiableMap(new HashMap<>(tableProperties));
    this.clusteringDefinition = clusteringDefinition;
    this.hasStableRowIds = stagedCommit != null ? null : hasStableRowIds;
  }

  public LanceSparkReadOptions readOptions() {
    return readOptions;
  }

  /** Returns a table for scan planning whose schema and reference come from the same snapshot. */
  public LanceDataset atSnapshot(Dataset snapshot) {
    return new LanceDataset(
        readOptions.withRef(Utils.pinOpenedRef(snapshot, readOptions.getRef())),
        LanceArrowUtils.fromArrowSchema(snapshot.getSchema()),
        initialStorageOptions,
        namespaceImpl,
        namespaceProperties,
        managedVersioning,
        null,
        fileFormatVersion,
        tableProperties,
        clusteringDefinition,
        hasStableRowIds);
  }

  public Map<String, String> getInitialStorageOptions() {
    return initialStorageOptions;
  }

  public String getNamespaceImpl() {
    return namespaceImpl;
  }

  public Map<String, String> getNamespaceProperties() {
    return namespaceProperties;
  }

  public boolean getManagedVersioning() {
    return managedVersioning;
  }

  public String getFileFormatVersion() {
    return fileFormatVersion;
  }

  /**
   * Returns whether this table has stable row IDs according to the Lance manifest (or the staged
   * commit for a table being created or replaced). If this {@code LanceDataset} was constructed
   * without manifest metadata, opens the dataset to read {@link Dataset#hasStableRowIds()}.
   */
  public boolean hasStableRowIds() {
    if (stagedCommit != null) {
      return stagedCommit.isEnableStableRowIds();
    }
    if (hasStableRowIds != null) {
      return hasStableRowIds;
    }
    try (Dataset ds =
        Utils.openDatasetBuilder(readOptions)
            .initialStorageOptions(initialStorageOptions)
            .runtimeNamespace(namespaceImpl, namespaceProperties, readOptions.getTableId())
            .build()) {
      return ds.hasStableRowIds();
    }
  }

  /** The scheme at the loaded version; NONE for a plain table or one being created or replaced. */
  synchronized ClusteringScheme clusteringScheme() {
    if (clusteringScheme == null) {
      // Kept only once loaded: a failed load fails this call again, not later writes silently.
      ClusteringScheme loaded = ClusteringScheme.NONE;
      String provider = null;
      if (stagedCommit == null) {
        try (Dataset dataset =
            Utils.openDatasetBuilder(readOptions)
                .initialStorageOptions(initialStorageOptions)
                .runtimeNamespace(namespaceImpl, namespaceProperties, readOptions.getTableId())
                .build()) {
          ClusteringSchemes.Resolved resolved = ClusteringSchemes.resolve(tableContext(), dataset);
          loaded = resolved.scheme();
          provider = resolved.providerName();
        }
      }
      clusteringSchemeProvider = provider;
      clusteringScheme = loaded;
    }
    return clusteringScheme;
  }

  /** Layout of an INSERT: by the definition of a new table, else by the table's scheme. */
  private WriteLayout insertLayout(StructType writeSchema, Map<String, String> writeOptions) {
    WriteLayout layout =
        clusteringDefinition != null
            ? clusteringDefinition.layoutForWrite(writeSchema, writeOptions)
            : clusteringScheme().layoutForWrite(writeSchema, WriteKind.INSERT, writeOptions);
    return layout != null ? layout : WriteLayout.defaultFor(WriteKind.INSERT);
  }

  /** This table, for the clustering scheme provider that organizes it. */
  TableContext tableContext() {
    return new TableContext(
        readOptions, initialStorageOptions, namespaceImpl, namespaceProperties, managedVersioning);
  }

  @Override
  public ScanBuilder newScanBuilder(CaseInsensitiveStringMap scanMap) {
    LanceSparkReadOptions scanOptions = mergeScanOptions(scanMap);
    StructType scanSchema = sparkSchema;
    LanceRef scanRef = scanOptions.getRef();
    if (scanRef != null && (scanRef.isBranchOrTag() || scanRef.getVersionNumber().isPresent())) {
      try (Dataset dataset =
          Utils.openDatasetBuilder(scanOptions)
              .initialStorageOptions(initialStorageOptions)
              .runtimeNamespace(namespaceImpl, namespaceProperties, readOptions.getTableId())
              .build()) {
        scanOptions = scanOptions.withRef(Utils.pinOpenedRef(dataset, scanRef));
        scanSchema = LanceArrowUtils.fromArrowSchema(dataset.getSchema());
      }
    }
    LanceScanBuilder builder =
        new LanceScanBuilder(
            scanSchema,
            scanOptions,
            initialStorageOptions,
            namespaceImpl,
            namespaceProperties,
            managedVersioning);
    if (Boolean.parseBoolean(scanMap.get(LanceSparkReadOptions.CONFIG_DISTRIBUTED_FTS_SCAN))) {
      builder.useDistributedFts(scanMap.get(LanceSparkReadOptions.CONFIG_DISTRIBUTED_FTS_FILTER));
    }
    return builder;
  }

  private LanceSparkReadOptions mergeScanOptions(CaseInsensitiveStringMap scanMap) {
    if (scanMap.isEmpty()) {
      return readOptions;
    }
    LanceRef tableRef = readOptions.getRef();
    boolean scanSetsRef =
        scanMap.containsKey(LanceSparkReadOptions.CONFIG_VERSION)
            || scanMap.containsKey(LanceSparkReadOptions.CONFIG_BRANCH)
            || scanMap.containsKey(LanceSparkReadOptions.CONFIG_TAG);
    Map<String, String> merged = new HashMap<>(readOptions.getStorageOptions());
    // Stored options can still hold reference keys. Strip them so fromOptions cannot
    // overwrite the table ref with a leftover key.
    merged
        .keySet()
        .removeIf(
            key ->
                key.equalsIgnoreCase(LanceSparkReadOptions.CONFIG_VERSION)
                    || key.equalsIgnoreCase(LanceSparkReadOptions.CONFIG_BRANCH)
                    || key.equalsIgnoreCase(LanceSparkReadOptions.CONFIG_TAG));
    merged.putAll(scanMap.asCaseSensitiveMap());
    merged
        .keySet()
        .removeIf(
            key ->
                key.equalsIgnoreCase(LanceSparkReadOptions.CONFIG_DISTRIBUTED_FTS_SCAN)
                    || key.equalsIgnoreCase(LanceSparkReadOptions.CONFIG_DISTRIBUTED_FTS_FILTER));
    LanceSparkReadOptions scanOptions =
        LanceSparkReadOptions.builder()
            .datasetUri(readOptions.getDatasetUri())
            .namespace(readOptions.getNamespace())
            .tableId(readOptions.getTableId())
            .catalogName(readOptions.getCatalogName())
            .indexCacheBackend(readOptions.getIndexCacheBackend())
            .metadataCacheBackend(readOptions.getMetadataCacheBackend())
            .ref(tableRef)
            .fromOptions(merged)
            .build();
    if (tableRef != null && scanSetsRef) {
      LanceRef scanRef = scanOptions.getRef();
      if (sameNamedBranch(tableRef, scanRef)) {
        return scanOptions.withRef(tableRef);
      }
      Preconditions.checkArgument(
          tableRef.equals(scanRef), "Cannot combine " + tableRef + " with " + scanRef);
    }
    return scanOptions;
  }

  private static boolean sameNamedBranch(LanceRef tableRef, LanceRef scanRef) {
    return tableRef.isBranch()
        && scanRef != null
        && scanRef.isBranch()
        && tableRef.getBranchName().equals(scanRef.getBranchName());
  }

  @Override
  public String name() {
    return this.readOptions.getDatasetName();
  }

  @Override
  public StructType schema() {
    return BlobUtils.applyBlobV2DescriptorSchema(sparkSchema);
  }

  /**
   * The table's properties, with the keys it is organized by as {@code clustering_scheme} and
   * {@code partition_by}. These come from the table's clustering scheme; config entries of the same
   * names are not shown.
   */
  @Override
  public Map<String, String> properties() {
    Map<String, String> props = configProperties();
    props.remove(LanceSparkCatalogConfig.TABLE_OPT_CLUSTERING_SCHEME);
    props.remove(ClusteringKeys.PARTITION_BY);
    Transform[] partitionKeys;
    try {
      partitionKeys = clusteringScheme().partitionKeys();
    } catch (RuntimeException e) {
      // A key Spark cannot express, as another Lance client may write, is not shown.
      LOG.warn("Cannot show the partition keys of {}", readOptions.getDatasetUri(), e);
      partitionKeys = new Transform[0];
    }
    if (partitionKeys.length > 0) {
      props.put(LanceSparkCatalogConfig.TABLE_OPT_CLUSTERING_SCHEME, clusteringSchemeProvider);
      props.put(ClusteringKeys.PARTITION_BY, ClusteringKeys.render(partitionKeys));
    }
    return props;
  }

  /** The properties without the keys, which {@link #properties()} opens the table to add. */
  public Map<String, String> configProperties() {
    // Spark's DescribeTableExec iterates TABLE_RESERVED_PROPERTIES and emits a capitalized row for
    // each key present here (e.g. "location" -> col_name "Location"). Without this entry the
    // physical URI is invisible to DESCRIBE EXTENDED and to any tooling that relies on it.
    Map<String, String> props = new HashMap<>(tableProperties);
    props.put("location", readOptions.getDatasetUri());
    Boolean manifestStableRowIds =
        stagedCommit != null ? stagedCommit.isEnableStableRowIds() : hasStableRowIds;
    if (manifestStableRowIds != null) {
      props
          .keySet()
          .removeIf(LanceSparkCatalogConfig.TABLE_OPT_ENABLE_STABLE_ROW_IDS::equalsIgnoreCase);
      props.put(
          LanceSparkCatalogConfig.TABLE_OPT_ENABLE_STABLE_ROW_IDS,
          Boolean.toString(manifestStableRowIds));
    }
    // Schema dimensions take precedence over stored config.
    for (StructField field : sparkSchema.fields()) {
      if (VectorUtils.shouldBeFixedSizeList(field.dataType(), field.metadata())) {
        props.put(
            VectorUtils.createVectorSizePropertyKey(field.name()),
            Long.toString(field.metadata().getLong(VectorUtils.ARROW_FIXED_SIZE_LIST_SIZE_KEY)));
      }
    }
    return props;
  }

  @Override
  public Set<TableCapability> capabilities() {
    if (isBranchOrTag()) {
      return READ_ONLY_CAPABILITIES;
    }
    return BlobUtils.hasBlobV2Fields(sparkSchema) ? CAPABILITIES_WITH_BLOB_V2 : CAPABILITIES;
  }

  public static LanceDataset requireWritable(Table table, String command) {
    if (!(table instanceof LanceDataset)) {
      throw new UnsupportedOperationException(command + " only supports LanceDataset");
    }
    LanceDataset dataset = (LanceDataset) table;
    dataset.ensureWritable();
    return dataset;
  }

  protected void ensureWritable() {
    if (isBranchOrTag()) {
      throw new UnsupportedOperationException(
          "Writes are not supported for " + readOptions.getRef());
    }
  }

  private boolean isBranchOrTag() {
    return readOptions.getRef() != null && readOptions.getRef().isBranchOrTag();
  }

  @Override
  public WriteBuilder newWriteBuilder(LogicalWriteInfo logicalWriteInfo) {
    ensureWritable();
    if (capabilities().contains(TableCapability.ACCEPT_ANY_SCHEMA)) {
      LanceWriteSchemaValidator.validate(sparkSchema, logicalWriteInfo.schema());
    }
    // Merge write-time options with the base options from read options
    CaseInsensitiveStringMap sparkWriteOptions = logicalWriteInfo.options();
    validateWriteStableRowIdsOption(sparkWriteOptions);
    Map<String, BlobSourceContext> blobSourceContexts =
        BlobSourceContext.decodeFromWriteOptions(sparkWriteOptions);
    Map<String, String> mergedOptions = new HashMap<>(readOptions.getStorageOptions());
    mergedOptions.putAll(sparkWriteOptions.asCaseSensitiveMap());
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
    // Use table's file format version if not explicitly set in write options
    if (!mergedOptions.containsKey(LanceSparkWriteOptions.CONFIG_FILE_FORMAT_VERSION)
        && fileFormatVersion != null) {
      writeOptionsBuilder.fallbackFileFormatVersion(sparkSchema, fileFormatVersion);
    }
    LanceSparkWriteOptions writeOptions = writeOptionsBuilder.build();

    List<String> backfillColumns =
        Arrays.stream(
                sparkWriteOptions.getOrDefault(LanceConstant.BACKFILL_COLUMNS_KEY, "").split(","))
            .map(String::trim)
            .filter(t -> !t.isEmpty())
            .collect(Collectors.toList());
    if (!backfillColumns.isEmpty()) {
      return new AddColumnsBackfillWrite.AddColumnsWriteBuilder(
          sparkSchema,
          writeOptions,
          backfillColumns,
          initialStorageOptions,
          namespaceImpl,
          namespaceProperties,
          readOptions.getTableId(),
          managedVersioning);
    }

    List<String> updateColumns =
        Arrays.stream(
                sparkWriteOptions.getOrDefault(LanceConstant.UPDATE_COLUMNS_KEY, "").split(","))
            .map(String::trim)
            .filter(t -> !t.isEmpty())
            .collect(Collectors.toList());
    if (!updateColumns.isEmpty()) {
      return new UpdateColumnsBackfillWrite.UpdateColumnsWriteBuilder(
          sparkSchema,
          writeOptions,
          updateColumns,
          initialStorageOptions,
          namespaceImpl,
          namespaceProperties,
          readOptions.getTableId(),
          managedVersioning);
    }

    SparkWrite.SparkWriteBuilder builder =
        new SparkWrite.SparkWriteBuilder(
            sparkSchema,
            writeOptions,
            initialStorageOptions,
            namespaceImpl,
            namespaceProperties,
            readOptions.getTableId(),
            managedVersioning,
            insertLayout(sparkSchema, writeOptions.getStorageOptions()),
            blobSourceContexts);

    if (stagedCommit != null) {
      builder.setStagedCommit(stagedCommit);
      // Set write mode to OVERWRITE so that Fragment.write() infers schema from the
      // arrow stream rather than validating against the existing dataset schema. This
      // allows replacing a table with a different schema.
      builder.truncate();
    }
    return builder;
  }

  /**
   * Handles any {@code enable_stable_row_ids} passed as a Spark write option without storing it on
   * {@link LanceSparkWriteOptions}.
   *
   * <p>For new staged tables (including V1 {@code df.write.format("lance").option(
   * "enable_stable_row_ids", "true").save(path)}, where Spark passes options only in {@link
   * LogicalWriteInfo#options()} and not in {@code stageCreate}), applies the requested setting to
   * {@link StagedCommit}. For existing tables (staged replace or non-staged writes), rejects any
   * value contradicting the Lance manifest.
   */
  private void validateWriteStableRowIdsOption(CaseInsensitiveStringMap sparkWriteOptions) {
    Optional<Boolean> requestedOpt =
        LanceSparkCatalogConfig.requestedStableRowIds(sparkWriteOptions);
    if (!requestedOpt.isPresent()) {
      return;
    }
    boolean requested = requestedOpt.get();
    if (stagedCommit != null) {
      stagedCommit.setEnableStableRowIds(requested);
      return;
    }
    LanceSparkCatalogConfig.validateStableRowIdsMatch(
        hasStableRowIds(),
        requested,
        "on an existing table",
        "Remove the "
            + LanceSparkCatalogConfig.TABLE_OPT_ENABLE_STABLE_ROW_IDS
            + " write option to inherit the existing table's setting.");
  }

  @Override
  public MetadataColumn[] metadataColumns() {
    // Start with the base metadata columns
    List<MetadataColumn> columns = new ArrayList<>();
    for (MetadataColumn col : METADATA_COLUMNS) {
      columns.add(col);
    }

    // Add virtual columns for blob fields
    for (StructField field : sparkSchema.fields()) {
      if (BlobUtils.isBlobSparkField(field)) {
        final String fieldName = field.name();

        // Add position column
        columns.add(
            new MetadataColumn() {
              @Override
              public String name() {
                return fieldName + LanceConstant.BLOB_POSITION_SUFFIX;
              }

              @Override
              public DataType dataType() {
                return DataTypes.LongType;
              }

              @Override
              public boolean isNullable() {
                return true;
              }
            });

        // Add size column
        columns.add(
            new MetadataColumn() {
              @Override
              public String name() {
                return fieldName + LanceConstant.BLOB_SIZE_SUFFIX;
              }

              @Override
              public DataType dataType() {
                return DataTypes.LongType;
              }

              @Override
              public boolean isNullable() {
                return true;
              }
            });
      }
    }

    return columns.toArray(new MetadataColumn[0]);
  }

  @Override
  public void commitStagedChanges() {
    if (stagedCommit == null) {
      return;
    }

    try {
      stagedCommit.commit(tableContext());
    } finally {
      stagedCommit.close();
    }
  }

  @Override
  public void abortStagedChanges() {
    if (stagedCommit == null) {
      return;
    }

    stagedCommit.abort();
  }
}
