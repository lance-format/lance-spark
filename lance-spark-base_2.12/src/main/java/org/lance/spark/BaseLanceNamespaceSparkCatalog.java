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

import org.lance.CommitBuilder;
import org.lance.Dataset;
import org.lance.Transaction;
import org.lance.namespace.LanceNamespace;
import org.lance.namespace.errors.ErrorCode;
import org.lance.namespace.errors.LanceNamespaceException;
import org.lance.namespace.errors.TableNotFoundException;
import org.lance.namespace.model.DeclareTableRequest;
import org.lance.namespace.model.DeclareTableResponse;
import org.lance.namespace.model.DeregisterTableRequest;
import org.lance.namespace.model.DescribeTableRequest;
import org.lance.namespace.model.DescribeTableResponse;
import org.lance.namespace.model.DropNamespaceRequest;
import org.lance.namespace.model.DropTableRequest;
import org.lance.namespace.model.ListTablesRequest;
import org.lance.namespace.model.ListTablesResponse;
import org.lance.namespace.model.RegisterTableRequest;
import org.lance.namespace.model.RenameTableRequest;
import org.lance.operation.UpdateConfig;
import org.lance.operation.UpdateMap;
import org.lance.spark.clustering.ClusteringDefinition;
import org.lance.spark.clustering.ClusteringKeys;
import org.lance.spark.clustering.ClusteringSchemeProvider;
import org.lance.spark.clustering.ClusteringSchemes;
import org.lance.spark.function.LanceBucketFunction;
import org.lance.spark.function.LanceFragmentIdWithDefaultFunction;
import org.lance.spark.function.LanceMatchFunction;
import org.lance.spark.function.LanceMultiMatchFunction;
import org.lance.spark.function.LancePhraseFunction;
import org.lance.spark.sharding.SparkLanceShardingUtils;
import org.lance.spark.utils.Optional;
import org.lance.spark.utils.SchemaConverter;
import org.lance.spark.utils.Utils;
import org.lance.spark.write.StagedCommit;
import org.lance.spark.write.StagedCommitOptions;

import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.hadoop.conf.Configuration;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.catalyst.analysis.NamespaceAlreadyExistsException;
import org.apache.spark.sql.catalyst.analysis.NoSuchFunctionException;
import org.apache.spark.sql.catalyst.analysis.NoSuchNamespaceException;
import org.apache.spark.sql.catalyst.analysis.NoSuchTableException;
import org.apache.spark.sql.catalyst.analysis.TableAlreadyExistsException;
import org.apache.spark.sql.connector.catalog.FunctionCatalog;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.catalog.NamespaceChange;
import org.apache.spark.sql.connector.catalog.StagedTable;
import org.apache.spark.sql.connector.catalog.StagingTableCatalog;
import org.apache.spark.sql.connector.catalog.SupportsNamespaces;
import org.apache.spark.sql.connector.catalog.Table;
import org.apache.spark.sql.connector.catalog.TableCatalog;
import org.apache.spark.sql.connector.catalog.TableChange;
import org.apache.spark.sql.connector.catalog.functions.UnboundFunction;
import org.apache.spark.sql.connector.expressions.Transform;
import org.apache.spark.sql.internal.SQLConf;
import org.apache.spark.sql.types.MetadataBuilder;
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
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.lance.spark.utils.Utils.createReadOptions;

public abstract class BaseLanceNamespaceSparkCatalog
    implements StagingTableCatalog, SupportsNamespaces, FunctionCatalog {

  private static final Logger logger =
      LoggerFactory.getLogger(BaseLanceNamespaceSparkCatalog.class);

  private static final Set<String> SPARK_RESERVED_TABLE_PROPERTIES =
      Collections.unmodifiableSet(
          new HashSet<>(
              Arrays.asList(
                  TableCatalog.PROP_COMMENT,
                  TableCatalog.PROP_EXTERNAL,
                  TableCatalog.PROP_IS_MANAGED_LOCATION,
                  TableCatalog.PROP_LOCATION,
                  TableCatalog.PROP_OWNER,
                  TableCatalog.PROP_PROVIDER)));

  /** Properties that give a table its keys; never stored as table properties. */
  private static final Set<String> CLUSTERING_PROPERTIES =
      Collections.unmodifiableSet(
          new HashSet<>(
              Arrays.asList(
                  LanceSparkCatalogConfig.TABLE_OPT_CLUSTERING_SCHEME,
                  ClusteringKeys.PARTITION_BY)));

  private static final String CONFIG_IMPL = "impl";

  /**
   * Virtual "default" namespace for flat backends; REST may auto-enable if ListNamespaces fails.
   */
  private static final String CONFIG_SINGLE_LEVEL_NS = "single_level_ns";

  private static final String CREATE_TABLE_PROPERTY_LOCATION = "location";

  /** Parent prefix for multi-level namespaces (e.g. Hive3). */
  private static final String CONFIG_PARENT = "parent";

  private static final String CONFIG_PARENT_DELIMITER = "parent_delimiter";
  private static final String CONFIG_PARENT_DELIMITER_DEFAULT = ".";

  private static final Pattern BRANCH_SUFFIX = Pattern.compile("branch_(.+)");

  private boolean pathBasedOnly = false;

  private LanceNamespace namespace;
  private String name;
  private boolean singleLevelNs;
  private Optional<List<String>> parentPrefix;
  private LanceSparkCatalogConfig catalogConfig;
  private Map<String, String> storageOptions;

  private String namespaceImpl;
  private Map<String, String> namespaceProperties;

  /**
   * Checks if an identifier represents a path-based table location (e.g., /path/to/table or
   * s3://bucket/path). This handles both LanceIdentifier and regular Identifier where the namespace
   * contains a path.
   */
  private static boolean isPathBasedIdentifier(Identifier ident) {
    if (ident instanceof LanceIdentifier) {
      return true;
    }

    // Check if the namespace looks like a path (contains "/" or is a URI scheme)
    String[] namespace = ident.namespace();
    if (namespace != null && namespace.length > 0) {
      String firstPart = namespace[0];
      if (firstPart.contains("/")
          || firstPart.startsWith("s3://")
          || firstPart.startsWith("gs://")
          || firstPart.startsWith("az://")
          || firstPart.startsWith("abfss://")
          || firstPart.startsWith("file://")
          || firstPart.startsWith("hdfs://")) {
        return true;
      }
    }

    // Check if name looks like an absolute path
    String name = ident.name();
    return name.startsWith("/")
        || name.startsWith("s3://")
        || name.startsWith("gs://")
        || name.startsWith("az://")
        || name.startsWith("abfss://")
        || name.startsWith("file://")
        || name.startsWith("hdfs://");
  }

  /** Create-time schema and file format version resolution for every catalog create path. */
  private CreateTableSpec resolveCreateSpec(StructType schema, Map<String, String> properties) {
    return CreateTableSpec.resolve(schema, properties, catalogConfig.getFileFormatVersion());
  }

  /** Replace-time schema and file format version resolution for an existing dataset. */
  private CreateTableSpec resolveReplaceSpec(
      StructType schema, Map<String, String> properties, Dataset existingDataset) {
    try {
      return CreateTableSpec.resolveForReplace(
          schema,
          properties,
          catalogConfig.getFileFormatVersion(),
          existingDataset.getLanceFileFormatVersion());
    } catch (RuntimeException e) {
      existingDataset.close();
      throw e;
    }
  }

  /**
   * Extracts the full dataset URI from an identifier. For LanceIdentifier, uses location(). For
   * path-based regular identifiers, reconstructs the path from namespace and name.
   */
  private static String getDatasetUri(Identifier ident) {
    if (ident instanceof LanceIdentifier) {
      return ((LanceIdentifier) ident).location();
    }

    // Reconstruct path from namespace and name
    String[] namespace = ident.namespace();
    String name = ident.name();

    if (namespace == null || namespace.length == 0) {
      return name;
    }

    // Join namespace parts with "/" and append the name
    StringBuilder sb = new StringBuilder();
    for (String ns : namespace) {
      if (sb.length() > 0 && !sb.toString().endsWith("/")) {
        sb.append("/");
      }
      sb.append(ns);
    }
    if (!sb.toString().endsWith("/")) {
      sb.append("/");
    }
    sb.append(name);
    return sb.toString();
  }

  @Override
  public void initialize(String name, CaseInsensitiveStringMap options) {
    this.name = name;
    this.storageOptions = new HashMap<>(options.asCaseSensitiveMap());

    // Parse catalog configuration
    this.catalogConfig = LanceSparkCatalogConfig.from(this.storageOptions);
    if (catalogConfig.getIndexCacheBackend() != null
        || catalogConfig.getMetadataCacheBackend() != null) {
      LanceRuntime.session(
          name, catalogConfig.getIndexCacheBackend(), catalogConfig.getMetadataCacheBackend());
    }

    // impl is optional - if not provided, catalog operates in path-based only mode
    if (!options.containsKey(CONFIG_IMPL)) {
      this.pathBasedOnly = true;
      this.parentPrefix = Optional.empty();
      this.namespaceImpl = null;
      this.namespaceProperties = new HashMap<>();
      this.namespace = null;
      this.singleLevelNs = false;
      return;
    }
    String impl = options.get(CONFIG_IMPL);

    // Handle parent prefix configuration
    if (options.containsKey(CONFIG_PARENT)) {
      String parent = options.get(CONFIG_PARENT);
      String delimiter =
          options.getOrDefault(CONFIG_PARENT_DELIMITER, CONFIG_PARENT_DELIMITER_DEFAULT);
      List<String> parentParts = Arrays.asList(parent.split(Pattern.quote(delimiter)));
      this.parentPrefix = Optional.of(parentParts);
    } else {
      this.parentPrefix = Optional.empty();
    }

    // Initialize the namespace with proper configuration
    Map<String, String> namespaceOptions = buildNamespaceOptions(impl, options);

    // Save namespace impl and properties for serialization to workers
    this.namespaceImpl = impl;
    this.namespaceProperties = new HashMap<>(namespaceOptions);

    // Use the global buffer allocator
    this.namespace = LanceRuntime.getOrCreateNamespace(impl, namespaceOptions);

    // Handle single-level namespace configuration
    if (options.containsKey(CONFIG_SINGLE_LEVEL_NS)) {
      this.singleLevelNs = Boolean.parseBoolean(options.get(CONFIG_SINGLE_LEVEL_NS));
    } else if ("rest".equals(impl)) {
      // For REST: auto-detect based on whether ListNamespaces works
      this.singleLevelNs = determineSingleLevelNsForRest(this.namespace, this.parentPrefix);
    } else {
      // Default: multi-level namespace mode (manifest mode)
      this.singleLevelNs = false;
    }
  }

  static Map<String, String> buildNamespaceOptions(String impl, CaseInsensitiveStringMap options) {
    Map<String, String> namespaceOptions = new HashMap<>(options);
    if ("hive2".equals(impl)
        || "hive3".equals(impl)
        || "org.lance.namespace.hive2.Hive2Namespace".equals(impl)
        || "org.lance.namespace.hive3.Hive3Namespace".equals(impl)) {
      Configuration conf = SparkSession.active().sessionState().newHadoopConf();
      // Discard the case-folded copies before preserving the original Hadoop property names.
      namespaceOptions.keySet().removeIf(key -> key.startsWith("hadoop."));
      options
          .asCaseSensitiveMap()
          .forEach(
              (key, value) -> {
                if (key.regionMatches(true, 0, "hadoop.", 0, "hadoop.".length()) && value != null) {
                  conf.set(key.substring("hadoop.".length()), value);
                }
              });
      conf.forEach(entry -> namespaceOptions.put("hadoop." + entry.getKey(), entry.getValue()));
    }

    return namespaceOptions;
  }

  @Override
  public String name() {
    return name;
  }

  /**
   * Returns the namespace implementation type (e.g., "rest", "dir").
   *
   * @return the namespace implementation type
   */
  public String getNamespaceImpl() {
    return namespaceImpl;
  }

  /**
   * Returns the namespace properties for connection.
   *
   * @return the namespace properties map
   */
  public Map<String, String> getNamespaceProperties() {
    return namespaceProperties;
  }

  @Override
  public Identifier[] listFunctions(String[] namespace) throws NoSuchNamespaceException {
    if (namespace != null && namespace.length > 0) {
      if (!namespaceExists(namespace)) {
        throw new NoSuchNamespaceException(namespace);
      }
      return new Identifier[0];
    }
    return new Identifier[] {
      Identifier.of(new String[0], LanceFragmentIdWithDefaultFunction.NAME),
      Identifier.of(new String[0], LanceMatchFunction.NAME),
      Identifier.of(new String[0], LancePhraseFunction.NAME),
      Identifier.of(new String[0], LanceMultiMatchFunction.NAME),
      Identifier.of(new String[0], LanceBucketFunction.NAME)
    };
  }

  @Override
  public UnboundFunction loadFunction(Identifier ident) throws NoSuchFunctionException {
    if (ident.namespace().length != 0) {
      throw new NoSuchFunctionException(ident);
    }
    if (LanceFragmentIdWithDefaultFunction.NAME.equalsIgnoreCase(ident.name())) {
      return new LanceFragmentIdWithDefaultFunction();
    }
    if (LanceMatchFunction.NAME.equalsIgnoreCase(ident.name())) {
      return new LanceMatchFunction();
    }
    if (LancePhraseFunction.NAME.equalsIgnoreCase(ident.name())) {
      return new LancePhraseFunction();
    }
    if (LanceMultiMatchFunction.NAME.equalsIgnoreCase(ident.name())) {
      return new LanceMultiMatchFunction();
    }
    if (LanceBucketFunction.NAME.equalsIgnoreCase(ident.name())) {
      return new LanceBucketFunction();
    }
    throw new NoSuchFunctionException(ident);
  }

  @Override
  public void alterNamespace(String[] namespace, NamespaceChange... changes) {
    throw new UnsupportedOperationException("Namespace alteration is not supported");
  }

  @Override
  public String[][] listNamespaces() throws NoSuchNamespaceException {
    // List root level namespaces
    org.lance.namespace.model.ListNamespacesRequest request =
        new org.lance.namespace.model.ListNamespacesRequest();

    // Add parent prefix to empty namespace (root)
    if (parentPrefix.isPresent()) {
      request.setId(parentPrefix.get());
    }

    try {
      org.lance.namespace.model.ListNamespacesResponse response = namespace.listNamespaces(request);

      List<String[]> result = new ArrayList<>();
      for (String ns : response.getNamespaces()) {
        // For single-level namespace names, create array
        String[] nsArray = new String[] {ns};

        // Note: parent prefix removal is not needed here as the response
        // only contains the namespace name, not the full path

        // In single-level mode, prepend virtual "default" namespace
        if (singleLevelNs) {
          String[] withDefault = new String[2];
          withDefault[0] = "default";
          withDefault[1] = ns;
          nsArray = withDefault;
        }

        result.add(nsArray);
      }

      return result.toArray(new String[0][]);
    } catch (LanceNamespaceException e) {
      if (e.getErrorCode() == ErrorCode.NAMESPACE_NOT_FOUND) {
        throw new NoSuchNamespaceException(new String[0]);
      }
      throw e;
    }
  }

  @Override
  public String[][] listNamespaces(String[] parent) throws NoSuchNamespaceException {
    // Remove single-level prefix and add parent prefix
    String[] actualParent = removeSingleLevelPrefixFromNamespace(parent);
    actualParent = addParentPrefix(actualParent);

    org.lance.namespace.model.ListNamespacesRequest request =
        new org.lance.namespace.model.ListNamespacesRequest();
    request.setId(Arrays.asList(actualParent));

    try {
      org.lance.namespace.model.ListNamespacesResponse response = namespace.listNamespaces(request);

      List<String[]> result = new ArrayList<>();
      for (String ns : response.getNamespaces()) {
        // For single-level namespace names, create full path
        String[] nsArray = new String[parent.length + 1];
        System.arraycopy(parent, 0, nsArray, 0, parent.length);
        nsArray[parent.length] = ns;

        result.add(nsArray);
      }

      return result.toArray(new String[0][]);
    } catch (LanceNamespaceException e) {
      if (e.getErrorCode() == ErrorCode.NAMESPACE_NOT_FOUND) {
        throw new NoSuchNamespaceException(parent);
      }
      throw e;
    }
  }

  @Override
  public boolean namespaceExists(String[] namespace) {
    // In single-level mode, the virtual "default" namespace always exists
    if (singleLevelNs && namespace.length == 1 && "default".equals(namespace[0])) {
      return true;
    }

    // Remove single-level prefix and add parent prefix
    String[] actualNamespace = removeSingleLevelPrefixFromNamespace(namespace);
    actualNamespace = addParentPrefix(actualNamespace);

    org.lance.namespace.model.NamespaceExistsRequest request =
        new org.lance.namespace.model.NamespaceExistsRequest();
    request.setId(Arrays.asList(actualNamespace));

    try {
      this.namespace.namespaceExists(request);
      return true;
    } catch (LanceNamespaceException e) {
      if (e.getErrorCode() == ErrorCode.NAMESPACE_NOT_FOUND) {
        return false;
      }
      throw e;
    }
  }

  @Override
  public Map<String, String> loadNamespaceMetadata(String[] namespace)
      throws NoSuchNamespaceException {
    // Remove single-level prefix and add parent prefix
    String[] actualNamespace = removeSingleLevelPrefixFromNamespace(namespace);
    actualNamespace = addParentPrefix(actualNamespace);

    org.lance.namespace.model.DescribeNamespaceRequest request =
        new org.lance.namespace.model.DescribeNamespaceRequest();
    request.setId(Arrays.asList(actualNamespace));

    try {
      org.lance.namespace.model.DescribeNamespaceResponse response =
          this.namespace.describeNamespace(request);

      Map<String, String> properties = response.getProperties();
      return properties != null ? properties : Collections.emptyMap();
    } catch (LanceNamespaceException e) {
      if (e.getErrorCode() == ErrorCode.NAMESPACE_NOT_FOUND) {
        throw new NoSuchNamespaceException(namespace);
      }
      throw e;
    }
  }

  @Override
  public void createNamespace(String[] namespace, Map<String, String> properties)
      throws NamespaceAlreadyExistsException {
    // Remove single-level prefix and add parent prefix
    String[] actualNamespace = removeSingleLevelPrefixFromNamespace(namespace);
    actualNamespace = addParentPrefix(actualNamespace);

    org.lance.namespace.model.CreateNamespaceRequest request =
        new org.lance.namespace.model.CreateNamespaceRequest();
    request.setId(Arrays.asList(actualNamespace));

    if (properties != null && !properties.isEmpty()) {
      request.setProperties(properties);
    }

    try {
      this.namespace.createNamespace(request);
    } catch (LanceNamespaceException e) {
      if (e.getErrorCode() == ErrorCode.NAMESPACE_ALREADY_EXISTS) {
        throw new NamespaceAlreadyExistsException(namespace);
      }
      throw e;
    }
  }

  @Override
  public boolean dropNamespace(String[] namespace, boolean cascade)
      throws NoSuchNamespaceException {
    // Remove single-level prefix and add parent prefix
    String[] actualNamespace = removeSingleLevelPrefixFromNamespace(namespace);
    actualNamespace = addParentPrefix(actualNamespace);

    DropNamespaceRequest request = new DropNamespaceRequest();
    request.setId(Arrays.asList(actualNamespace));

    // Set behavior based on cascade flag - let the Lance namespace API handle the logic
    if (cascade) {
      request.setBehavior("Cascade");
    } else {
      request.setBehavior("Restrict");
    }

    this.namespace.dropNamespace(request);
    return true;
  }

  @Override
  public Identifier[] listTables(String[] namespace) throws NoSuchNamespaceException {
    // Path-based mode doesn't support listing tables
    if (pathBasedOnly || this.namespace == null) {
      throw new UnsupportedOperationException(
          "Table listing requires namespace configuration. Use 'impl' config.");
    }

    String[] actualNamespace = removeSingleLevelPrefixFromNamespace(namespace);
    actualNamespace = addParentPrefix(actualNamespace);

    ListTablesRequest request = new ListTablesRequest();
    request.setId(Arrays.stream(actualNamespace).collect(Collectors.toList()));

    List<Identifier> identifiers = new ArrayList<>();
    String pageToken = null;

    do {
      if (pageToken != null) {
        request.setPageToken(pageToken);
      }
      ListTablesResponse response = this.namespace.listTables(request);
      for (String table : response.getTables()) {
        identifiers.add(Identifier.of(namespace, table));
      }
      pageToken = response.getPageToken();
    } while (pageToken != null && !pageToken.isEmpty());

    return identifiers.toArray(new Identifier[0]);
  }

  @Override
  public boolean tableExists(Identifier ident) {
    // Handle path-based access
    if (isPathBasedIdentifier(ident)) {
      return tableExistsAtPath(ident);
    }

    // Require namespace to be configured for namespace-based access
    if (pathBasedOnly || namespace == null) {
      return false;
    }

    // Transform identifier for API call
    Identifier actualIdent = transformIdentifierForApi(ident);

    org.lance.namespace.model.TableExistsRequest request =
        new org.lance.namespace.model.TableExistsRequest();
    for (String part : actualIdent.namespace()) {
      request.addIdItem(part);
    }
    request.addIdItem(actualIdent.name());

    try {
      this.namespace.tableExists(request);
      return true;
    } catch (LanceNamespaceException e) {
      if (e.getErrorCode() == ErrorCode.TABLE_NOT_FOUND
          || e.getErrorCode() == ErrorCode.NAMESPACE_NOT_FOUND) {
        return false;
      }
      throw e;
    }
  }

  /** Checks if a table exists at a direct path. */
  private boolean tableExistsAtPath(Identifier ident) {
    String datasetUri = getDatasetUri(ident);
    LanceSparkReadOptions readOptions =
        createReadOptions(
            datasetUri, catalogConfig, Optional.empty(), Optional.empty(), Optional.empty(), name);
    try (Dataset dataset = Utils.openDatasetBuilder(readOptions).build()) {
      return true;
    } catch (Exception e) {
      return false;
    }
  }

  @Override
  public Table loadTable(Identifier ident) throws NoSuchTableException {
    return loadTableOrBranchSelector(ident, Optional.empty(), Optional.empty());
  }

  @Override
  public Table loadTable(Identifier ident, String version) throws NoSuchTableException {
    return loadTableOrBranchSelector(ident, Optional.empty(), Optional.of(version));
  }

  @Override
  public Table loadTable(Identifier ident, long timestamp) throws NoSuchTableException {
    return loadTableOrBranchSelector(ident, Optional.of(timestamp), Optional.empty());
  }

  private Table loadTableOrBranchSelector(
      Identifier ident, Optional<Long> timestamp, Optional<String> version)
      throws NoSuchTableException {
    Optional<LanceRef> branch = branchSelector(ident);
    if (!branch.isPresent()) {
      return loadTableInternal(ident, timestamp, version, Optional.empty());
    }

    try {
      ResolvedTable literal = resolveLiteralTable(ident);
      return loadResolvedTable(ident, literal, timestamp, version, Optional.empty());
    } catch (NoSuchTableException e) {
      return loadBranchSelector(ident, timestamp, version, branch.get());
    }
  }

  private ResolvedTable resolveLiteralTable(Identifier ident) throws NoSuchTableException {
    try {
      return resolveIdentifier(ident);
    } catch (LanceNamespaceException e) {
      ErrorCode code = e.getErrorCode();
      if (code == ErrorCode.NAMESPACE_NOT_FOUND || code == ErrorCode.INVALID_INPUT) {
        throw new NoSuchTableException(ident);
      }
      throw e;
    }
  }

  private Table loadBranchSelector(
      Identifier ident, Optional<Long> timestamp, Optional<String> version, LanceRef branch)
      throws NoSuchTableException {
    if (timestamp.isPresent() || version.isPresent()) {
      throw new IllegalArgumentException(
          "Cannot combine a branch identifier with VERSION AS OF or TIMESTAMP AS OF");
    }
    return loadTableInternal(parentIdent(ident), timestamp, version, Optional.of(branch));
  }

  private static Optional<LanceRef> branchSelector(Identifier ident) {
    if (ident.namespace().length == 0 || isPathBasedIdentifier(ident)) {
      return Optional.empty();
    }
    Matcher matcher = BRANCH_SUFFIX.matcher(ident.name());
    return matcher.matches() ? Optional.of(LanceRef.ofBranch(matcher.group(1))) : Optional.empty();
  }

  private static Identifier parentIdent(Identifier ident) {
    String[] namespace = ident.namespace();
    return Identifier.of(
        Arrays.copyOf(namespace, namespace.length - 1), namespace[namespace.length - 1]);
  }

  @Override
  public Table createTable(
      Identifier ident, StructType schema, Transform[] partitions, Map<String, String> properties)
      throws TableAlreadyExistsException, NoSuchNamespaceException {

    boolean pathBased = isPathBasedIdentifier(ident);
    if (!pathBased && (pathBasedOnly || namespace == null)) {
      throw new IllegalStateException(
          "Namespace not configured. Use 'impl' config for namespace-based access.");
    }
    if (!pathBased && tableExists(ident)) {
      throw new TableAlreadyExistsException(ident);
    }

    String userLocation = properties.get(CREATE_TABLE_PROPERTY_LOCATION);
    if (!pathBased && userLocation != null && !userLocation.trim().isEmpty()) {
      Optional<ExistingDataset> existing = readExistingDataset(userLocation);
      if (existing.isPresent()) {
        // Registration must preserve the existing dataset's schema, format, and config.
        Map<String, String> userProperties = copyUserTableProperties(properties);
        LanceSparkCatalogConfig.requestedStableRowIds(userProperties)
            .ifPresent(
                requested ->
                    LanceSparkCatalogConfig.validateStableRowIdsMatch(
                        existing.get().hasStableRowIds,
                        requested,
                        "when registering an existing dataset",
                        "Omit "
                            + LanceSparkCatalogConfig.TABLE_OPT_ENABLE_STABLE_ROW_IDS
                            + " or match the existing dataset's setting."));
        return registerExistingTable(
            userLocation,
            buildTableId(transformIdentifierForApi(ident)),
            existing.get().schema,
            existing.get().tableProperties,
            existing.get().fileFormatVersion,
            existing.get().hasStableRowIds,
            defineClustering(schema, partitions, properties, null));
      }
    }

    StagedTable staged = stageCreate(ident, schema, partitions, properties);
    try {
      staged.commitStagedChanges();
    } catch (RuntimeException e) {
      staged.abortStagedChanges();
      throw e;
    }
    try {
      // Return an ordinary table so subsequent writes cannot reuse the create transaction.
      return loadTable(ident);
    } catch (NoSuchTableException e) {
      throw new IllegalStateException("Created table cannot be loaded: " + ident, e);
    }
  }

  /** Probe whether a Lance dataset already exists at the given location. */
  /**
   * Reads the schema and file format version of a Lance dataset that already exists at {@code
   * location}, or empty when there is none.
   *
   * <p>Registering an existing dataset must describe it as it is: its own schema and version, not
   * the ones a {@code CREATE TABLE} statement asked for. This mirrors why {@link
   * #registerExistingTable} does not persist table properties either.
   */
  private Optional<ExistingDataset> readExistingDataset(String location) {
    try {
      LanceSparkReadOptions probeOptions =
          createReadOptions(
              location, catalogConfig, Optional.empty(), Optional.empty(), Optional.empty(), name);
      try (Dataset ds = Utils.openDatasetBuilder(probeOptions).build()) {
        return Optional.of(
            new ExistingDataset(
                LanceArrowUtils.fromArrowSchema(ds.getSchema()),
                ds.getLanceFileFormatVersion(),
                ds.getConfig(),
                ds.hasStableRowIds()));
      }
    } catch (IllegalArgumentException e) {
      return Optional.empty();
    }
  }

  /** Schema, format version, and properties read off a dataset that already exists on storage. */
  private static final class ExistingDataset {
    private final StructType schema;
    private final String fileFormatVersion;
    private final Map<String, String> tableProperties;
    private final boolean hasStableRowIds;

    ExistingDataset(
        StructType schema,
        String fileFormatVersion,
        Map<String, String> tableProperties,
        boolean hasStableRowIds) {
      this.schema = schema;
      this.fileFormatVersion = fileFormatVersion;
      this.tableProperties = tableProperties;
      this.hasStableRowIds = hasStableRowIds;
    }
  }

  /**
   * Register an existing Lance dataset at the given location with the namespace server, then return
   * a Spark Table backed by it.
   */
  private Table registerExistingTable(
      String location,
      List<String> tableIdList,
      StructType schema,
      Map<String, String> tableProperties,
      String fileFormatVersion,
      boolean hasStableRowIds,
      ClusteringDefinition clusteringDefinition) {
    try {
      RegisterTableRequest registerRequest = new RegisterTableRequest();
      tableIdList.forEach(registerRequest::addIdItem);
      registerRequest.setLocation(location);
      namespace.registerTable(registerRequest);

      DescribeTableRequest describeRequest = new DescribeTableRequest();
      tableIdList.forEach(describeRequest::addIdItem);
      DescribeTableResponse describeResponse = namespace.describeTable(describeRequest);
      Map<String, String> initialStorageOptions = describeResponse.getStorageOptions();
      boolean managedVersioning = Boolean.TRUE.equals(describeResponse.getManagedVersioning());

      // Note: we intentionally do NOT persist table properties for registered external tables.
      // The dataset already exists with its own configuration; overwriting could corrupt it.
      LanceSparkReadOptions readOptions =
          createReadOptions(
              location,
              catalogConfig,
              Optional.empty(),
              Optional.of(namespace),
              Optional.of(tableIdList),
              name);
      return createDataset(
          readOptions,
          schema,
          initialStorageOptions,
          namespaceImpl,
          namespaceProperties,
          managedVersioning,
          fileFormatVersion,
          tableProperties,
          clusteringDefinition,
          hasStableRowIds);
    } catch (Exception e) {
      deregisterQuietly(tableIdList);
      throw new RuntimeException("Failed to register existing table at location: " + location, e);
    }
  }

  /** Best-effort rollback: deregister a table from the namespace, logging any failure. */
  private void deregisterQuietly(List<String> tableIdList) {
    try {
      DeregisterTableRequest request = new DeregisterTableRequest();
      tableIdList.forEach(request::addIdItem);
      namespace.deregisterTable(request);
    } catch (Exception cleanupEx) {
      logger.warn("Failed to deregister table during rollback", cleanupEx);
    }
  }

  @Override
  public Table alterTable(Identifier ident, TableChange... changes) throws NoSuchTableException {
    Map<String, String> propsToSet = new HashMap<>();
    Set<String> keysToRemove = new HashSet<>();
    List<StructField> columnsToAdd = new ArrayList<>();

    for (TableChange change : changes) {
      if (change instanceof TableChange.SetProperty) {
        TableChange.SetProperty setProp = (TableChange.SetProperty) change;
        propsToSet.put(setProp.property(), setProp.value());
      } else if (change instanceof TableChange.RemoveProperty) {
        TableChange.RemoveProperty removeProp = (TableChange.RemoveProperty) change;
        keysToRemove.add(removeProp.property());
      } else if (change instanceof TableChange.AddColumn) {
        TableChange.AddColumn addColumn = (TableChange.AddColumn) change;
        if (addColumn.fieldNames().length != 1
            || !addColumn.isNullable()
            || addColumn.position() != null
            || addColumn.defaultValue() != null) {
          throw new UnsupportedOperationException(
              "ADD COLUMNS supports only nullable top-level columns "
                  + "without a position or default.");
        }
        MetadataBuilder metadata = new MetadataBuilder();
        if (addColumn.comment() != null) {
          metadata.putString("comment", addColumn.comment());
        }
        columnsToAdd.add(
            new StructField(
                addColumn.fieldNames()[0], addColumn.dataType(), true, metadata.build()));
      } else {
        throw new UnsupportedOperationException(
            "Unsupported table change type: "
                + change.getClass().getSimpleName()
                + ". Only ADD COLUMNS and SET/UNSET TBLPROPERTIES are supported.");
      }
    }

    if (!columnsToAdd.isEmpty() && (!propsToSet.isEmpty() || !keysToRemove.isEmpty())) {
      throw new UnsupportedOperationException(
          "Adding columns and changing table properties in one operation is not supported.");
    }

    // The properties that give a table its keys are set when the table is created or replaced.
    for (String property :
        Arrays.asList(
            LanceSparkCatalogConfig.TABLE_OPT_CLUSTERING_SCHEME, ClusteringKeys.PARTITION_BY)) {
      if (propsToSet.containsKey(property) || keysToRemove.contains(property)) {
        throw new UnsupportedOperationException(
            property + " can only be set when a table is created or replaced.");
      }
    }

    if (columnsToAdd.isEmpty() && propsToSet.isEmpty() && keysToRemove.isEmpty()) {
      // No changes to apply, just return the current table
      return loadTable(ident);
    }

    ResolvedTable resolved = resolveIdentifier(ident);

    try (Dataset dataset = Utils.openDatasetBuilder(resolved.readOptions).build()) {
      if (!columnsToAdd.isEmpty()) {
        StructType newColumns =
            SchemaConverter.processSchemaWithProperties(
                new StructType(columnsToAdd.toArray(new StructField[0])),
                dataset.getConfig(),
                dataset.getLanceFileFormatVersion());
        Schema arrowSchema = LanceArrowUtils.toArrowSchema(newColumns, "UTC", true);
        // Arrow conversion can change nested nullability; reject that before committing.
        StructType roundTripSchema = LanceArrowUtils.fromArrowSchema(arrowSchema);
        for (int i = 0; i < newColumns.fields().length; i++) {
          if (!newColumns.fields()[i].dataType().equals(roundTripSchema.fields()[i].dataType())) {
            throw new UnsupportedOperationException(
                "Cannot preserve the type of added column '"
                    + newColumns.fields()[i].name()
                    + "'.");
          }
        }
        // Native schema-only addition makes existing rows read as null without a backfill.
        dataset.addColumns(arrowSchema);
      } else {
        boolean managedVersioning =
            resolved.describeResponse != null
                && Boolean.TRUE.equals(resolved.describeResponse.getManagedVersioning());
        alterTableProperties(
            dataset, propsToSet, keysToRemove, managedVersioning, resolved.tableIdList);
      }
    }

    return loadTable(ident);
  }

  void alterTableProperties(
      Dataset dataset,
      Map<String, String> propsToSet,
      Set<String> keysToRemove,
      boolean managedVersioning,
      List<String> tableIdList) {
    for (String key : keysToRemove) {
      if (key != null
          && LanceSparkCatalogConfig.TABLE_OPT_ENABLE_STABLE_ROW_IDS.equalsIgnoreCase(
              stripOptionPrefix(key))) {
        throw new UnsupportedOperationException(
            "Cannot unset "
                + LanceSparkCatalogConfig.TABLE_OPT_ENABLE_STABLE_ROW_IDS
                + "; disabling stable row IDs is not supported.");
      }
    }

    Map<String, String> remainingProps = new HashMap<>(copyUserTableProperties(propsToSet));
    boolean hasStableRowIdsChange = false;
    String enableStableRowIdsValue = null;
    Iterator<Map.Entry<String, String>> it = remainingProps.entrySet().iterator();
    while (it.hasNext()) {
      Map.Entry<String, String> entry = it.next();
      if (LanceSparkCatalogConfig.TABLE_OPT_ENABLE_STABLE_ROW_IDS.equalsIgnoreCase(
          entry.getKey())) {
        String existingTrimmed =
            enableStableRowIdsValue == null ? null : enableStableRowIdsValue.trim();
        String incomingTrimmed = entry.getValue() == null ? null : entry.getValue().trim();
        if (hasStableRowIdsChange
            && !String.valueOf(existingTrimmed).equalsIgnoreCase(String.valueOf(incomingTrimmed))) {
          throw new IllegalArgumentException(
              "Conflicting values for "
                  + LanceSparkCatalogConfig.TABLE_OPT_ENABLE_STABLE_ROW_IDS
                  + ": '"
                  + enableStableRowIdsValue
                  + "' and '"
                  + entry.getValue()
                  + "'.");
        }
        hasStableRowIdsChange = true;
        enableStableRowIdsValue = entry.getValue();
        it.remove();
      }
    }

    boolean needsStableRowIdMigration = false;
    if (hasStableRowIdsChange) {
      boolean enableStableRowIds =
          LanceSparkCatalogConfig.parseStrictBoolean(
              LanceSparkCatalogConfig.TABLE_OPT_ENABLE_STABLE_ROW_IDS, enableStableRowIdsValue);
      if (!enableStableRowIds) {
        throw new UnsupportedOperationException(
            "Cannot set "
                + LanceSparkCatalogConfig.TABLE_OPT_ENABLE_STABLE_ROW_IDS
                + " to false; disabling stable row IDs is not supported.");
      }
      if (!dataset.hasStableRowIds()) {
        needsStableRowIdMigration = true;
      }
    }

    // Validate remaining property changes before committing the irreversible row-ID migration.
    rejectSchemaPropertiesForExistingColumns(dataset.getSchema(), remainingProps);

    if (needsStableRowIdMigration) {
      dataset.migrateToStableRowIds();
    }

    if (remainingProps.isEmpty() && keysToRemove.isEmpty()) {
      return;
    }

    Map<String, String> merged = new HashMap<>(dataset.getConfig());
    merged.putAll(remainingProps);
    keysToRemove.forEach(merged::remove);
    boolean protectSchema =
        remainingProps.keySet().stream()
            .anyMatch(key -> SchemaConverter.schemaPropertyColumn(key) != null);
    updateDatasetConfig(dataset, merged, managedVersioning, tableIdList, protectSchema);
  }

  static String stripOptionPrefix(String propertyName) {
    String normalized = propertyName;
    while (normalized.regionMatches(
        true, 0, TableCatalog.OPTION_PREFIX, 0, TableCatalog.OPTION_PREFIX.length())) {
      normalized = normalized.substring(TableCatalog.OPTION_PREFIX.length());
    }
    return normalized;
  }

  /** Allow future column properties for ADD COLUMNS, but reject changes to existing columns. */
  private static void rejectSchemaPropertiesForExistingColumns(
      Schema arrowSchema, Map<String, String> propsToSet) {
    if (propsToSet.isEmpty()) {
      return;
    }
    String[] fieldNames = LanceArrowUtils.fromArrowSchema(arrowSchema).fieldNames();
    Set<String> existingColumns = new HashSet<>(Arrays.asList(fieldNames));
    for (String property : propsToSet.keySet()) {
      String column = SchemaConverter.schemaPropertyColumn(property);
      if (column != null && existingColumns.contains(column)) {
        throw new UnsupportedOperationException(
            "Cannot set property '"
                + property
                + "' because column '"
                + column
                + "' already exists. Schema and encoding properties must be configured before"
                + " the column exists. UNSET TBLPROPERTIES removes config without changing"
                + " the stored schema.");
      }
    }
  }

  /**
   * Defines the clustering of a new table, or of the table {@code replaced} is replaced by (null
   * for a new table). Returns null when the statement gives the table no keys: no provider is
   * looked up then, so a default naming a provider that is not installed leaves plain tables alone.
   */
  private ClusteringDefinition defineClustering(
      StructType schema, Transform[] partitions, Map<String, String> properties, Dataset replaced) {
    Transform[] keys = partitions == null ? new Transform[0] : partitions;
    String partitionBy = properties.get(ClusteringKeys.PARTITION_BY);
    if (partitionBy != null) {
      boolean caseSensitive = SQLConf.get().caseSensitiveAnalysis();
      Transform[] fromProperty = ClusteringKeys.partitionBy(partitionBy, schema, caseSensitive);
      // The keys may be given in both places, as long as they agree.
      if (keys.length > 0 && !ClusteringKeys.same(keys, fromProperty, caseSensitive)) {
        throw new IllegalArgumentException(
            "PARTITIONED BY ("
                + ClusteringKeys.render(keys)
                + ") and "
                + ClusteringKeys.PARTITION_BY
                + " '"
                + partitionBy
                + "' give different partition keys. Give them in one place, or the same in both.");
      }
      keys = fromProperty;
    }
    String name = properties.get(LanceSparkCatalogConfig.TABLE_OPT_CLUSTERING_SCHEME);
    if (keys.length == 0) {
      if (name != null) {
        throw new IllegalArgumentException(
            LanceSparkCatalogConfig.TABLE_OPT_CLUSTERING_SCHEME
                + " names '"
                + name
                + "' but the statement gives the table no keys: add PARTITIONED BY or "
                + ClusteringKeys.PARTITION_BY
                + ".");
      }
      return null;
    }
    // A replaced table stays with its provider unless the statement names one.
    if (name == null && replaced != null) {
      name =
          SparkLanceShardingUtils.isEmpty(SparkLanceShardingUtils.firstShardingSpec(replaced))
              ? ClusteringSchemes.registrant(replaced)
              : ClusteringSchemes.defaultProvider().name();
    }
    return clusteringSchemeProvider(name).define(schema, keys, properties);
  }

  /** {@link #defineClustering} for a table being replaced, closing it if the statement fails. */
  private ClusteringDefinition defineClusteringOfReplacement(
      StructType schema, Transform[] partitions, Map<String, String> properties, Dataset replaced) {
    try {
      return defineClustering(schema, partitions, properties, replaced);
    } catch (RuntimeException e) {
      replaced.close();
      throw e;
    }
  }

  /** The named provider, else the catalog's default, else the session's, else the built-in one. */
  private ClusteringSchemeProvider clusteringSchemeProvider(String name) {
    if (name == null) {
      name = catalogConfig.getClusteringScheme();
    }
    if (name == null) {
      name = SQLConf.get().getConfString(ClusteringSchemes.DEFAULT_SCHEME_CONF, null);
    }
    return name == null ? ClusteringSchemes.defaultProvider() : ClusteringSchemes.byName(name);
  }

  @Override
  public boolean dropTable(Identifier ident) {
    // Handle path-based access
    if (isPathBasedIdentifier(ident)) {
      return dropTableAtPath(ident);
    }

    // Require namespace to be configured for namespace-based access
    if (pathBasedOnly || namespace == null) {
      return false;
    }

    try {
      Identifier tableId = transformIdentifierForApi(ident);
      DeregisterTableRequest deregisterRequest = new DeregisterTableRequest();
      for (String part : tableId.namespace()) {
        deregisterRequest.addIdItem(part);
      }
      deregisterRequest.addIdItem(tableId.name());
      namespace.deregisterTable(deregisterRequest);

      return true;
    } catch (LanceNamespaceException e) {
      if (e.getErrorCode() == ErrorCode.TABLE_NOT_FOUND) {
        return false;
      }
      throw e;
    } catch (Exception e) {
      throw new RuntimeException("Failed to drop Lance table: " + ident, e);
    }
  }

  /** Drops a table at a direct path. */
  private boolean dropTableAtPath(Identifier ident) {
    String datasetUri = getDatasetUri(ident);
    Dataset.drop(datasetUri, catalogConfig.getStorageOptions());
    return true;
  }

  @Override
  public boolean purgeTable(Identifier ident) {
    // Handle path-based access (same as dropTable for path-based)
    if (isPathBasedIdentifier(ident)) {
      return dropTableAtPath(ident);
    }

    // Require namespace to be configured for namespace-based access
    if (pathBasedOnly || namespace == null) {
      return false;
    }

    try {
      Identifier tableId = transformIdentifierForApi(ident);
      DropTableRequest dropRequest = new DropTableRequest();
      for (String part : tableId.namespace()) {
        dropRequest.addIdItem(part);
      }
      dropRequest.addIdItem(tableId.name());
      namespace.dropTable(dropRequest);

      return true;
    } catch (LanceNamespaceException e) {
      if (e.getErrorCode() == ErrorCode.TABLE_NOT_FOUND) {
        return false;
      }
      throw e;
    } catch (Exception e) {
      throw new RuntimeException("Failed to purge Lance table: " + ident, e);
    }
  }

  @Override
  public void renameTable(Identifier oldIdent, Identifier newIdent)
      throws NoSuchTableException, TableAlreadyExistsException {
    // Path-based rename not supported
    if (isPathBasedIdentifier(oldIdent) || isPathBasedIdentifier(newIdent)) {
      throw new UnsupportedOperationException(
          "Table renaming is not supported for path-based tables");
    }

    // Require namespace to be configured for namespace-based access
    if (pathBasedOnly || namespace == null) {
      throw new UnsupportedOperationException(
          "Namespace not configured. Use 'impl' config for namespace-based access.");
    }

    Identifier oldTableId = transformIdentifierForApi(oldIdent);
    Identifier newTableId = transformIdentifierForApi(newIdent);

    RenameTableRequest request = new RenameTableRequest();
    for (String part : oldTableId.namespace()) {
      request.addIdItem(part);
    }
    request.addIdItem(oldTableId.name());
    request.setNewTableName(newTableId.name());
    for (String part : newTableId.namespace()) {
      request.addNewNamespaceIdItem(part);
    }

    try {
      namespace.renameTable(request);
    } catch (LanceNamespaceException e) {
      if (e.getErrorCode() == ErrorCode.TABLE_NOT_FOUND) {
        throw new NoSuchTableException(oldIdent);
      }
      if (e.getErrorCode() == ErrorCode.TABLE_ALREADY_EXISTS) {
        throw new TableAlreadyExistsException(newIdent);
      }
      throw e;
    }
  }

  @Override
  public StagedTable stageCreate(
      Identifier ident, StructType schema, Transform[] partitions, Map<String, String> properties)
      throws TableAlreadyExistsException, NoSuchNamespaceException {

    ClusteringDefinition clusteringDefinition =
        defineClustering(schema, partitions, properties, null);

    // Handle path-based access
    if (isPathBasedIdentifier(ident)) {
      if (tableExistsAtPath(ident)) {
        throw new TableAlreadyExistsException(ident);
      }
      return stageCreateAtPath(ident, schema, properties, clusteringDefinition);
    }

    // Require namespace to be configured for namespace-based access
    if (pathBasedOnly || namespace == null) {
      throw new IllegalStateException(
          "Namespace not configured. Use 'impl' config for namespace-based access.");
    }

    String userLocation = properties.get(CREATE_TABLE_PROPERTY_LOCATION);

    Identifier actualIdent = transformIdentifierForApi(ident);
    List<String> tableIdList = buildTableId(actualIdent);
    CreateTableSpec spec = resolveCreateSpec(schema, properties);
    StructType processedSchema = spec.schema();
    String fileFormatVersion = spec.fileFormatVersion();
    // Validate table properties (including enable_stable_row_ids) before declaring the table in
    // the namespace so a rejected CREATE leaves no orphaned declaration behind.
    Map<String, String> userProperties = copyUserTableProperties(properties);
    boolean enableStableRowIds = catalogConfig.isEnableStableRowIds(userProperties);
    Map<String, String> configProperties = withoutEnableStableRowIds(userProperties);

    DeclareTableRequest declareRequest = new DeclareTableRequest();
    tableIdList.forEach(declareRequest::addIdItem);
    if (userLocation != null && !userLocation.trim().isEmpty()) {
      declareRequest.setLocation(userLocation);
    }
    DeclareTableResponse declareResponse = namespace.declareTable(declareRequest);
    String location = declareResponse.getLocation();
    Map<String, String> initialStorageOptions = declareResponse.getStorageOptions();
    boolean managedVersioning = Boolean.TRUE.equals(declareResponse.getManagedVersioning());

    LanceSparkReadOptions readOptions =
        createReadOptions(
            location,
            catalogConfig,
            Optional.empty(),
            Optional.of(namespace),
            Optional.of(tableIdList),
            name);

    Schema arrowSchema = LanceArrowUtils.toArrowSchema(processedSchema, "UTC", true);
    Map<String, String> merged =
        LanceRuntime.mergeStorageOptions(catalogConfig.getStorageOptions(), initialStorageOptions);
    final StagedCommitOptions commitOptions =
        StagedCommitOptions.of(
                merged,
                enableStableRowIds,
                fileFormatVersion,
                namespace,
                tableIdList,
                managedVersioning)
            .withTableProperties(configProperties);
    StagedCommit stagedCommit = StagedCommit.forNewTable(arrowSchema, location, commitOptions);
    stagedCommit.setClusteringDefinition(clusteringDefinition);
    return createStagedDataset(
        readOptions,
        processedSchema,
        initialStorageOptions,
        namespaceImpl,
        namespaceProperties,
        managedVersioning,
        stagedCommit,
        fileFormatVersion,
        configProperties,
        clusteringDefinition);
  }

  /** Stage create a table at a direct path. */
  private StagedTable stageCreateAtPath(
      Identifier ident,
      StructType schema,
      Map<String, String> properties,
      ClusteringDefinition clusteringDefinition) {
    String datasetUri = getDatasetUri(ident);
    CreateTableSpec spec = resolveCreateSpec(schema, properties);
    StructType processedSchema = spec.schema();
    String fileFormatVersion = spec.fileFormatVersion();

    LanceSparkReadOptions readOptions =
        createReadOptions(
            datasetUri, catalogConfig, Optional.empty(), Optional.empty(), Optional.empty(), name);

    Map<String, String> userProperties = copyUserTableProperties(properties);
    boolean enableStableRowIds = catalogConfig.isEnableStableRowIds(userProperties);
    Map<String, String> configProperties = withoutEnableStableRowIds(userProperties);
    Schema arrowSchema = LanceArrowUtils.toArrowSchema(processedSchema, "UTC", true);
    final StagedCommitOptions commitOptions =
        StagedCommitOptions.pathBased(
                catalogConfig.getStorageOptions(), enableStableRowIds, fileFormatVersion)
            .withTableProperties(configProperties);
    StagedCommit stagedCommit = StagedCommit.forNewTable(arrowSchema, datasetUri, commitOptions);
    stagedCommit.setClusteringDefinition(clusteringDefinition);
    return createStagedDataset(
        readOptions,
        processedSchema,
        null,
        null,
        null,
        false,
        stagedCommit,
        fileFormatVersion,
        configProperties,
        clusteringDefinition);
  }

  @Override
  public StagedTable stageReplace(
      Identifier ident, StructType schema, Transform[] partitions, Map<String, String> properties)
      throws NoSuchNamespaceException, NoSuchTableException {

    // Handle path-based access
    if (isPathBasedIdentifier(ident)) {
      return stageReplaceAtPath(ident, schema, partitions, properties);
    }

    ResolvedTable resolved = resolveIdentifier(ident);
    DescribeTableResponse describeResponse = resolved.describeResponse;
    Map<String, String> initialStorageOptions = describeResponse.getStorageOptions();
    boolean managedVersioning = Boolean.TRUE.equals(describeResponse.getManagedVersioning());

    Dataset ds = Utils.openDatasetBuilder(resolved.readOptions).build();
    ClusteringDefinition clusteringDefinition =
        defineClusteringOfReplacement(schema, partitions, properties, ds);
    Map<String, String> userProperties = copyUserTableProperties(properties);
    boolean enableStableRowIds = resolveReplaceStableRowIds(userProperties, ds);
    CreateTableSpec spec = resolveReplaceSpec(schema, properties, ds);
    Map<String, String> configProperties = withoutEnableStableRowIds(userProperties);
    Map<String, String> tableProperties = new HashMap<>(ds.getConfig());
    tableProperties.putAll(configProperties);
    StructType processedSchema = spec.schema();
    Schema arrowSchema = LanceArrowUtils.toArrowSchema(processedSchema, "UTC", true);
    Map<String, String> merged =
        LanceRuntime.mergeStorageOptions(catalogConfig.getStorageOptions(), initialStorageOptions);
    final StagedCommitOptions commitOptions =
        StagedCommitOptions.of(
                merged,
                enableStableRowIds,
                spec.fileFormatVersion(),
                namespace,
                resolved.tableIdList,
                managedVersioning)
            .withTableProperties(configProperties);
    StagedCommit stagedCommit = StagedCommit.forExistingTable(ds, arrowSchema, commitOptions);
    stagedCommit.setClusteringDefinition(clusteringDefinition);
    return createStagedDataset(
        resolved.readOptions,
        processedSchema,
        initialStorageOptions,
        namespaceImpl,
        namespaceProperties,
        managedVersioning,
        stagedCommit,
        spec.fragmentFileFormatVersion(),
        tableProperties,
        clusteringDefinition);
  }

  /** Stage replace a table at a direct path. */
  private StagedTable stageReplaceAtPath(
      Identifier ident, StructType schema, Transform[] partitions, Map<String, String> properties)
      throws NoSuchTableException {
    String datasetUri = getDatasetUri(ident);

    LanceSparkReadOptions readOptions =
        createReadOptions(
            datasetUri, catalogConfig, Optional.empty(), Optional.empty(), Optional.empty(), name);

    Dataset ds;
    try {
      ds = Utils.openDatasetBuilder(readOptions).build();
    } catch (Exception e) {
      throw new NoSuchTableException(ident);
    }

    ClusteringDefinition clusteringDefinition =
        defineClusteringOfReplacement(schema, partitions, properties, ds);
    Map<String, String> userProperties = copyUserTableProperties(properties);
    boolean enableStableRowIds = resolveReplaceStableRowIds(userProperties, ds);
    CreateTableSpec spec = resolveReplaceSpec(schema, properties, ds);
    Map<String, String> configProperties = withoutEnableStableRowIds(userProperties);
    Map<String, String> tableProperties = new HashMap<>(ds.getConfig());
    tableProperties.putAll(configProperties);
    StructType processedSchema = spec.schema();
    Schema arrowSchema = LanceArrowUtils.toArrowSchema(processedSchema, "UTC", true);
    final StagedCommitOptions commitOptions =
        StagedCommitOptions.pathBased(
                catalogConfig.getStorageOptions(), enableStableRowIds, spec.fileFormatVersion())
            .withTableProperties(configProperties);
    StagedCommit stagedCommit = StagedCommit.forExistingTable(ds, arrowSchema, commitOptions);
    stagedCommit.setClusteringDefinition(clusteringDefinition);
    return createStagedDataset(
        readOptions,
        processedSchema,
        null,
        null,
        null,
        false,
        stagedCommit,
        spec.fragmentFileFormatVersion(),
        tableProperties,
        clusteringDefinition);
  }

  @Override
  public StagedTable stageCreateOrReplace(
      Identifier ident, StructType schema, Transform[] partitions, Map<String, String> properties)
      throws NoSuchNamespaceException {

    // Handle path-based access
    if (isPathBasedIdentifier(ident)) {
      return stageCreateOrReplaceAtPath(ident, schema, partitions, properties);
    }

    // Require namespace to be configured for namespace-based access
    if (pathBasedOnly || namespace == null) {
      throw new IllegalStateException(
          "Namespace not configured. Use 'impl' config for namespace-based access.");
    }

    String userLocation = properties.get(CREATE_TABLE_PROPERTY_LOCATION);

    Identifier actualIdent = transformIdentifierForApi(ident);
    List<String> tableIdList = buildTableId(actualIdent);

    Map<String, String> userProperties = copyUserTableProperties(properties);
    boolean exists = tableExists(ident);
    String location;
    Map<String, String> initialStorageOptions;
    boolean managedVersioning;
    CreateTableSpec createSpec = null;
    ClusteringDefinition clusteringDefinition = null;
    boolean newTableEnableStableRowIds = false;

    if (!exists) {
      clusteringDefinition = defineClustering(schema, partitions, properties, null);
      createSpec = resolveCreateSpec(schema, properties);
      // Validate enable_stable_row_ids before declaring the table so a rejected CREATE OR REPLACE
      // leaves no orphaned namespace declaration behind.
      newTableEnableStableRowIds = catalogConfig.isEnableStableRowIds(userProperties);
      DeclareTableRequest declareRequest = new DeclareTableRequest();
      tableIdList.forEach(declareRequest::addIdItem);
      if (userLocation != null && !userLocation.trim().isEmpty()) {
        declareRequest.setLocation(userLocation);
      }
      DeclareTableResponse declareResponse = namespace.declareTable(declareRequest);
      location = declareResponse.getLocation();
      initialStorageOptions = declareResponse.getStorageOptions();
      managedVersioning = Boolean.TRUE.equals(declareResponse.getManagedVersioning());
    } else {
      DescribeTableRequest describeRequest = new DescribeTableRequest();
      tableIdList.forEach(describeRequest::addIdItem);
      DescribeTableResponse describeResponse = namespace.describeTable(describeRequest);
      location = describeResponse.getLocation();
      initialStorageOptions = describeResponse.getStorageOptions();
      managedVersioning = Boolean.TRUE.equals(describeResponse.getManagedVersioning());
    }

    LanceSparkReadOptions readOptions =
        createReadOptions(
            location,
            catalogConfig,
            Optional.empty(),
            Optional.of(namespace),
            Optional.of(tableIdList),
            name);

    Map<String, String> merged =
        LanceRuntime.mergeStorageOptions(catalogConfig.getStorageOptions(), initialStorageOptions);
    Map<String, String> configProperties = withoutEnableStableRowIds(userProperties);
    Map<String, String> tableProperties = new HashMap<>();
    boolean enableStableRowIds;
    CreateTableSpec spec;
    StagedCommit stagedCommit;
    if (exists) {
      Dataset ds = Utils.openDatasetBuilder(readOptions).build();
      enableStableRowIds = resolveReplaceStableRowIds(userProperties, ds);
      clusteringDefinition = defineClusteringOfReplacement(schema, partitions, properties, ds);
      spec = resolveReplaceSpec(schema, properties, ds);
      tableProperties.putAll(ds.getConfig());
      Schema arrowSchema = LanceArrowUtils.toArrowSchema(spec.schema(), "UTC", true);
      final StagedCommitOptions commitOptions =
          StagedCommitOptions.of(
                  merged,
                  enableStableRowIds,
                  spec.fileFormatVersion(),
                  namespace,
                  tableIdList,
                  managedVersioning)
              .withTableProperties(configProperties);
      stagedCommit = StagedCommit.forExistingTable(ds, arrowSchema, commitOptions);
    } else {
      spec = createSpec;
      enableStableRowIds = newTableEnableStableRowIds;
      Schema arrowSchema = LanceArrowUtils.toArrowSchema(spec.schema(), "UTC", true);
      final StagedCommitOptions commitOptions =
          StagedCommitOptions.of(
                  merged,
                  enableStableRowIds,
                  spec.fileFormatVersion(),
                  namespace,
                  tableIdList,
                  managedVersioning)
              .withTableProperties(configProperties);
      stagedCommit = StagedCommit.forNewTable(arrowSchema, location, commitOptions);
    }
    tableProperties.putAll(configProperties);
    stagedCommit.setClusteringDefinition(clusteringDefinition);
    return createStagedDataset(
        readOptions,
        spec.schema(),
        initialStorageOptions,
        namespaceImpl,
        namespaceProperties,
        managedVersioning,
        stagedCommit,
        spec.fragmentFileFormatVersion(),
        tableProperties,
        clusteringDefinition);
  }

  /** Stage create or replace a table at a direct path. */
  private StagedTable stageCreateOrReplaceAtPath(
      Identifier ident, StructType schema, Transform[] partitions, Map<String, String> properties) {
    String datasetUri = getDatasetUri(ident);

    LanceSparkReadOptions readOptions =
        createReadOptions(
            datasetUri, catalogConfig, Optional.empty(), Optional.empty(), Optional.empty(), name);

    boolean exists = tableExistsAtPath(ident);
    Map<String, String> userProperties = copyUserTableProperties(properties);
    Map<String, String> configProperties = withoutEnableStableRowIds(userProperties);
    Map<String, String> tableProperties = new HashMap<>();
    boolean enableStableRowIds;
    CreateTableSpec spec;
    StagedCommit stagedCommit;
    ClusteringDefinition clusteringDefinition;
    if (exists) {
      Dataset ds = Utils.openDatasetBuilder(readOptions).build();
      enableStableRowIds = resolveReplaceStableRowIds(userProperties, ds);
      clusteringDefinition = defineClusteringOfReplacement(schema, partitions, properties, ds);
      spec = resolveReplaceSpec(schema, properties, ds);
      tableProperties.putAll(ds.getConfig());
      Schema arrowSchema = LanceArrowUtils.toArrowSchema(spec.schema(), "UTC", true);
      final StagedCommitOptions commitOptions =
          StagedCommitOptions.pathBased(
                  catalogConfig.getStorageOptions(), enableStableRowIds, spec.fileFormatVersion())
              .withTableProperties(configProperties);
      stagedCommit = StagedCommit.forExistingTable(ds, arrowSchema, commitOptions);
    } else {
      clusteringDefinition = defineClustering(schema, partitions, properties, null);
      spec = resolveCreateSpec(schema, properties);
      enableStableRowIds = catalogConfig.isEnableStableRowIds(userProperties);
      Schema arrowSchema = LanceArrowUtils.toArrowSchema(spec.schema(), "UTC", true);
      final StagedCommitOptions commitOptions =
          StagedCommitOptions.pathBased(
                  catalogConfig.getStorageOptions(), enableStableRowIds, spec.fileFormatVersion())
              .withTableProperties(configProperties);
      stagedCommit = StagedCommit.forNewTable(arrowSchema, datasetUri, commitOptions);
    }
    tableProperties.putAll(configProperties);
    stagedCommit.setClusteringDefinition(clusteringDefinition);
    return createStagedDataset(
        readOptions,
        spec.schema(),
        null,
        null,
        null,
        false,
        stagedCommit,
        spec.fragmentFileFormatVersion(),
        tableProperties,
        clusteringDefinition);
  }

  /**
   * Result of resolving an {@link Identifier} to read options. Bundles the read options with the
   * optional {@link DescribeTableResponse} (present only for namespace-based identifiers).
   */
  private static class ResolvedTable {
    final LanceSparkReadOptions readOptions;

    /** Non-null only for namespace-based tables. */
    final DescribeTableResponse describeResponse;

    /** Non-null only for namespace-based tables. */
    final List<String> tableIdList;

    ResolvedTable(
        LanceSparkReadOptions readOptions,
        DescribeTableResponse describeResponse,
        List<String> tableIdList) {
      this.readOptions = readOptions;
      this.describeResponse = describeResponse;
      this.tableIdList = tableIdList;
    }
  }

  /**
   * Resolves an identifier into {@link LanceSparkReadOptions} by handling both path-based and
   * namespace-based access patterns. For namespace-based identifiers the {@link
   * DescribeTableResponse} is also returned so callers can access additional metadata such as
   * storage options and managed-versioning flags.
   */
  private ResolvedTable resolveIdentifier(Identifier ident) throws NoSuchTableException {
    if (isPathBasedIdentifier(ident)) {
      String datasetUri = getDatasetUri(ident);
      LanceSparkReadOptions readOptions =
          createReadOptions(
              datasetUri,
              catalogConfig,
              Optional.empty(),
              Optional.empty(),
              Optional.empty(),
              name);
      return new ResolvedTable(readOptions, null, null);
    }

    if (pathBasedOnly || namespace == null) {
      throw new IllegalStateException(
          "Namespace not configured. Use 'impl' config for namespace-based access.");
    }

    Identifier actualIdent = transformIdentifierForApi(ident);
    List<String> tableIdList = buildTableId(actualIdent);
    DescribeTableRequest describeRequest = new DescribeTableRequest();
    tableIdList.forEach(describeRequest::addIdItem);
    DescribeTableResponse describeResponse = describeTableOrThrow(describeRequest, ident);
    String location = describeResponse.getLocation();
    LanceSparkReadOptions readOptions =
        createReadOptions(
            location,
            catalogConfig,
            Optional.empty(),
            Optional.of(namespace),
            Optional.of(tableIdList),
            name);
    return new ResolvedTable(readOptions, describeResponse, tableIdList);
  }

  /**
   * Removes the virtual "default" prefix from a Spark identifier in single-level mode. For example:
   * - ["default", "table"] -> ["table"] - ["default"] -> [] (root namespace) - ["other", "table"]
   * -> ["other", "table"] (unchanged)
   */
  private Identifier removeSingleLevelPrefixFromId(Identifier identifier) {
    if (!singleLevelNs) {
      return identifier;
    }

    String[] newNamespace = removeSingleLevelPrefixFromNamespace(identifier.namespace());
    return Identifier.of(newNamespace, identifier.name());
  }

  /**
   * Transforms an identifier for API calls by removing single-level prefix and adding parent
   * prefix.
   */
  private Identifier transformIdentifierForApi(Identifier identifier) {
    Identifier transformed = removeSingleLevelPrefixFromId(identifier);
    String[] namespace = addParentPrefix(transformed.namespace());
    return Identifier.of(namespace, transformed.name());
  }

  /**
   * Removes the virtual "default" prefix from a namespace array in single-level mode. For example:
   * - ["default"] -> [] - ["default", "subnamespace"] -> ["subnamespace"] - ["other"] -> ["other"]
   * (unchanged)
   */
  private String[] removeSingleLevelPrefixFromNamespace(String[] namespace) {
    if (!singleLevelNs) {
      return namespace;
    }

    // Check if the first namespace part matches "default"
    if (namespace.length > 0 && "default".equals(namespace[0])) {
      // Remove the "default" prefix from namespace
      String[] newNamespace = new String[namespace.length - 1];
      System.arraycopy(namespace, 1, newNamespace, 0, namespace.length - 1);
      return newNamespace;
    }

    return namespace;
  }

  /**
   * Determines whether to use single-level mode for REST implementations by testing ListNamespaces.
   * If ListNamespaces fails, assumes flat namespace structure and enables single-level mode.
   * Visible for testing.
   *
   * @return true if ListNamespaces fails (single-level mode), false otherwise
   */
  static boolean determineSingleLevelNsForRest(
      LanceNamespace namespace, Optional<List<String>> parentPrefix) {
    try {
      org.lance.namespace.model.ListNamespacesRequest request =
          new org.lance.namespace.model.ListNamespacesRequest();
      // Add parent prefix to empty namespace (root)
      if (parentPrefix.isPresent()) {
        request.setId(parentPrefix.get());
      }
      namespace.listNamespaces(request);
      return false;
    } catch (Exception e) {
      logger.info(
          "REST namespace ListNamespaces failed, "
              + "falling back to flat table structure with single_level_ns=true");
      return true;
    }
  }

  /**
   * Adds parent prefix to namespace array for API calls. For example, with
   * parentPrefix=["catalog1"], ["ns1"] becomes ["catalog1", "ns1"]
   */
  private String[] addParentPrefix(String[] namespace) {
    if (parentPrefix.isEmpty()) {
      return namespace;
    }

    List<String> result = new ArrayList<>(parentPrefix.get());
    result.addAll(Arrays.asList(namespace));
    return result.toArray(new String[0]);
  }

  /**
   * Builds the table ID list from an identifier for use with namespace operations. The table ID
   * includes both the namespace parts and the table name.
   */
  private List<String> buildTableId(Identifier ident) {
    return Stream.concat(Arrays.stream(ident.namespace()), Stream.of(ident.name()))
        .collect(Collectors.toList());
  }

  private static Map<String, String> copyUserTableProperties(Map<String, String> properties) {
    if (properties == null || properties.isEmpty()) {
      return Collections.emptyMap();
    }

    Map<String, String> normalizedProperties = new HashMap<>();
    Map<String, String> optionProperties = new HashMap<>();

    for (Map.Entry<String, String> entry : properties.entrySet()) {
      String propertyName = entry.getKey();

      if (!propertyName.regionMatches(
          true, 0, TableCatalog.OPTION_PREFIX, 0, TableCatalog.OPTION_PREFIX.length())) {
        normalizedProperties.put(propertyName, entry.getValue());
        continue;
      }

      // Strip repeated aliases so reserved properties cannot bypass filtering.
      String normalizedPropertyName = stripOptionPrefix(propertyName);

      optionProperties.put(normalizedPropertyName, entry.getValue());
    }

    // OPTIONS override bare properties with the same normalized name.
    normalizedProperties.putAll(optionProperties);

    // Classify case-insensitively without changing stored property names.
    normalizedProperties
        .entrySet()
        .removeIf(
            entry -> {
              String lowerCasePropertyName = entry.getKey().toLowerCase(Locale.ROOT);
              return SPARK_RESERVED_TABLE_PROPERTIES.contains(lowerCasePropertyName)
                  || CLUSTERING_PROPERTIES.contains(entry.getKey())
                  || lowerCasePropertyName.startsWith(LanceSparkCatalogConfig.STORAGE_PREFIX)
                  || TransactionProperties.isOption(lowerCasePropertyName);
            });

    return normalizedProperties.isEmpty() ? Collections.emptyMap() : normalizedProperties;
  }

  /**
   * Resolves {@code enable_stable_row_ids} for replacing an existing table.
   *
   * <p>Lance preserves the existing dataset's manifest stable row IDs state across overwrites, so
   * replacing a table keeps {@code existingDataset.hasStableRowIds()} regardless of catalog
   * defaults. If the replacement explicitly requests a contradicting {@code enable_stable_row_ids}
   * property, this rejects it and closes {@code existingDataset}.
   */
  private static boolean resolveReplaceStableRowIds(
      Map<String, String> normalizedProperties, Dataset existingDataset) {
    try {
      boolean existing = existingDataset.hasStableRowIds();
      LanceSparkCatalogConfig.requestedStableRowIds(normalizedProperties)
          .ifPresent(
              requested ->
                  LanceSparkCatalogConfig.validateStableRowIdsMatch(
                      existing,
                      requested,
                      "when replacing an existing table",
                      "Omit "
                          + LanceSparkCatalogConfig.TABLE_OPT_ENABLE_STABLE_ROW_IDS
                          + " or match the existing table's setting."));
      return existing;
    } catch (RuntimeException e) {
      existingDataset.close();
      throw e;
    }
  }

  private static Map<String, String> withoutEnableStableRowIds(Map<String, String> properties) {
    if (properties.isEmpty()) {
      return properties;
    }
    Map<String, String> copy = new HashMap<>(properties);
    copy.keySet()
        .removeIf(LanceSparkCatalogConfig.TABLE_OPT_ENABLE_STABLE_ROW_IDS::equalsIgnoreCase);
    return copy.isEmpty() ? Collections.emptyMap() : copy;
  }

  private void updateDatasetConfig(
      Dataset dataset,
      Map<String, String> config,
      boolean managedVersioning,
      List<String> tableIdList,
      boolean protectSchema) {
    UpdateMap updateMap = UpdateMap.builder().updates(config).replace(true).build();
    UpdateConfig.Builder updateConfig = UpdateConfig.builder().configUpdates(updateMap);
    if (protectSchema) {
      // A config-only update can rebase over ADD COLUMNS. Retaining schema metadata makes
      // Lance reject concurrent Merge/Overwrite commits, preserving the schema we validated.
      Map<String, String> metadata = dataset.getSchema().getCustomMetadata();
      updateConfig.schemaMetadataUpdates(
          UpdateMap.builder()
              .updates(metadata == null ? Map.of() : metadata)
              .replace(true)
              .build());
    }
    CommitBuilder commitBuilder = new CommitBuilder(dataset);
    if (managedVersioning) {
      commitBuilder
          .namespaceClient(namespace)
          .tableId(tableIdList)
          .namespaceClientManagedVersioning(true);
    }
    try (Transaction txn =
            new Transaction.Builder()
                .readVersion(dataset.version())
                .operation(updateConfig.build())
                .build();
        Dataset committed = commitBuilder.execute(txn)) {
      // auto-close txn and committed dataset
    }
  }

  private LanceRef parseVersionRef(String version) {
    try {
      return LanceRef.ofMain(Utils.parseVersion(version));
    } catch (NumberFormatException e) {
      return LanceRef.ofTag(version);
    }
  }

  private Table loadTableInternal(
      Identifier ident,
      Optional<Long> timestamp,
      Optional<String> version,
      Optional<LanceRef> branchRef)
      throws NoSuchTableException {

    // Handle path-based access
    if (isPathBasedIdentifier(ident)) {
      return loadTableFromPath(ident, timestamp, version, branchRef);
    }

    return loadResolvedTable(ident, resolveIdentifier(ident), timestamp, version, branchRef);
  }

  private Table loadResolvedTable(
      Identifier ident,
      ResolvedTable resolved,
      Optional<Long> timestamp,
      Optional<String> version,
      Optional<LanceRef> branchRef)
      throws NoSuchTableException {
    DescribeTableResponse describeResponse = resolved.describeResponse;
    Map<String, String> initialStorageOptions = describeResponse.getStorageOptions();

    Optional<LanceRef> ref = branchRef;
    if (timestamp.isPresent()) {
      try (Dataset dataset = Utils.openDatasetBuilder(resolved.readOptions).build()) {
        ref =
            Optional.of(
                LanceRef.ofMain(Utils.findVersion(dataset.listVersions(), timestamp.get())));
      } catch (TableNotFoundException e) {
        throw new NoSuchTableException(ident);
      }
    } else if (version.isPresent()) {
      ref = Optional.of(parseVersionRef(version.get()));
    }

    LanceSparkReadOptions readOptions =
        ref.isPresent() ? resolved.readOptions.withRef(ref.get()) : resolved.readOptions;

    // Read schema, file format version, and config from the dataset
    String fileFormatVersion;
    StructType schema;
    Map<String, String> tableProperties;
    boolean hasStableRowIds;
    try (Dataset dataset = Utils.openDatasetBuilder(readOptions).build()) {
      schema = LanceArrowUtils.fromArrowSchema(dataset.getSchema());
      fileFormatVersion = dataset.getLanceFileFormatVersion();
      tableProperties = dataset.getConfig();
      hasStableRowIds = dataset.hasStableRowIds();
      readOptions = pinLoadedBranch(readOptions, dataset);
    }

    // Create read options with namespace support
    boolean managedVersioning = Boolean.TRUE.equals(describeResponse.getManagedVersioning());
    return createDataset(
        readOptions,
        schema,
        initialStorageOptions,
        namespaceImpl,
        namespaceProperties,
        managedVersioning,
        fileFormatVersion,
        tableProperties,
        null,
        hasStableRowIds);
  }

  /**
   * Calls namespace.describeTable and translates table-not-found errors into Spark's {@link
   * NoSuchTableException}.
   *
   * <p>Catches {@link LanceNamespaceException} with {@link ErrorCode#TABLE_NOT_FOUND}, which covers
   * {@link TableNotFoundException} (a subclass of {@link LanceNamespaceException}).
   *
   * <p>This helper should be used at call sites where {@code NoSuchTableException} is the expected
   * outcome for missing tables (e.g. {@code loadTableInternal}, {@code stageReplace}). Call sites
   * where the table is known to exist (e.g. post-creation) should call {@code
   * namespace.describeTable()} directly, since a missing table there indicates an unexpected error.
   */
  private DescribeTableResponse describeTableOrThrow(DescribeTableRequest request, Identifier ident)
      throws NoSuchTableException {
    try {
      return namespace.describeTable(request);
    } catch (LanceNamespaceException e) {
      if (e.getErrorCode() == ErrorCode.TABLE_NOT_FOUND) {
        throw new NoSuchTableException(ident);
      }
      throw e;
    }
  }

  /**
   * Loads a table from a direct path. This supports path-based access patterns like
   * spark.read.format("lance").load(path).
   */
  private Table loadTableFromPath(
      Identifier ident,
      Optional<Long> timestamp,
      Optional<String> version,
      Optional<LanceRef> branchRef)
      throws NoSuchTableException {
    String datasetUri = getDatasetUri(ident);

    LanceSparkReadOptions baseReadOptions =
        createReadOptions(
            datasetUri, catalogConfig, Optional.empty(), Optional.empty(), Optional.empty(), name);
    Optional<LanceRef> ref = branchRef;
    if (version.isPresent()) {
      ref = Optional.of(parseVersionRef(version.get()));
    } else if (timestamp.isPresent()) {
      try (Dataset dataset = Utils.openDatasetBuilder(baseReadOptions).build()) {
        ref =
            Optional.of(
                LanceRef.ofMain(Utils.findVersion(dataset.listVersions(), timestamp.get())));
      } catch (IllegalArgumentException e) {
        throw new NoSuchTableException(ident);
      } catch (Exception e) {
        if (looksLikeStorageAuthFailure(e)) {
          throw describePathAccessError(datasetUri, e);
        }
        throw e;
      }
    }

    LanceSparkReadOptions readOptions =
        ref.isPresent() ? baseReadOptions.withRef(ref.get()) : baseReadOptions;

    // Read schema, file format version, and config from the dataset
    String fileFormatVersion;
    StructType schema;
    Map<String, String> tableProperties;
    boolean hasStableRowIds;
    try (Dataset dataset = Utils.openDatasetBuilder(readOptions).build()) {
      schema = LanceArrowUtils.fromArrowSchema(dataset.getSchema());
      fileFormatVersion = dataset.getLanceFileFormatVersion();
      tableProperties = dataset.getConfig();
      hasStableRowIds = dataset.hasStableRowIds();
      readOptions = pinLoadedBranch(readOptions, dataset);
    } catch (IllegalArgumentException e) {
      throw new NoSuchTableException(ident);
    } catch (Exception e) {
      // The native open throws java.io.IOException for storage errors without declaring it, so
      // catch Exception; anything that is not an auth failure is rethrown unchanged.
      if (looksLikeStorageAuthFailure(e)) {
        throw describePathAccessError(datasetUri, e);
      }
      throw e;
    }

    return createDataset(
        readOptions,
        schema,
        null,
        null,
        null,
        false,
        fileFormatVersion,
        tableProperties,
        null,
        hasStableRowIds);
  }

  // Substrings (matched case-insensitively) that indicate a native open failed on storage
  // authentication/authorization rather than on a missing or corrupt dataset. Best-effort: a miss
  // simply yields the raw native error, i.e. today's behavior. HTTP status codes are matched by
  // their reason phrase, not by number: native messages also carry ports and timings (e.g. "in
  // 403.5µs"), so a bare "403" would match unrelated errors.
  private static final String[] STORAGE_AUTH_ERROR_MARKERS = {
    "identity/oauth2/token",
    "token request",
    "managed identity",
    "credential",
    "authenticat",
    "authoriz",
    "forbidden",
    "access denied",
    "accessdenied",
    "signaturedoesnotmatch",
    "invalidaccesskeyid",
  };

  /**
   * Returns {@code true} if {@code error} or any of its causes carries a message that looks like a
   * storage authentication/authorization failure (e.g. a dropped SAS token falling back to the
   * Azure MSI/IMDS credential chain). Best-effort and message-based, since the native object-store
   * error is surfaced only as text.
   */
  static boolean looksLikeStorageAuthFailure(Throwable error) {
    for (Throwable cause = error; cause != null; cause = cause.getCause()) {
      String message = cause.getMessage();
      if (message == null) {
        continue;
      }
      String lower = message.toLowerCase(Locale.ROOT);
      for (String marker : STORAGE_AUTH_ERROR_MARKERS) {
        if (lower.contains(marker)) {
          return true;
        }
      }
    }
    return false;
  }

  /**
   * Wraps a native open failure on path-based access that {@link #looksLikeStorageAuthFailure}
   * classified as a storage authentication error, adding actionable guidance and keeping {@code
   * error} as the cause.
   *
   * <p>Path-based access ({@code spark.read.format("lance").load(uri)}) routes through {@code
   * SupportsCatalogOptions}, which forwards only the table identifier to the catalog — never the
   * per-read {@code .option(...)} map. Storage credentials passed that way (e.g. an Azure SAS
   * token) are therefore dropped before reaching the object store, and the open falls back to the
   * default credential chain, surfacing a confusing error far from the real cause (e.g. an Azure
   * MSI/IMDS token request failure). This points the user at the supported alternatives.
   */
  static IllegalStateException describePathAccessError(String datasetUri, Exception error) {
    return new IllegalStateException(
        "Failed to open Lance dataset at "
            + datasetUri
            + " and the underlying error looks like a storage authentication failure. Note that "
            + "storage credentials passed via .option(...) are not applied to path-based access: "
            + "only the table identifier is forwarded to the catalog, so a SAS token or account "
            + "key set that way is dropped before reaching the object store. Configure storage "
            + "credentials on the catalog instead — e.g. spark.sql.catalog.<name>.storage.<key> — "
            + "or supply them via environment variables or a managed identity. Underlying error: "
            + error.getMessage(),
        error);
  }

  private static LanceSparkReadOptions pinLoadedBranch(
      LanceSparkReadOptions readOptions, Dataset dataset) {
    LanceRef ref = readOptions.getRef();
    if (ref == null || !ref.isBranch()) {
      return readOptions;
    }
    return readOptions.withRef(Utils.pinOpenedRef(dataset, ref));
  }

  public abstract LanceDataset createDataset(
      LanceSparkReadOptions readOptions,
      StructType sparkSchema,
      Map<String, String> initialStorageOptions,
      String namespaceImpl,
      Map<String, String> namespaceProperties,
      boolean managedVersioning,
      String fileFormatVersion,
      Map<String, String> tableProperties,
      ClusteringDefinition clusteringDefinition,
      boolean hasStableRowIds);

  public abstract LanceDataset createStagedDataset(
      LanceSparkReadOptions readOptions,
      StructType sparkSchema,
      Map<String, String> initialStorageOptions,
      String namespaceImpl,
      Map<String, String> namespaceProperties,
      boolean managedVersioning,
      StagedCommit stagedCommit,
      String fileFormatVersion,
      Map<String, String> tableProperties,
      ClusteringDefinition clusteringDefinition);
}
