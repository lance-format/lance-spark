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

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * Catalog-level configuration for Lance Spark connector.
 *
 * <p>This class contains only catalog-level settings that apply to all operations. For
 * operation-specific settings, use {@link LanceSparkReadOptions} or {@link LanceSparkWriteOptions}.
 *
 * <p>Configuration is split into two maps:
 *
 * <ul>
 *   <li>{@code storageOptions} - Cloud storage credentials and connection settings
 *   <li>{@code tableOptions} - Default options applied to new table creation
 * </ul>
 *
 * <p>Known table option keys:
 *
 * <ul>
 *   <li>{@code enable_stable_row_ids} - Enable stable row IDs and CDF support (default: false; may
 *       be overridden to {@code true} for tests via {@link #TEST_DEFAULT_STABLE_ROW_IDS_PROPERTY})
 *   <li>{@code file_format_version} - File format version for new tables
 *   <li>{@code clustering_scheme} - Clustering scheme provider of new tables that are given keys
 * </ul>
 */
public class LanceSparkCatalogConfig {

  private static final Logger LOG = LoggerFactory.getLogger(LanceSparkCatalogConfig.class);

  public static final String STORAGE_PREFIX = "storage.";

  /** Known table option keys. */
  public static final String TABLE_OPT_ENABLE_STABLE_ROW_IDS = "enable_stable_row_ids";

  /**
   * System property used by tests and CI to default {@code enable_stable_row_ids} to {@code true}
   * for newly created tables. Explicit catalog config, table properties, and write options always
   * take precedence. Package-private to keep this test hook out of the public API.
   */
  static final String TEST_DEFAULT_STABLE_ROW_IDS_PROPERTY = "lance.spark.test.defaultStableRowIds";

  public static final String TABLE_OPT_FILE_FORMAT_VERSION = "file_format_version";

  /** Provider of new keyed tables; a statement's TBLPROPERTIES may name its own. */
  public static final String TABLE_OPT_CLUSTERING_SCHEME = "clustering_scheme";

  /** Catalog option selecting the registered index cache backend by URI. */
  public static final String CACHE_OPT_INDEX_BACKEND = "index_cache_backend";

  /** Catalog option selecting the registered metadata cache backend by URI. */
  public static final String CACHE_OPT_METADATA_BACKEND = "metadata_cache_backend";

  private final Map<String, String> storageOptions;
  private final Map<String, String> tableOptions;
  private final String indexCacheBackend;
  private final String metadataCacheBackend;
  private final boolean defaultEnableStableRowIds;

  private LanceSparkCatalogConfig(Builder builder) {
    this.storageOptions = Collections.unmodifiableMap(new HashMap<>(builder.storageOptions));
    this.tableOptions = Collections.unmodifiableMap(new HashMap<>(builder.tableOptions));
    this.indexCacheBackend = builder.indexCacheBackend;
    this.metadataCacheBackend = builder.metadataCacheBackend;
    Optional<Boolean> configuredStableRowIds = requestedStableRowIds(this.tableOptions);
    this.defaultEnableStableRowIds = defaultEnableStableRowIds();
    if (this.defaultEnableStableRowIds && !configuredStableRowIds.isPresent()) {
      LOG.warn(
          "System property {} is enabled; newly created tables default to"
              + " enable_stable_row_ids=true unless explicitly overridden.",
          TEST_DEFAULT_STABLE_ROW_IDS_PROPERTY);
    }
  }

  /** Creates a new builder for LanceSparkCatalogConfig. */
  public static Builder builder() {
    return new Builder();
  }

  /**
   * Creates a config from a map of catalog options.
   *
   * <p>Keys prefixed with {@code storage.} are stripped and placed in {@code storageOptions}. Known
   * table-level keys are placed in {@code tableOptions}.
   *
   * @param catalogOptions the options map
   * @return a new LanceSparkCatalogConfig
   */
  public static LanceSparkCatalogConfig from(Map<String, String> catalogOptions) {
    Map<String, String> nativeOptions = new HashMap<>();
    Map<String, String> tableOpts = new HashMap<>();

    for (Map.Entry<String, String> entry : catalogOptions.entrySet()) {
      String fullKey = entry.getKey();
      String value = entry.getValue();
      if (fullKey == null || value == null) {
        continue;
      }
      if (fullKey.startsWith(STORAGE_PREFIX)) {
        String nativeKey = fullKey.substring(STORAGE_PREFIX.length());
        nativeOptions.put(nativeKey, value);
      } else if (!isConnectorOption(fullKey)) {
        // Keep table options out of storageOptions, as writes merge those in.
        nativeOptions.put(fullKey, value);
      }
    }

    // Extract known table options
    String stableRowIds = catalogOptions.get(TABLE_OPT_ENABLE_STABLE_ROW_IDS);
    if (stableRowIds != null) {
      tableOpts.put(TABLE_OPT_ENABLE_STABLE_ROW_IDS, stableRowIds);
    }
    String fileFormatVersion = catalogOptions.get(TABLE_OPT_FILE_FORMAT_VERSION);
    if (fileFormatVersion != null) {
      tableOpts.put(TABLE_OPT_FILE_FORMAT_VERSION, fileFormatVersion);
    }
    String clusteringScheme = catalogOptions.get(TABLE_OPT_CLUSTERING_SCHEME);
    if (clusteringScheme != null) {
      tableOpts.put(TABLE_OPT_CLUSTERING_SCHEME, clusteringScheme);
    }

    return builder()
        .storageOptions(nativeOptions)
        .tableOptions(tableOpts)
        .indexCacheBackend(catalogOptions.get(CACHE_OPT_INDEX_BACKEND))
        .metadataCacheBackend(catalogOptions.get(CACHE_OPT_METADATA_BACKEND))
        .build();
  }

  private static boolean isConnectorOption(String key) {
    return TABLE_OPT_ENABLE_STABLE_ROW_IDS.equals(key)
        || TABLE_OPT_FILE_FORMAT_VERSION.equals(key)
        || TABLE_OPT_CLUSTERING_SCHEME.equals(key)
        || CACHE_OPT_INDEX_BACKEND.equals(key)
        || CACHE_OPT_METADATA_BACKEND.equals(key);
  }

  /**
   * Returns the storage options for cloud storage access.
   *
   * @return unmodifiable map of storage options
   */
  public Map<String, String> getStorageOptions() {
    return storageOptions;
  }

  /**
   * Returns the table options that apply to new table creation.
   *
   * @return unmodifiable map of table options
   */
  public Map<String, String> getTableOptions() {
    return tableOptions;
  }

  /** Returns the registered index cache backend URI, or null if not configured. */
  public String getIndexCacheBackend() {
    return indexCacheBackend;
  }

  /** Returns the registered metadata cache backend URI, or null if not configured. */
  public String getMetadataCacheBackend() {
    return metadataCacheBackend;
  }

  /**
   * Returns the default value for {@code enable_stable_row_ids} when not explicitly configured.
   * Always {@code false} unless {@link #TEST_DEFAULT_STABLE_ROW_IDS_PROPERTY} is set to {@code
   * true}. Package-private to keep this test hook out of the public API.
   */
  static boolean defaultEnableStableRowIds() {
    return Boolean.getBoolean(TEST_DEFAULT_STABLE_ROW_IDS_PROPERTY);
  }

  /**
   * Parses a boolean property value strictly, accepting only {@code "true"} or {@code "false"}
   * (case-insensitively, ignoring surrounding whitespace).
   *
   * @param property property name for error reporting
   * @param value raw property value
   * @return the parsed boolean value
   * @throws IllegalArgumentException if {@code value} is null or not {@code "true"}/{@code "false"}
   */
  public static boolean parseStrictBoolean(String property, String value) {
    if (value != null) {
      String trimmed = value.trim();
      if ("true".equalsIgnoreCase(trimmed)) {
        return true;
      }
      if ("false".equalsIgnoreCase(trimmed)) {
        return false;
      }
    }
    throw new IllegalArgumentException(
        "Invalid value for " + property + ": '" + value + "'. Expected 'true' or 'false'.");
  }

  /**
   * Extracts an explicit {@code enable_stable_row_ids} value from a property or option map,
   * matching the key case-insensitively and validating the trimmed value strictly as {@code "true"}
   * or {@code "false"}.
   *
   * @param properties property or option map
   * @return the parsed boolean value, or empty if the property is absent or null
   * @throws IllegalArgumentException if the property is present with a value other than {@code
   *     "true"} or {@code "false"}
   */
  public static Optional<Boolean> requestedStableRowIds(Map<String, String> properties) {
    if (properties == null || properties.isEmpty()) {
      return Optional.empty();
    }
    String value = properties.get(TABLE_OPT_ENABLE_STABLE_ROW_IDS);
    if (value == null) {
      for (Map.Entry<String, String> entry : properties.entrySet()) {
        if (TABLE_OPT_ENABLE_STABLE_ROW_IDS.equalsIgnoreCase(entry.getKey())
            && entry.getValue() != null) {
          value = entry.getValue();
          break;
        }
      }
    }
    if (value == null) {
      return Optional.empty();
    }
    return Optional.of(parseStrictBoolean(TABLE_OPT_ENABLE_STABLE_ROW_IDS, value));
  }

  /**
   * Validates that an explicitly requested {@code enable_stable_row_ids} setting matches an
   * existing table's manifest state.
   *
   * @param existing the existing table's manifest {@code hasStableRowIds} value
   * @param requested the explicitly requested value
   * @param operation short description of the operation (e.g. {@code "when replacing an existing
   *     table"})
   * @param guidance actionable fix hint appended to the error message
   * @throws UnsupportedOperationException if {@code existing != requested}
   */
  public static void validateStableRowIdsMatch(
      boolean existing, boolean requested, String operation, String guidance) {
    if (existing != requested) {
      throw new UnsupportedOperationException(
          "Cannot change "
              + TABLE_OPT_ENABLE_STABLE_ROW_IDS
              + " from "
              + existing
              + " to "
              + requested
              + " "
              + operation
              + ". "
              + guidance);
    }
  }

  /**
   * Returns whether stable row IDs should be enabled, based on catalog-level table options.
   *
   * @return true if stable row IDs are enabled by default
   */
  public boolean isEnableStableRowIds() {
    return requestedStableRowIds(tableOptions).orElse(defaultEnableStableRowIds);
  }

  /**
   * Returns whether stable row IDs should be enabled, allowing per-table TBLPROPERTIES to override
   * the catalog-level default.
   *
   * @param tableProperties the TBLPROPERTIES from CREATE TABLE
   * @return true if stable row IDs are enabled
   */
  public boolean isEnableStableRowIds(Map<String, String> tableProperties) {
    return requestedStableRowIds(tableProperties).orElseGet(this::isEnableStableRowIds);
  }

  /**
   * Returns the file format version from catalog-level table options.
   *
   * @return the file format version string, or null if not specified
   */
  public String getFileFormatVersion() {
    return tableOptions.get(TABLE_OPT_FILE_FORMAT_VERSION);
  }

  /** Returns the provider name from catalog-level table options, or null if not specified. */
  public String getClusteringScheme() {
    return tableOptions.get(TABLE_OPT_CLUSTERING_SCHEME);
  }

  @Override
  public boolean equals(Object o) {
    if (o == null || getClass() != o.getClass()) return false;
    LanceSparkCatalogConfig that = (LanceSparkCatalogConfig) o;
    return defaultEnableStableRowIds == that.defaultEnableStableRowIds
        && Objects.equals(storageOptions, that.storageOptions)
        && Objects.equals(tableOptions, that.tableOptions)
        && Objects.equals(indexCacheBackend, that.indexCacheBackend)
        && Objects.equals(metadataCacheBackend, that.metadataCacheBackend);
  }

  @Override
  public int hashCode() {
    return Objects.hash(
        storageOptions,
        tableOptions,
        indexCacheBackend,
        metadataCacheBackend,
        defaultEnableStableRowIds);
  }

  /** Builder for creating LanceSparkCatalogConfig instances. */
  public static class Builder {
    private Map<String, String> storageOptions = new HashMap<>();
    private Map<String, String> tableOptions = new HashMap<>();
    private String indexCacheBackend;
    private String metadataCacheBackend;

    private Builder() {}

    /**
     * Sets the storage options for cloud storage access.
     *
     * @param storageOptions the storage options map
     * @return this builder
     */
    public Builder storageOptions(Map<String, String> storageOptions) {
      this.storageOptions = new HashMap<>(storageOptions);
      return this;
    }

    /**
     * Sets the table options for new table creation.
     *
     * @param tableOptions the table options map
     * @return this builder
     */
    public Builder tableOptions(Map<String, String> tableOptions) {
      this.tableOptions = new HashMap<>(tableOptions);
      return this;
    }

    /** Sets the registered index cache backend URI. */
    public Builder indexCacheBackend(String indexCacheBackend) {
      this.indexCacheBackend = indexCacheBackend;
      return this;
    }

    /** Sets the registered metadata cache backend URI. */
    public Builder metadataCacheBackend(String metadataCacheBackend) {
      this.metadataCacheBackend = metadataCacheBackend;
      return this;
    }

    /**
     * Builds the LanceSparkCatalogConfig.
     *
     * @return the built LanceSparkCatalogConfig
     */
    public LanceSparkCatalogConfig build() {
      return new LanceSparkCatalogConfig(this);
    }
  }
}
