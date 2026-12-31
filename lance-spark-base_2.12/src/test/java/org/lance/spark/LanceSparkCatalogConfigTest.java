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

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.Resources;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Tests for {@link LanceSparkCatalogConfig}. */
@ResourceLock(Resources.SYSTEM_PROPERTIES)
public class LanceSparkCatalogConfigTest {

  @Test
  public void testFromStripsStoragePrefixAndKeepsOthers() {
    Map<String, String> catalogOptions = new HashMap<>();
    catalogOptions.put("storage.region", "us-west-2");
    catalogOptions.put("storage.endpoint", "http://localhost:9000");
    catalogOptions.put("foo", "bar"); // non storage.* should be kept as-is

    LanceSparkCatalogConfig config = LanceSparkCatalogConfig.from(catalogOptions);

    Map<String, String> expected = new HashMap<>();
    expected.put("region", "us-west-2");
    expected.put("endpoint", "http://localhost:9000");
    expected.put("foo", "bar");

    assertEquals(expected, config.getStorageOptions());
  }

  @Test
  public void testFromKeepsTableOptionsOutOfStorageOptions() {
    Map<String, String> catalogOptions = new HashMap<>();
    catalogOptions.put("file_format_version", "2.0");
    catalogOptions.put("enable_stable_row_ids", "true");
    catalogOptions.put("clustering_scheme", "catalog.scheme");
    catalogOptions.put("storage.region", "us-west-2");

    LanceSparkCatalogConfig config = LanceSparkCatalogConfig.from(catalogOptions);

    assertFalse(config.getStorageOptions().containsKey("file_format_version"));
    assertFalse(config.getStorageOptions().containsKey("enable_stable_row_ids"));
    assertFalse(config.getStorageOptions().containsKey("clustering_scheme"));
    assertEquals("catalog.scheme", config.getClusteringScheme());
    assertEquals("2.0", config.getFileFormatVersion());
    assertTrue(config.isEnableStableRowIds());
  }

  @Test
  public void testFromExtractsCacheBackendOptions() {
    Map<String, String> catalogOptions = new HashMap<>();
    catalogOptions.put("index_cache_backend", "moka://?capacity=1048576");
    catalogOptions.put("metadata_cache_backend", "moka://?capacity=524288");
    catalogOptions.put("storage.region", "us-west-2");

    LanceSparkCatalogConfig config = LanceSparkCatalogConfig.from(catalogOptions);

    assertEquals("moka://?capacity=1048576", config.getIndexCacheBackend());
    assertEquals("moka://?capacity=524288", config.getMetadataCacheBackend());
    assertFalse(config.getStorageOptions().containsKey("index_cache_backend"));
    assertFalse(config.getStorageOptions().containsKey("metadata_cache_backend"));
    assertEquals("us-west-2", config.getStorageOptions().get("region"));
  }

  @Test
  public void testFromIgnoresNullKeysOrValues() {
    Map<String, String> catalogOptions = new HashMap<>();
    catalogOptions.put("storage.region", "us-west-2");
    catalogOptions.put("a", null); // should be ignored
    catalogOptions.put(null, "v"); // should be ignored

    LanceSparkCatalogConfig config = LanceSparkCatalogConfig.from(catalogOptions);

    Map<String, String> expected = new HashMap<>();
    expected.put("region", "us-west-2");

    assertEquals(expected, config.getStorageOptions());
  }

  @Test
  public void testFromStorageKeyBecomesEmptyStringWhenOnlyPrefixProvided() {
    Map<String, String> catalogOptions = new HashMap<>();
    catalogOptions.put("storage.", "v");

    LanceSparkCatalogConfig config = LanceSparkCatalogConfig.from(catalogOptions);

    Map<String, String> expected = new HashMap<>();
    expected.put("", "v"); // substring after "storage." is empty

    assertEquals(expected, config.getStorageOptions());
  }

  @Test
  public void testEnableStableRowIdsDefaultsToFalse() {
    TestUtils.withDefaultStableRowIdsProperty(
        null,
        () -> {
          Map<String, String> catalogOptions = new HashMap<>();
          catalogOptions.put("storage.region", "us-west-2");

          LanceSparkCatalogConfig config = LanceSparkCatalogConfig.from(catalogOptions);

          assertFalse(config.isEnableStableRowIds());
        });
  }

  @Test
  public void testEnableStableRowIdsWhenSetToTrue() {
    Map<String, String> catalogOptions = new HashMap<>();
    catalogOptions.put("enable_stable_row_ids", "true");

    LanceSparkCatalogConfig config = LanceSparkCatalogConfig.from(catalogOptions);

    assertTrue(config.isEnableStableRowIds());
  }

  @Test
  public void testEnableStableRowIdsCaseInsensitive() {
    Map<String, String> catalogOptions = new HashMap<>();
    catalogOptions.put("enable_stable_row_ids", "True");

    LanceSparkCatalogConfig config = LanceSparkCatalogConfig.from(catalogOptions);

    assertTrue(config.isEnableStableRowIds());
  }

  @Test
  public void testTablePropertiesOverrideCatalogDefault() {
    TestUtils.withDefaultStableRowIdsProperty(
        null,
        () -> {
          // Catalog default is false
          Map<String, String> catalogOptions = new HashMap<>();
          LanceSparkCatalogConfig config = LanceSparkCatalogConfig.from(catalogOptions);

          // TBLPROPERTIES overrides to true
          Map<String, String> tableProperties = new HashMap<>();
          tableProperties.put("enable_stable_row_ids", "true");

          assertFalse(config.isEnableStableRowIds());
          assertTrue(config.isEnableStableRowIds(tableProperties));
        });
  }

  @Test
  public void testTablePropertiesCanDisableCatalogDefault() {
    // Catalog default is true
    Map<String, String> catalogOptions = new HashMap<>();
    catalogOptions.put("enable_stable_row_ids", "true");
    LanceSparkCatalogConfig config = LanceSparkCatalogConfig.from(catalogOptions);

    // TBLPROPERTIES overrides to false
    Map<String, String> tableProperties = new HashMap<>();
    tableProperties.put("enable_stable_row_ids", "false");

    assertTrue(config.isEnableStableRowIds());
    assertFalse(config.isEnableStableRowIds(tableProperties));
  }

  @Test
  public void testTablePropertiesFallsThroughToCatalogDefault() {
    // Catalog default is true
    Map<String, String> catalogOptions = new HashMap<>();
    catalogOptions.put("enable_stable_row_ids", "true");
    LanceSparkCatalogConfig config = LanceSparkCatalogConfig.from(catalogOptions);

    // No override in TBLPROPERTIES - falls through to catalog default
    Map<String, String> tableProperties = new HashMap<>();

    assertTrue(config.isEnableStableRowIds(tableProperties));
  }

  @Test
  public void testFileFormatVersionDefaultsToNull() {
    Map<String, String> catalogOptions = new HashMap<>();
    LanceSparkCatalogConfig config = LanceSparkCatalogConfig.from(catalogOptions);

    assertNull(config.getFileFormatVersion());
  }

  @Test
  public void testFileFormatVersionFromCatalogOptions() {
    Map<String, String> catalogOptions = new HashMap<>();
    catalogOptions.put("file_format_version", "LEGACY");
    LanceSparkCatalogConfig config = LanceSparkCatalogConfig.from(catalogOptions);

    assertEquals("LEGACY", config.getFileFormatVersion());
  }

  @Test
  public void testDefaultStableRowIdsTestPropertyEnablesDefault() {
    LanceSparkCatalogConfig[] captured = new LanceSparkCatalogConfig[1];
    TestUtils.withDefaultStableRowIdsProperty(
        "true",
        () -> {
          LanceSparkCatalogConfig config = LanceSparkCatalogConfig.from(Collections.emptyMap());
          captured[0] = config;

          assertTrue(config.isEnableStableRowIds());
          assertTrue(config.isEnableStableRowIds(Collections.emptyMap()));
        });

    // Captured at construction time so mutating the system property later does not flip an
    // existing catalog config instance.
    TestUtils.withDefaultStableRowIdsProperty(
        null,
        () -> {
          assertTrue(captured[0].isEnableStableRowIds());
          assertTrue(captured[0].isEnableStableRowIds(Collections.emptyMap()));
        });
  }

  @Test
  public void testExplicitCatalogAndTableOptionsOverrideTestDefaultStableRowIds() {
    TestUtils.withDefaultStableRowIdsProperty(
        "true",
        () -> {
          Map<String, String> disabledCatalog =
              Collections.singletonMap("enable_stable_row_ids", "false");
          LanceSparkCatalogConfig disabledConfig = LanceSparkCatalogConfig.from(disabledCatalog);
          assertFalse(disabledConfig.isEnableStableRowIds());
          assertFalse(disabledConfig.isEnableStableRowIds(Collections.emptyMap()));

          // Explicit table property overrides explicit catalog false
          Map<String, String> enabledTable =
              Collections.singletonMap("enable_stable_row_ids", "true");
          assertTrue(disabledConfig.isEnableStableRowIds(enabledTable));

          // Explicit table property false overrides test default true
          LanceSparkCatalogConfig defaultConfig =
              LanceSparkCatalogConfig.from(Collections.emptyMap());
          Map<String, String> disabledTable =
              Collections.singletonMap("enable_stable_row_ids", "false");
          assertFalse(defaultConfig.isEnableStableRowIds(disabledTable));
        });
  }

  @Test
  public void testRequestedStableRowIdsParsing() {
    assertEquals(Optional.empty(), LanceSparkCatalogConfig.requestedStableRowIds(null));
    assertEquals(
        Optional.empty(), LanceSparkCatalogConfig.requestedStableRowIds(Collections.emptyMap()));
    assertEquals(
        Optional.empty(),
        LanceSparkCatalogConfig.requestedStableRowIds(Collections.singletonMap("other", "true")));
    assertEquals(
        Optional.empty(),
        LanceSparkCatalogConfig.requestedStableRowIds(
            Collections.singletonMap("enable_stable_row_ids", null)));

    assertEquals(
        Optional.of(true),
        LanceSparkCatalogConfig.requestedStableRowIds(
            Collections.singletonMap("enable_stable_row_ids", " true ")));
    assertEquals(
        Optional.of(false),
        LanceSparkCatalogConfig.requestedStableRowIds(
            Collections.singletonMap("ENABLE_STABLE_ROW_IDS", " FALSE ")));
    assertEquals(
        Optional.of(true),
        LanceSparkCatalogConfig.requestedStableRowIds(
            Collections.singletonMap("Enable_Stable_Row_Ids", "TRUE")));

    for (String invalid : new String[] {"yes", "1", "0", "ture", "", "   "}) {
      IllegalArgumentException ex =
          assertThrows(
              IllegalArgumentException.class,
              () ->
                  LanceSparkCatalogConfig.requestedStableRowIds(
                      Collections.singletonMap("enable_stable_row_ids", invalid)));
      assertTrue(ex.getMessage().contains("enable_stable_row_ids"));
      assertTrue(ex.getMessage().contains("Expected 'true' or 'false'"));

      IllegalArgumentException catalogEx =
          assertThrows(
              IllegalArgumentException.class,
              () ->
                  LanceSparkCatalogConfig.from(
                      Collections.singletonMap("enable_stable_row_ids", invalid)));
      assertTrue(catalogEx.getMessage().contains("enable_stable_row_ids"));
    }
  }

  @Test
  public void testValidateStableRowIdsMatch() {
    assertDoesNotThrow(
        () ->
            LanceSparkCatalogConfig.validateStableRowIdsMatch(
                true, true, "on an existing table", "Remove the option."));
    assertDoesNotThrow(
        () ->
            LanceSparkCatalogConfig.validateStableRowIdsMatch(
                false, false, "on an existing table", "Remove the option."));

    UnsupportedOperationException ex =
        assertThrows(
            UnsupportedOperationException.class,
            () ->
                LanceSparkCatalogConfig.validateStableRowIdsMatch(
                    false,
                    true,
                    "on an existing table",
                    "Remove the enable_stable_row_ids write option."));
    assertTrue(ex.getMessage().contains("from false to true on an existing table"));
    assertTrue(ex.getMessage().contains("Remove the enable_stable_row_ids write option."));
  }
}
