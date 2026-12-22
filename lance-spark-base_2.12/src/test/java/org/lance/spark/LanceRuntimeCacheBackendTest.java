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

import org.lance.CacheBackendConfig;
import org.lance.Dataset;
import org.lance.Session;
import org.lance.namespace.LanceNamespace;
import org.lance.namespace.model.DescribeTableRequest;
import org.lance.namespace.model.DescribeTableResponse;
import org.lance.spark.internal.ExecutorNamespace;
import org.lance.spark.utils.Utils;

import org.apache.arrow.memory.BufferAllocator;
import org.apache.spark.sql.util.LanceSerializeUtil;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.ref.WeakReference;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class LanceRuntimeCacheBackendTest {

  @AfterEach
  void clearSessions() {
    LanceRuntime.clearGlobalSession();
  }

  @Test
  void createsAndReusesSessionFromBackendUris() {
    Session session =
        LanceRuntime.session("cache-uri", "moka://?capacity=1048576", "moka://?capacity=524288");

    assertSame(
        session,
        LanceRuntime.session("cache-uri", "moka://?capacity=1048576", "moka://?capacity=524288"));
  }

  @Test
  void rejectsChangingBackendAfterCatalogSessionIsCreated() {
    LanceRuntime.session("cache-switch", "moka://?capacity=1048576", "moka://?capacity=524288");

    IllegalStateException error =
        assertThrows(
            IllegalStateException.class,
            () ->
                LanceRuntime.session(
                    "cache-switch", "moka://?capacity=2097152", "moka://?capacity=524288"));

    assertTrue(error.getMessage().contains("already initialized"));
  }

  @Test
  void switchesBackendConfigurationByCatalog() {
    Session smallCache =
        LanceRuntime.session("small-cache", "moka://?capacity=1048576", "moka://?capacity=524288");
    Session largeCache =
        LanceRuntime.session("large-cache", "moka://?capacity=2097152", "moka://?capacity=1048576");

    assertFalse(smallCache.isSameAs(largeCache));
  }

  @Test
  void configuredSessionIsUsedToOpenRealDataset() {
    String indexBackend = "moka://?capacity=1048576";
    String metadataBackend = "moka://?capacity=524288";
    LanceSparkReadOptions readOptions =
        LanceSparkReadOptions.builder()
            .datasetUri(TestUtils.TestTable1Config.datasetUri)
            .catalogName("dataset-cache")
            .indexCacheBackend(indexBackend)
            .metadataCacheBackend(metadataBackend)
            .build();

    try (Dataset dataset = Utils.openDatasetBuilder(readOptions).build()) {
      assertEquals(TestUtils.TestTable1Config.expectedValues.size(), dataset.countRows());
      assertTrue(
          dataset
              .session()
              .isSameAs(LanceRuntime.session("dataset-cache", indexBackend, metadataBackend)));
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void configuredSessionIsUsedToOpenNamespaceDataset(boolean reconstructNamespace) {
    String indexBackend = "moka://?capacity=1048576";
    String metadataBackend = "moka://?capacity=524288";
    LanceSparkReadOptions readOptions =
        LanceSparkReadOptions.builder()
            .datasetUri(TestUtils.TestTable1Config.datasetUri)
            .catalogName("namespace-cache")
            .indexCacheBackend(indexBackend)
            .metadataCacheBackend(metadataBackend)
            .namespace(reconstructNamespace ? null : new DatasetNamespace())
            .tableId(Collections.singletonList("dataset"))
            .build();
    Utils.OpenDatasetBuilder builder = Utils.openDatasetBuilder(readOptions);
    if (reconstructNamespace) {
      builder.runtimeNamespace(
          DatasetNamespace.class.getName(), Collections.emptyMap(), readOptions.getTableId());
    }

    try (Dataset dataset = builder.build()) {
      assertEquals(TestUtils.TestTable1Config.expectedValues.size(), dataset.countRows());
      assertTrue(
          dataset
              .session()
              .isSameAs(LanceRuntime.session("namespace-cache", indexBackend, metadataBackend)));
    }
  }

  @Test
  void closedExecutorNamespacesAreReclaimedWhileSessionRemainsOpen() throws Exception {
    TrackedNamespace.CLIENT_REFERENCES.clear();
    TrackedNamespace.CLOSE_CALLS.set(0);
    String catalogName = "namespace-reclamation";
    Session session = Session.builder().indexCacheSizeBytes(0).metadataCacheSizeBytes(0).build();
    LanceRuntime.registerSession(catalogName, session);

    for (int index = 0; index < 100; index++) {
      openSerializedExecutorDataset(catalogName, session);
    }

    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    while (reachableNamespaceClientCount() != 0 && System.nanoTime() < deadline) {
      System.gc();
      Thread.sleep(25);
    }

    assertEquals(100, TrackedNamespace.CLIENT_REFERENCES.size());
    assertEquals(100, TrackedNamespace.CLOSE_CALLS.get());
    assertFalse(session.isClosed());
    assertSame(session, LanceRuntime.session(catalogName));
    assertEquals(
        0,
        reachableNamespaceClientCount(),
        "The open catalog session must not retain closed executor namespace clients");
  }

  // Keep task-local references out of the frame that checks garbage collection.
  private static void openSerializedExecutorDataset(String catalogName, Session session) {
    LanceSparkReadOptions readOptions =
        LanceSerializeUtil.decode(
            LanceSerializeUtil.encode(
                LanceSparkReadOptions.builder()
                    .datasetUri(TestUtils.TestTable1Config.datasetUri)
                    .catalogName(catalogName)
                    .tableId(Collections.singletonList("dataset"))
                    .build()));
    try (ExecutorNamespace owner =
            ExecutorNamespace.acquire(
                readOptions, TrackedNamespace.class.getName(), Collections.emptyMap());
        Dataset dataset = Utils.openDatasetBuilder(readOptions).build()) {
      assertEquals(TestUtils.TestTable1Config.expectedValues.size(), dataset.countRows());
      assertTrue(dataset.session().isSameAs(session));
    }
  }

  private static long reachableNamespaceClientCount() {
    return TrackedNamespace.CLIENT_REFERENCES.stream()
        .filter(reference -> reference.get() != null)
        .count();
  }

  @Test
  void registersStructuredJavaSdkSession() {
    Session registered =
        Session.builder()
            .indexCacheBackend(
                CacheBackendConfig.builder("moka").option("capacity", "1048576").build())
            .metadataCacheBackend(
                CacheBackendConfig.builder("moka").option("capacity", "524288").build())
            .build();

    LanceRuntime.registerSession("structured-cache", registered);

    assertSame(registered, LanceRuntime.session("structured-cache"));
  }

  @Test
  void rejectsReplacingRegisteredSession() {
    Session first = Session.builder().build();
    Session second = Session.builder().build();
    try {
      LanceRuntime.registerSession("registered-cache", first);
      IllegalStateException error =
          assertThrows(
              IllegalStateException.class,
              () -> LanceRuntime.registerSession("registered-cache", second));
      assertTrue(error.getMessage().contains("already initialized"));
    } finally {
      second.close();
    }
  }

  public static class DatasetNamespace implements LanceNamespace {
    @Override
    public void initialize(Map<String, String> properties, BufferAllocator allocator) {}

    @Override
    public String namespaceId() {
      return "namespace-cache";
    }

    @Override
    public DescribeTableResponse describeTable(DescribeTableRequest request) {
      return new DescribeTableResponse().location(TestUtils.TestTable1Config.datasetUri);
    }
  }

  public static class TrackedNamespace extends DatasetNamespace implements AutoCloseable {
    static final List<WeakReference<TrackedNamespace>> CLIENT_REFERENCES = new ArrayList<>();
    static final AtomicInteger CLOSE_CALLS = new AtomicInteger();
    private boolean closed;

    @Override
    public void initialize(Map<String, String> properties, BufferAllocator allocator) {
      CLIENT_REFERENCES.add(new WeakReference<>(this));
    }

    @Override
    public DescribeTableResponse describeTable(DescribeTableRequest request) {
      if (closed) {
        throw new IllegalStateException("Closed executor namespace client was reused");
      }
      return super.describeTable(request);
    }

    @Override
    public void close() {
      closed = true;
      CLOSE_CALLS.incrementAndGet();
    }
  }
}
