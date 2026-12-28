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
package org.lance.spark.clustering;

import org.lance.Dataset;
import org.lance.operation.UpdateConfig;
import org.lance.operation.UpdateMap;
import org.lance.spark.LanceSparkWriteOptions;

import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.connector.expressions.Expression;
import org.apache.spark.sql.connector.expressions.Expressions;
import org.apache.spark.sql.connector.expressions.NamedReference;
import org.apache.spark.sql.connector.expressions.SortDirection;
import org.apache.spark.sql.connector.expressions.SortOrder;
import org.apache.spark.sql.connector.expressions.Transform;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class ClusteringSchemesTest {

  @Test
  public void testFindsProvidersByName(@TempDir Path jar) throws Exception {
    assertSame(
        ClusteringSchemes.defaultProvider(),
        ClusteringSchemes.byName(ClusteringSchemes.defaultProvider().name()));
    assertTrue(ClusteringSchemes.byName(TestProvider.NAME) instanceof TestProvider);
    IllegalArgumentException missing =
        assertThrows(
            IllegalArgumentException.class, () -> ClusteringSchemes.byName(AddedProvider.NAME));
    assertTrue(missing.getMessage().contains(TestProvider.NAME), missing.getMessage());

    // Spark puts the jars of --jars and ADD JAR in the context class loader of its threads.
    Path services = Files.createDirectories(jar.resolve("META-INF/services"));
    Files.write(
        services.resolve(ClusteringSchemeProvider.class.getName()),
        AddedProvider.class.getName().getBytes(StandardCharsets.UTF_8));
    Thread thread = Thread.currentThread();
    ClassLoader original = thread.getContextClassLoader();
    try (URLClassLoader added = new URLClassLoader(new URL[] {jar.toUri().toURL()}, original)) {
      thread.setContextClassLoader(added);
      assertTrue(ClusteringSchemes.byName(AddedProvider.NAME) instanceof AddedProvider);
    } finally {
      thread.setContextClassLoader(original);
    }
  }

  @Test
  public void testFragmentValuesTakeTheFormOfZonemapBounds() {
    FragmentPartitions.Field field =
        new FragmentPartitions.Field(
            "k", Expressions.column("k"), Collections.singletonMap(0, (Object) 7));
    assertEquals(7L, field.value(0).get());
  }

  /**
   * Registered in the test {@code META-INF/services}. It lays out writes by its first key, and
   * registers a clustering definition on the tables it creates, with that key's column in their
   * table metadata.
   */
  public static class TestProvider implements ClusteringSchemeProvider {
    public static final String NAME = "org.lance.spark.clustering.test";

    /** The keys of the last definition {@link #define} returned. */
    public static volatile Transform[] lastKeys;

    /** Whether a definition of this provider has been registered on a table. */
    public static volatile boolean registered;

    /** The table metadata entry of its tables that holds the key column. */
    public static final String KEY_COLUMN = NAME + ".key_column";

    /** How many times {@link #load} has been asked about a table. */
    public static final AtomicInteger LOAD_CALLS = new AtomicInteger();

    @Override
    public String name() {
      return NAME;
    }

    @Override
    public ClusteringDefinition define(
        StructType schema, Transform[] partitioning, Map<String, String> properties) {
      lastKeys = partitioning;
      return new Definition(partitioning);
    }

    @Override
    public Optional<ClusteringScheme> load(TableContext table, Dataset snapshot) {
      LOAD_CALLS.incrementAndGet();
      String column = snapshot.getTableMetadata().get(KEY_COLUMN);
      return column == null ? Optional.empty() : Optional.of(new Scheme(column));
    }
  }

  /** Listed only in the {@code META-INF/services} of a class loader that a test creates. */
  public static final class AddedProvider extends TestProvider {
    public static final String NAME = "org.lance.spark.clustering.added";

    @Override
    public String name() {
      return NAME;
    }
  }

  private static final class Definition implements ClusteringDefinition {
    private final Transform[] keys;

    Definition(Transform[] keys) {
      this.keys = keys;
    }

    @Override
    public WriteLayout layoutForWrite(StructType writeSchema, Map<String, String> writeOptions) {
      return layoutBy(keys[0].references()[0]);
    }

    @Override
    public Dataset register(TableContext table, Dataset current) {
      TestProvider.registered = true;
      String column = keys[0].references()[0].fieldNames()[0];
      return table.commit(
          current,
          UpdateConfig.builder()
              .tableMetadataUpdates(
                  UpdateMap.builder()
                      .updates(Collections.singletonMap(TestProvider.KEY_COLUMN, column))
                      .build())
              .build(),
          Collections.singletonList(
              new org.lance.ClusteringDefinition(
                  current.getMaxClusteringId() + 1,
                  Collections.singletonList(fieldId(current, column)),
                  TestProvider.NAME,
                  1L)));
    }
  }

  private static int fieldId(Dataset table, String column) {
    return table.getLanceSchema().fields().stream()
        .filter(field -> field.getName().equals(column))
        .findFirst()
        .get()
        .getId();
  }

  private static final class Scheme implements ClusteringScheme {
    private final String column;

    Scheme(String column) {
      this.column = column;
    }

    @Override
    public Transform[] partitionKeys() {
      return new Transform[] {Expressions.identity(column)};
    }

    @Override
    public WriteLayout layoutForWrite(
        StructType writeSchema, WriteKind kind, Map<String, String> writeOptions) {
      return layoutBy(Expressions.column(column));
    }

    @Override
    public FragmentPartitions fragmentPartitions(Dataset snapshot) {
      return new FragmentPartitions(Collections.emptyList());
    }
  }

  /** Sorted by {@code column}, with a new fragment for each of its values. */
  private static WriteLayout layoutBy(NamedReference column) {
    return new WriteLayout(
        new Expression[] {column},
        new SortOrder[] {Expressions.sort(column, SortDirection.ASCENDING)},
        true,
        0L,
        new ColumnKey(column.fieldNames()[0]));
  }

  private static final class ColumnKey implements FragmentKeyFunction {
    private final String column;

    ColumnKey(String column) {
      this.column = column;
    }

    @Override
    public Evaluator open(
        StructType writeSchema,
        LanceSparkWriteOptions writeOptions,
        Map<String, String> initialStorageOptions) {
      int index = writeSchema.fieldIndex(column);
      DataType type = writeSchema.fields()[index].dataType();
      return new Evaluator() {
        @Override
        public void write(InternalRow row, RowConsumer consumer) throws IOException {
          consumer.accept(row, String.valueOf(row.get(index, type)));
        }

        @Override
        public void flush(RowConsumer consumer) {}

        @Override
        public void close() {}
      };
    }
  }
}
