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
package org.lance.spark.update;

import org.lance.Dataset;
import org.lance.index.DistanceType;
import org.lance.index.Index;
import org.lance.index.IndexOptions;
import org.lance.index.IndexParams;
import org.lance.index.IndexType;
import org.lance.index.OptimizeOptions;
import org.lance.index.optimize.IndexSegmentResult;
import org.lance.index.optimize.OptimizeIndices;
import org.lance.index.optimize.OptimizeIndicesPlan;
import org.lance.index.scalar.ScalarIndexParams;
import org.lance.index.vector.HnswBuildParams;
import org.lance.index.vector.IvfBuildParams;
import org.lance.index.vector.PQBuildParams;
import org.lance.index.vector.RQBuildParams;
import org.lance.index.vector.SQBuildParams;
import org.lance.index.vector.VectorIndexParams;
import org.lance.ipc.Query;
import org.lance.ipc.ScanOptions;
import org.lance.operation.CreateIndex;
import org.lance.spark.LanceSparkReadOptions;
import org.lance.spark.utils.Utils;

import org.apache.arrow.dataset.scanner.Scanner;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.ipc.ArrowReader;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.catalyst.analysis.NoSuchTableException;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

/** Base test for distributed REFRESH INDEX. */
public abstract class BaseRefreshIndexTest {

  private static final StructType SCHEMA =
      new StructType(
          new StructField[] {
            DataTypes.createStructField("id", DataTypes.IntegerType, false),
            DataTypes.createStructField("text", DataTypes.StringType, false)
          });

  protected String catalogName = "lance_test";
  protected String tableName;
  protected String fullTable;

  protected SparkSession spark;

  @TempDir Path tempDir;
  protected String tableDir;

  @BeforeEach
  public void setup() throws IOException {
    Path rootPath = tempDir.resolve(UUID.randomUUID().toString());
    Files.createDirectories(rootPath);
    String testRoot = rootPath.toString();
    spark =
        SparkSession.builder()
            .appName("lance-refresh-index-test")
            .master("local[3]")
            .config("spark.default.parallelism", "10")
            .config(
                "spark.sql.catalog." + catalogName, "org.lance.spark.LanceNamespaceSparkCatalog")
            .config(
                "spark.sql.extensions", "org.lance.spark.extensions.LanceSparkSessionExtensions")
            .config("spark.sql.catalog." + catalogName + ".impl", "dir")
            .config("spark.sql.catalog." + catalogName + ".root", testRoot)
            .config("spark.sql.catalog." + catalogName + ".single_level_ns", "true")
            // FTS predicates resolve through the default catalog.
            .config("spark.sql.defaultCatalog", catalogName)
            .getOrCreate();
    this.tableName = "refresh_index_test_" + UUID.randomUUID().toString().replace("-", "");
    this.fullTable = this.catalogName + ".default." + this.tableName;
    this.tableDir =
        FileSystems.getDefault().getPath(testRoot, this.tableName + ".lance").toString();
  }

  @AfterEach
  public void tearDown() throws IOException {
    if (spark != null) {
      // Spark 4 declares SparkSession.close() as throwing IOException; Spark 3 does not.
      spark.close();
    }
  }

  /** Refresh indexes the fragments an index does not cover, and only those. */
  @Test
  public void testRefreshIndexesOnlyUncoveredFragments() {
    createTable();
    appendFragment(0, 10);
    appendFragment(10, 20);
    createZonemapIndex();

    Assertions.assertEquals(2, coverage().size(), "Create should cover both initial fragments");
    Set<UUID> segmentsBefore = segmentUuids();

    appendFragment(20, 30);
    appendFragment(30, 40);

    Row result = refresh("");
    Assertions.assertEquals(2L, result.getLong(0), "Only the two new fragments should be indexed");
    Assertions.assertTrue(result.getLong(1) >= 1L, "At least one segment should be added");
    Assertions.assertEquals("idx_id", result.getString(2));

    Assertions.assertEquals(4, coverage().size(), "All four fragments should now be covered");
    Assertions.assertTrue(
        segmentUuids().containsAll(segmentsBefore),
        "Refresh must preserve the segments covering already-indexed fragments");
  }

  @ParameterizedTest
  @EnumSource(
      value = IndexType.class,
      names = {
        "IVF_FLAT",
        "IVF_PQ",
        "IVF_SQ",
        "IVF_RQ",
        "IVF_HNSW_PQ",
        "IVF_HNSW_SQ",
        "IVF_HNSW_RQ"
      })
  public void testRefreshVectorIndex(IndexType type) throws Exception {
    createVectorIndex(type);
    Set<UUID> initial = segmentUuids();
    spark.sql("ALTER TABLE " + fullTable + " CREATE INDEX other_idx USING zonemap (id)");
    appendVectors(512, 544);
    appendVectors(544, 576);
    long before = datasetVersion();

    Row result =
        spark.sql("ALTER TABLE " + fullTable + " REFRESH INDEX IDX_ID").collectAsList().get(0);
    Assertions.assertEquals(2L, result.getLong(0));
    Assertions.assertEquals(2L, result.getLong(1));
    Assertions.assertEquals("idx_id", result.getString(2));
    Assertions.assertEquals(before + 1, datasetVersion());
    Assertions.assertEquals(3, coverage().size());
    Assertions.assertTrue(segmentUuids().containsAll(initial));
    Assertions.assertEquals(initial.size() + 2, segmentUuids().size());
    Assertions.assertEquals(1, segments("other_idx").get(0).fragments().get().size());

    try (Dataset ds = Utils.openDatasetBuilder(LanceSparkReadOptions.from(tableDir)).build()) {
      for (int id : List.of(1, 514, 569)) {
        Assertions.assertEquals(id, nearestId(ds, id, false));
        Assertions.assertEquals(id, nearestId(ds, id, true));
      }
    }
    Row noOp = refresh("");
    Assertions.assertEquals(0L, noOp.getLong(0));
    Assertions.assertEquals(0L, noOp.getLong(1));
    Assertions.assertEquals(before + 1, datasetVersion());
  }

  @Test
  public void testVectorRefreshSizesSegmentsForWholeFragments() {
    createVectorIndex(IndexType.IVF_FLAT);
    Set<UUID> initial = segmentUuids();
    // Eleven equal fragments on ten slots. A simple average would schedule eleven builds.
    appendVectors(512, 864, 11);
    Row result = refresh("");
    Assertions.assertEquals(11L, result.getLong(0));
    Assertions.assertEquals(6L, result.getLong(1));
    Assertions.assertEquals(12, coverage().size());
    Assertions.assertTrue(segmentUuids().containsAll(initial));
  }

  @Test
  public void testRefreshVectorIndexRejectsBuildOptionsEvenWhenCovered() {
    createVectorIndex(IndexType.IVF_FLAT);
    long before = datasetVersion();
    for (String option :
        List.of(
            "NUM_SEGMENTS = 2",
            "num_partitions = 8",
            "train = true",
            "build_mode = 'range'",
            "rows_per_range = 100")) {
      Exception failure =
          Assertions.assertThrows(Exception.class, () -> refresh("WITH (" + option + ")"));
      Assertions.assertTrue(causeChain(failure).contains("Omit the WITH clause"));
    }
    Assertions.assertEquals(before, datasetVersion());
  }

  @Test
  public void testRefreshVectorIndexFailureDoesNotCommitPartialCoverage() throws Exception {
    createVectorIndex(IndexType.IVF_FLAT);
    appendVectors(512, 544);
    appendVectors(544, 576);
    long before = datasetVersion();
    Set<UUID> initial = segmentUuids();
    Path file;
    try (Dataset ds = Utils.openDatasetBuilder(LanceSparkReadOptions.from(tableDir)).build()) {
      file =
          Path.of(
              tableDir, "data", ds.getFragments().get(2).metadata().getFiles().get(0).getPath());
    }
    // One build task can succeed while another cannot read its input.
    Path hidden = Files.move(file, tempDir.resolve("hidden.lance"));
    try {
      Exception failure = Assertions.assertThrows(Exception.class, () -> refresh(""));
      Assertions.assertTrue(
          causeChain(failure).contains(file.getFileName().toString()), causeChain(failure));
      Assertions.assertEquals(before, datasetVersion());
      Assertions.assertEquals(initial, segmentUuids());
    } finally {
      Files.move(hidden, file);
    }
    Assertions.assertEquals(2L, refresh("").getLong(0));
    Assertions.assertEquals(before + 1, datasetVersion());
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void testRefreshDoesNotTrainVectorIndexWithoutLiveCoverage(boolean trained) {
    createVectorIndex(IndexType.IVF_FLAT, trained);
    if (trained) {
      // Retire every indexed fragment while retaining the uncovered append.
      appendVectors(512, 544);
      try (Dataset ds = Utils.openDatasetBuilder(LanceSparkReadOptions.from(tableDir)).build()) {
        ds.delete("id < 512");
      }
    }
    long before = datasetVersion();
    Set<UUID> initial = segmentUuids();
    Assertions.assertFalse(initial.isEmpty());

    Exception error = Assertions.assertThrows(Exception.class, () -> refresh(""));
    Assertions.assertTrue(
        causeChain(error).contains("no live indexed fragments"), causeChain(error));
    Assertions.assertEquals(before, datasetVersion());
    Assertions.assertEquals(initial, segmentUuids());
  }

  @Test
  public void testStaleVectorRefreshCannotResurrectDroppedIndex() {
    createVectorIndex(IndexType.IVF_FLAT);
    appendVectors(512, 544);
    LanceSparkReadOptions readOptions = LanceSparkReadOptions.from(tableDir);
    try (Dataset ds = Utils.openDatasetBuilder(readOptions).build()) {
      OptimizeOptions options =
          OptimizeOptions.builder()
              .indexNames(List.of("idx_id"))
              .numIndicesToMerge(0)
              .retrain(false)
              .maxRowsPerSegment(32L)
              .build();
      OptimizeIndicesPlan plan = OptimizeIndices.plan(ds, options);
      IndexSegmentResult build = plan.getTasks().get(0).execute(ds).orElseThrow();
      IndexSegmentResult merged = plan.getMerges().get(0).execute(ds, List.of(build)).orElseThrow();

      // Use a second handle to put a DROP between planning and the native commit.
      try (Dataset other = Utils.openDatasetBuilder(readOptions).build()) {
        other.dropIndex("idx_id");
      }
      long afterDrop = datasetVersion();
      Exception error =
          Assertions.assertThrows(
              Exception.class, () -> OptimizeIndices.commit(ds, List.of(merged), options));
      Assertions.assertTrue(causeChain(error).contains("commit conflict"), causeChain(error));
      Assertions.assertEquals(afterDrop, datasetVersion());
      Assertions.assertTrue(segments().isEmpty());
    }
  }

  private void createVectorIndex(IndexType type) {
    createVectorIndex(type, true);
  }

  private void createVectorIndex(IndexType type, boolean train) {
    spark.sql(
        "CREATE TABLE "
            + fullTable
            + " (id INT, vector ARRAY<FLOAT>) USING lance "
            + "TBLPROPERTIES ('vector.arrow.fixed-size-list.size' = '8')");
    appendVectors(0, 512);
    IvfBuildParams ivf = new IvfBuildParams.Builder().setNumPartitions(2).build();
    VectorIndexParams.Builder params =
        new VectorIndexParams.Builder(ivf).setDistanceType(DistanceType.L2);
    if (type.name().contains("HNSW")) {
      params.setHnswParams(new HnswBuildParams.Builder().build());
    }
    if (type.name().endsWith("_PQ")) {
      params.setPqParams(
          new PQBuildParams.Builder().setNumBits(8).setNumSubVectors(2).setMaxIters(3).build());
    } else if (type.name().endsWith("_SQ")) {
      params.setSqParams(new SQBuildParams.Builder().build());
    } else if (type.name().endsWith("_RQ")) {
      params.setRqParams(new RQBuildParams.Builder().setNumBits((byte) 5).build());
    }
    try (Dataset ds = Utils.openDatasetBuilder(LanceSparkReadOptions.from(tableDir)).build()) {
      ds.createIndex(
          IndexOptions.builder(
                  List.of("vector"),
                  type,
                  IndexParams.builder().setVectorIndexParams(params.build()).build())
              .withIndexName("idx_id")
              .train(train)
              .build());
    }
  }

  private void appendVectors(int start, int end) {
    appendVectors(start, end, 1);
  }

  private void appendVectors(int start, int end, int partitions) {
    spark.sql(
        String.format(
            "INSERT INTO %s SELECT cast(id AS int), "
                + "transform(sequence(0, 7), i -> cast(sin((id + 1D) * (i + 1.2D)) AS float)) "
                + "FROM range(%d, %d, 1, %d)",
            fullTable, start, end, partitions));
  }

  private static int nearestId(Dataset dataset, int id, boolean useIndex) throws Exception {
    float[] key = new float[8];
    for (int i = 0; i < key.length; i++) {
      key[i] = (float) Math.sin((id + 1.0) * (i + 1.2));
    }
    // Probe every partition and refine approximate candidates against the original vectors.
    ScanOptions options =
        new ScanOptions.Builder()
            .fastSearch(useIndex)
            .nearest(
                new Query.Builder()
                    .setColumn("vector")
                    .setKey(key)
                    .setNprobes(2)
                    .setRefineFactor(32)
                    .setK(1)
                    .setUseIndex(useIndex)
                    .build())
            .build();
    try (Scanner scanner = dataset.newScan(options);
        ArrowReader reader = scanner.scanBatches()) {
      Assertions.assertTrue(reader.loadNextBatch());
      return ((IntVector) reader.getVectorSchemaRoot().getVector("id")).get(0);
    }
  }

  /** A refresh with nothing to do must not commit a new version. */
  @Test
  public void testRefreshIsNoOpWhenFullyCovered() {
    createTable();
    appendFragment(0, 10);
    appendFragment(10, 20);
    createZonemapIndex();

    long versionBefore = datasetVersion();
    Row result = refresh("");

    Assertions.assertEquals(0L, result.getLong(0));
    Assertions.assertEquals(0L, result.getLong(1));
    Assertions.assertEquals(
        versionBefore, datasetVersion(), "A no-op refresh must not commit a version");
  }

  /** A deferred index covers nothing, so refreshing one builds it over the whole table. */
  @Test
  public void testRefreshPopulatesDeferredIndex() {
    createTable();
    appendFragment(0, 10);
    appendFragment(10, 20);
    spark.sql(
        String.format(
            "alter table %s create index idx_id using zonemap (id) with (train = false)",
            fullTable));

    Assertions.assertTrue(coverage().isEmpty(), "A deferred index should cover no fragments");

    // Statistics must be readable for an index that has no files yet.
    Row deferred =
        spark.sql(String.format("show indexes from %s", fullTable)).collectAsList().get(0);
    Assertions.assertEquals(0L, deferred.getLong(4), "A deferred index covers no rows");
    Assertions.assertEquals(
        0.0d, deferred.getDouble(7), 1e-9, "A deferred index should report 0 percent coverage");

    Row result = refresh("");
    Assertions.assertEquals(2L, result.getLong(0));
    Assertions.assertEquals(2, coverage().size());

    Row stats = spark.sql(String.format("show indexes from %s", fullTable)).collectAsList().get(0);
    Assertions.assertEquals(0L, stats.getLong(5), "No fragment should remain unindexed");
    Assertions.assertEquals(0L, stats.getLong(6), "No row should remain unindexed");
    Assertions.assertEquals(100.0d, stats.getDouble(7), 1e-9, "Index should report full coverage");
  }

  /** Data stays queryable and complete through a refresh. */
  @Test
  public void testRefreshedIndexAnswersQueries() {
    createTable();
    appendFragment(0, 10);
    appendFragment(10, 20);
    createZonemapIndex();
    appendFragment(20, 30);

    refresh("");

    Assertions.assertEquals(30L, spark.table(fullTable).count(), "No rows should be lost");
    Assertions.assertEquals(
        1L,
        spark.sql(String.format("select * from %s where id = 25", fullTable)).count(),
        "Point lookup in a refreshed fragment should find its row");
    Assertions.assertEquals(
        10L,
        spark.sql(String.format("select * from %s where id >= 20 and id < 30", fullTable)).count(),
        "Range scan over a refreshed fragment should return every row");
    Assertions.assertEquals(
        0L,
        spark.sql(String.format("select * from %s where id = 99", fullTable)).count(),
        "Absent value should match nothing");
  }

  /** Compaction retires covered fragments; a refresh restores coverage over the replacements. */
  @Test
  public void testRefreshRestoresCoverageAfterCompaction() {
    createTable();
    // One fragment at the compaction target (not a candidate), plus smaller ones that are.
    appendFragment(0, 100);
    appendFragment(100, 110);
    appendFragment(110, 120);
    appendFragment(120, 130);
    spark.sql(
        String.format(
            "alter table %s create index idx_id using zonemap (id) with (num_segments = 1)",
            fullTable));

    spark.sql(String.format("optimize %s with (target_rows_per_fragment = 50)", fullTable));

    refresh("");

    Row stats = spark.sql(String.format("show indexes from %s", fullTable)).collectAsList().get(0);
    Assertions.assertEquals(
        0L,
        stats.getLong(5),
        "Every fragment should be covered after refreshing a compacted table");
    Assertions.assertEquals(
        100.0d, stats.getDouble(7), 1e-9, "Coverage should be complete after refresh");

    Assertions.assertEquals(130L, spark.table(fullTable).count(), "No rows should be lost");
    Assertions.assertEquals(
        1L,
        spark.sql(String.format("select * from %s where id = 105", fullTable)).count(),
        "A row moved by compaction must be found through the refreshed index");
    Assertions.assertEquals(
        30L,
        spark.sql(String.format("select * from %s where id >= 95 and id < 125", fullTable)).count(),
        "A range spanning compacted and untouched fragments must return every row exactly once");
  }

  /**
   * Partial coverage must not report 100%, or an operator polling SHOW INDEXES would stop early.
   */
  @Test
  public void testIndexedPercentNeverOverstatesCoverage() {
    createTable();
    appendFragment(0, 20000);
    createZonemapIndex();
    appendFragment(20000, 20001);

    Row stats = spark.sql(String.format("show indexes from %s", fullTable)).collectAsList().get(0);
    Assertions.assertEquals(1L, stats.getLong(6), "Exactly one row should be unindexed");
    Assertions.assertTrue(
        stats.getDouble(7) < 100.0d,
        "A partially indexed table must not report 100 percent, got " + stats.getDouble(7));

    refresh("");

    Row after = spark.sql(String.format("show indexes from %s", fullTable)).collectAsList().get(0);
    Assertions.assertEquals(
        100.0d, after.getDouble(7), 1e-9, "Full coverage should report exactly 100 percent");
  }

  /** num_segments bounds the number of parallel build tasks, and so the segments committed. */
  @Test
  public void testRefreshRespectsNumSegments() {
    createTable();
    appendFragment(0, 10);
    createZonemapIndex();
    appendFragment(10, 20);
    appendFragment(20, 30);
    appendFragment(30, 40);
    appendFragment(40, 50);

    Row result = refresh("with (num_segments = 2)");
    Assertions.assertEquals(4L, result.getLong(0));
    Assertions.assertEquals(2L, result.getLong(1), "Four fragments should build as two segments");
    Assertions.assertEquals(5, coverage().size());
  }

  /** The column is resolved from the index's field id, so a nested field must round-trip. */
  @Test
  public void testRefreshIndexOnNestedField() {
    spark.sql(
        String.format(
            "create table %s (id int, payload struct<value: int>) using lance;", fullTable));
    spark.sql(String.format("insert into %s values (1, named_struct('value', 10))", fullTable));
    spark.sql(
        String.format(
            "alter table %s create index idx_nested using btree (payload.value)", fullTable));
    spark.sql(String.format("insert into %s values (2, named_struct('value', 20))", fullTable));

    Row result =
        spark
            .sql(String.format("alter table %s refresh index idx_nested", fullTable))
            .collectAsList()
            .get(0);

    Assertions.assertEquals(1L, result.getLong(0), "The appended fragment should be indexed");
    Assertions.assertEquals("idx_nested", result.getString(2));
    Assertions.assertEquals(
        1L,
        spark.sql(String.format("select * from %s where payload.value = 20", fullTable)).count(),
        "The refreshed nested index must answer a lookup on the new fragment");
  }

  /** Index options are forwarded to the segment build. */
  @Test
  public void testRefreshForwardsIndexOptions() {
    createTable();
    appendFragment(0, 10);
    createZonemapIndex();
    appendFragment(10, 20);

    Row result = refresh("with (rows_per_zone = 2048)");
    Assertions.assertEquals(1L, result.getLong(0));
    Assertions.assertEquals(2, coverage().size());
  }

  @Test
  public void testRefreshUnknownIndexFails() {
    createTable();
    appendFragment(0, 10);

    Exception error =
        Assertions.assertThrows(
            Exception.class,
            () -> spark.sql(String.format("alter table %s refresh index missing_idx", fullTable)));
    Assertions.assertTrue(
        causeChain(error).contains("does not exist"),
        "Expected an actionable message, got: " + causeChain(error));
  }

  @Test
  public void testRefreshSystemIndexFails() {
    createTable();
    appendFragment(0, 10);

    Exception error =
        Assertions.assertThrows(
            Exception.class,
            () ->
                spark.sql(
                    String.format("alter table %s refresh index __lance_frag_reuse", fullTable)));
    Assertions.assertTrue(
        causeChain(error).contains("system index"),
        "Expected a system-index rejection, got: " + causeChain(error));
  }

  /**
   * A refreshed segment carries only the key, so an index that carries other columns, which Lance
   * 15 may list only in coveringFields, is rejected before anything is built.
   */
  @Test
  public void testRefreshRejectsIndexWithCoveringFields() {
    createTable();
    appendFragment(0, 10);
    spark.sql(String.format("alter table %s create index idx_id using btree (id)", fullTable));
    List<Index> keyOnly = segments();
    try (org.lance.Dataset dataset =
        Utils.openDatasetBuilder(LanceSparkReadOptions.from(tableDir)).build()) {
      int textFieldId =
          dataset.getLanceSchema().fields().stream()
              .filter(field -> "text".equals(field.getName()))
              .findFirst()
              .get()
              .getId();
      List<Index> withCovering =
          keyOnly.stream()
              .map(segment -> withCoveringField(segment, textFieldId))
              .collect(Collectors.toList());
      dataset
          .newTransactionBuilder()
          .operation(
              CreateIndex.builder()
                  .withNewIndices(withCovering)
                  .withRemovedIndices(keyOnly)
                  .build())
          .build()
          .commit()
          .close();
    }
    // Retire every fragment the index covers, so no segment is left that Lance could compare a
    // refreshed segment's fields with.
    spark.sql(String.format("delete from %s where id < 10", fullTable));
    appendFragment(10, 20);
    long versionBefore = datasetVersion();

    Exception error = Assertions.assertThrows(Exception.class, () -> refresh(""));
    Assertions.assertTrue(
        causeChain(error).contains("declares more than one field"),
        "Expected a multi-field rejection, got: " + causeChain(error));
    Assertions.assertEquals(versionBefore, datasetVersion(), "A rejected refresh must not commit");
  }

  /** Reject unsupported options even when the option names are upper case. */
  @ParameterizedTest
  @ValueSource(
      strings = {
        "train = false",
        "build_mode = 'range'",
        "rows_per_range = 100",
        // Upper-case spellings: option names are normalized before validation.
        "TRAIN = false",
        "BUILD_MODE = 'fragment'",
        "ROWS_PER_RANGE = 100"
      })
  public void testRefreshRejectsUnsupportedBuildOptions(String option) {
    createTable();
    appendFragment(0, 10);
    createZonemapIndex();
    appendFragment(10, 20);

    Exception error =
        Assertions.assertThrows(Exception.class, () -> refresh(String.format("with (%s)", option)));
    Assertions.assertTrue(
        causeChain(error).contains("not supported for REFRESH INDEX"),
        "Expected a rejection naming the option, got: " + causeChain(error));
  }

  /**
   * FTS loads one config for all segments, so a refresh with matching options must keep working.
   */
  @Test
  public void testRefreshFtsIndexWithMatchingOptions() {
    createTable();
    appendFragment(0, 10);
    createFtsIndex();
    Assertions.assertEquals(10L, ftsMatchCount(), "The index should answer before the refresh");

    appendFragment(10, 20);
    Row result =
        spark
            .sql(
                String.format(
                    "alter table %s refresh index idx_text with (%s)", fullTable, FTS_OPTIONS))
            .collectAsList()
            .get(0);

    Assertions.assertEquals(1L, result.getLong(0));
    Assertions.assertEquals(20L, ftsMatchCount(), "Every row should match after the refresh");
    Assertions.assertEquals(
        1L, ftsPhraseCount("text 15"), "Positions must survive so phrase queries still work");
  }

  /** Mismatched FTS config is rejected before commit rather than producing a broken index. */
  @Test
  public void testRefreshFtsIndexRejectsMismatchedOptions() {
    createTable();
    appendFragment(0, 10);
    createFtsIndex();
    appendFragment(10, 20);

    Exception error =
        Assertions.assertThrows(
            Exception.class,
            () ->
                spark
                    .sql(String.format("alter table %s refresh index idx_text", fullTable))
                    .collectAsList());
    Assertions.assertTrue(
        causeChain(error).contains("share one configuration"),
        "Expected a configuration-mismatch rejection, got: " + causeChain(error));

    Assertions.assertEquals(
        1, segments("idx_text").size(), "A rejected refresh must not commit segments");
    Assertions.assertEquals(
        20L, ftsMatchCount(), "Full-text queries must keep working and stay complete");
    Assertions.assertEquals(1L, ftsPhraseCount("text 15"), "Phrase queries must keep working");
  }

  /** An fts index built with defaults on both sides needs no options to refresh. */
  @Test
  public void testRefreshFtsIndexWithDefaultOptions() {
    createTable();
    appendFragment(0, 10);
    spark.sql(String.format("alter table %s create index idx_text using fts (text)", fullTable));
    appendFragment(10, 20);

    Row result =
        spark
            .sql(String.format("alter table %s refresh index idx_text", fullTable))
            .collectAsList()
            .get(0);

    Assertions.assertEquals(1L, result.getLong(0));
    Assertions.assertEquals(20L, ftsMatchCount(), "Every row should match after the refresh");
  }

  /**
   * Lance derives `{column}_idx` for unnamed indexes, so the build must set the name explicitly.
   */
  @Test
  public void testRefreshIndexNamedAfterItsColumn() {
    createTable();
    appendFragment(0, 10);
    spark.sql(String.format("alter table %s create index id_idx using zonemap (id)", fullTable));
    appendFragment(10, 20);

    Row result =
        spark
            .sql(String.format("alter table %s refresh index id_idx", fullTable))
            .collectAsList()
            .get(0);

    Assertions.assertEquals(1L, result.getLong(0));
    Assertions.assertEquals("id_idx", result.getString(2));
    Assertions.assertEquals(
        1L,
        spark.sql(String.format("select * from %s where id = 15", fullTable)).count(),
        "The refreshed index must answer a lookup on the new fragment");
  }

  /** Option names are matched case-insensitively, so an upper-case spelling still takes effect. */
  @Test
  public void testRefreshHonorsUpperCaseOptionNames() {
    createTable();
    appendFragment(0, 10);
    createZonemapIndex();
    appendFragment(10, 20);
    appendFragment(20, 30);
    appendFragment(30, 40);
    appendFragment(40, 50);

    Row result = refresh("WITH (NUM_SEGMENTS = 2)");
    Assertions.assertEquals(4L, result.getLong(0));
    Assertions.assertEquals(
        2L, result.getLong(1), "An upper-case num_segments must bound the segment count");
  }

  /** SHOW INDEXES aggregates across every physical segment of one logical index. */
  @Test
  public void testShowIndexesAggregatesAcrossSegments() {
    createTable();
    appendFragment(0, 10);
    spark.sql(
        String.format(
            "alter table %s create index idx_id using zonemap (id) with (num_segments = 1)",
            fullTable));
    appendFragment(10, 20);
    appendFragment(20, 30);

    Row added = refresh("with (num_segments = 2)");
    Assertions.assertEquals(2L, added.getLong(1));

    List<Index> committed = segments("idx_id");
    Assertions.assertEquals(3, committed.size(), "One created segment plus two refreshed ones");

    Row stats = spark.sql(String.format("show indexes from %s", fullTable)).collectAsList().get(0);
    Assertions.assertEquals(3L, stats.getLong(8), "num_segments must count every segment");
    long expectedSize = 0L;
    for (Index segment : committed) {
      expectedSize += segment.getSizeBytes().orElse(0L);
    }
    Assertions.assertEquals(
        expectedSize, stats.getLong(9), "size_bytes must sum every segment's files");
  }

  /**
   * Row-id indexes (btree) survive compaction; only address-domain indexes need a refresh after.
   */
  @Test
  public void testRefreshAfterCompactionIsNoOpForRowIdIndex() {
    createTable();
    appendFragment(0, 100);
    appendFragment(100, 110);
    appendFragment(110, 120);
    appendFragment(120, 130);
    spark.sql(
        String.format(
            "alter table %s create index idx_btree using btree (id) with (num_segments = 1)",
            fullTable));

    spark.sql(String.format("optimize %s with (target_rows_per_fragment = 50)", fullTable));

    Row stats = spark.sql(String.format("show indexes from %s", fullTable)).collectAsList().get(0);
    Assertions.assertEquals(
        0L, stats.getLong(5), "Compaction must not strand fragments for a row-id index");

    Row result =
        spark
            .sql(String.format("alter table %s refresh index idx_btree", fullTable))
            .collectAsList()
            .get(0);
    Assertions.assertEquals(0L, result.getLong(0), "Nothing should be left to index");
    Assertions.assertEquals(0L, result.getLong(1));
    Assertions.assertEquals(
        1L,
        spark.sql(String.format("select * from %s where id = 105", fullTable)).count(),
        "A row moved by compaction must still be found");
  }

  /** Contiguous segment coverage keeps OPTIMIZE able to group fragments within each run. */
  @Test
  public void testOptimizeStillCompactsWithMultipleIndexSegments() {
    createTable();
    appendFragment(0, 10);
    appendFragment(10, 20);
    appendFragment(20, 30);
    appendFragment(30, 40);
    spark.sql(
        String.format(
            "alter table %s create index idx_btree using btree (id) with (num_segments = 2)",
            fullTable));

    Assertions.assertEquals(4, liveFragmentCount());
    spark.sql(String.format("optimize %s with (target_rows_per_fragment = 1000)", fullTable));

    Assertions.assertTrue(
        liveFragmentCount() < 4,
        "OPTIMIZE must still coalesce fragments a multi-segment index covers, got "
            + liveFragmentCount()
            + " fragments");
    Assertions.assertEquals(40L, spark.table(fullTable).count(), "No rows should be lost");
    Assertions.assertEquals(
        1L,
        spark.sql(String.format("select * from %s where id = 25", fullTable)).count(),
        "Rows must stay reachable through the compacted fragments");
  }

  /** Successive refreshes must each preserve the segments every prior build committed. */
  @Test
  public void testSequentialRefreshesAccumulateSegments() {
    createTable();
    appendFragment(0, 10);
    createZonemapIndex();

    Set<UUID> afterCreate = segmentUuids();
    Assertions.assertEquals(1, afterCreate.size());

    appendFragment(10, 20);
    refresh("");
    Set<UUID> afterFirst = segmentUuids();
    Assertions.assertTrue(
        afterFirst.containsAll(afterCreate), "First refresh must keep the original segment");

    appendFragment(20, 30);
    refresh("");
    Set<UUID> afterSecond = segmentUuids();
    Assertions.assertTrue(
        afterSecond.containsAll(afterFirst), "Second refresh must keep all prior segments");
    Assertions.assertTrue(
        afterSecond.size() > afterFirst.size(), "Second refresh must add a segment");

    Assertions.assertEquals(3, coverage().size(), "All three appended fragments should be covered");
    Assertions.assertEquals(30L, spark.table(fullTable).count());
    Assertions.assertEquals(
        1L,
        spark.sql(String.format("select * from %s where id = 25", fullTable)).count(),
        "A row in the last refreshed fragment must be reachable");
  }

  /** Every scalar index method that supports the id column must be refreshable. */
  @ParameterizedTest
  @ValueSource(strings = {"zonemap", "btree", "bitmap", "bloomfilter"})
  public void testRefreshWorksForEveryIntegerColumnMethod(String method) {
    createTable();
    appendFragment(0, 10);
    spark.sql(String.format("alter table %s create index idx_id using %s (id)", fullTable, method));
    appendFragment(10, 20);

    Row result =
        spark
            .sql(String.format("alter table %s refresh index idx_id", fullTable))
            .collectAsList()
            .get(0);

    Assertions.assertEquals(1L, result.getLong(0), "The appended fragment should be indexed");
    Assertions.assertEquals("idx_id", result.getString(2));
    Assertions.assertEquals(20L, spark.table(fullTable).count(), "No rows should be lost");
  }

  /** String-column index methods (other than FTS, which has its own tests) must be refreshable. */
  @ParameterizedTest
  @ValueSource(strings = {"ngram"})
  public void testRefreshWorksForEveryStringColumnMethod(String method) {
    createTable();
    appendFragment(0, 10);
    spark.sql(
        String.format("alter table %s create index idx_text using %s (text)", fullTable, method));
    appendFragment(10, 20);

    Row result =
        spark
            .sql(String.format("alter table %s refresh index idx_text", fullTable))
            .collectAsList()
            .get(0);

    Assertions.assertEquals(1L, result.getLong(0), "The appended fragment should be indexed");
    Assertions.assertEquals("idx_text", result.getString(2));
    Assertions.assertEquals(20L, spark.table(fullTable).count(), "No rows should be lost");
  }

  /**
   * A stale segment commit must not resurrect an index that was dropped during the build: Lance
   * rejects it as a commit conflict. Exercises the core primitive directly: any connector-side
   * check has the same race.
   */
  @Test
  public void testStaleSegmentCommitDoesNotResurrectDroppedIndex() {
    createTable();
    appendFragment(0, 10);
    createZonemapIndex();
    appendFragment(10, 20);

    LanceSparkReadOptions readOptions = LanceSparkReadOptions.from(tableDir);
    try (org.lance.Dataset commitDataset = Utils.openDatasetBuilder(readOptions).build()) {
      int appendedFragmentId =
          commitDataset.getFragments().get(commitDataset.getFragments().size() - 1).getId();
      IndexParams indexParams =
          IndexParams.builder()
              .setScalarIndexParams(ScalarIndexParams.create("zonemap", "{}"))
              .build();
      Index segment =
          commitDataset.createIndex(
              IndexOptions.builder(Collections.singletonList("id"), IndexType.ZONEMAP, indexParams)
                  .withIndexName("idx_id")
                  .replace(true)
                  .withFragmentIds(Collections.singletonList(appendedFragmentId))
                  .build());

      // Drop on a separate handle, leaving the one above stale.
      try (org.lance.Dataset dropDataset = Utils.openDatasetBuilder(readOptions).build()) {
        dropDataset.dropIndex("idx_id");
      }
      Assertions.assertTrue(segments().isEmpty(), "The drop should have taken effect");

      Exception error =
          Assertions.assertThrows(
              Exception.class,
              () ->
                  commitDataset.commitExistingIndexSegments(
                      "idx_id", "id", Collections.singletonList(segment)));
      Assertions.assertTrue(
          causeChain(error).contains("commit conflict"),
          "Expected a commit conflict, got: " + causeChain(error));
    }

    Assertions.assertTrue(
        segments().isEmpty(),
        "A stale segment commit must not resurrect a concurrently dropped index");
  }

  private void createTable() {
    spark.sql(String.format("create table %s (id int, text string) using lance;", fullTable));
  }

  private static final String FTS_OPTIONS =
      "base_tokenizer = 'simple', language = 'English', max_token_length = 40, "
          + "lower_case = true, stem = false, remove_stop_words = false, "
          + "ascii_folding = false, with_position = true";

  private void createFtsIndex() {
    spark.sql(
        String.format(
            "alter table %s create index idx_text using fts (text) with (%s)",
            fullTable, FTS_OPTIONS));
  }

  private long ftsMatchCount() {
    return spark
        .sql(String.format("select id from %s where lance_match(text, 'text')", fullTable))
        .count();
  }

  private long ftsPhraseCount(String phrase) {
    return spark
        .sql(
            String.format(
                "select id from %s where lance_match_phrase(text, '%s')", fullTable, phrase))
        .count();
  }

  /** Appends one fragment holding ids in [startInclusive, endExclusive). */
  private void appendFragment(int startInclusive, int endExclusive) {
    List<Row> rows =
        IntStream.range(startInclusive, endExclusive)
            .boxed()
            .map(i -> RowFactory.create(i, String.format("text_%d", i)))
            .collect(Collectors.toList());
    try {
      // coalesce(1) keeps each append to a single fragment, so fragment counts stay predictable.
      spark.createDataFrame(rows, SCHEMA).coalesce(1).writeTo(fullTable).append();
    } catch (NoSuchTableException e) {
      throw new IllegalStateException("Test table was not created: " + fullTable, e);
    }
  }

  private void createZonemapIndex() {
    spark.sql(String.format("alter table %s create index idx_id using zonemap (id)", fullTable));
  }

  private Row refresh(String withClause) {
    return spark
        .sql(String.format("alter table %s refresh index idx_id %s", fullTable, withClause))
        .collectAsList()
        .get(0);
  }

  /** Fragment ids covered by every segment of the test index. */
  private Set<Integer> coverage() {
    Set<Integer> covered = new HashSet<>();
    for (Index segment : segments()) {
      covered.addAll(segment.fragments().orElse(Collections.emptyList()));
    }
    return covered;
  }

  private Set<UUID> segmentUuids() {
    return segments().stream().map(Index::uuid).collect(Collectors.toSet());
  }

  private List<Index> segments() {
    return segments("idx_id");
  }

  private List<Index> segments(String indexName) {
    try (org.lance.Dataset dataset =
        Utils.openDatasetBuilder(LanceSparkReadOptions.from(tableDir)).build()) {
      return dataset.getIndexes().stream()
          .filter(index -> indexName.equals(index.name()))
          .collect(Collectors.toList());
    }
  }

  /** A copy of {@code segment} that also carries the field {@code coveringFieldId}. */
  private static Index withCoveringField(Index segment, int coveringFieldId) {
    return Index.builder()
        .uuid(segment.uuid())
        .fields(segment.fields())
        .coveringFields(Collections.singletonList(coveringFieldId))
        .name(segment.name())
        .datasetVersion(segment.datasetVersion())
        .fragments(segment.fragments().orElse(null))
        .indexDetails(segment.indexDetails().orElse(null))
        .indexVersion(segment.indexVersion())
        .createdAt(segment.createdAt().orElse(null))
        .baseId(segment.baseId().orElse(null))
        .sizeBytes(segment.getSizeBytes().orElse(null))
        .files(segment.getFiles().orElse(null))
        .indexType(segment.indexType())
        .clusteringId(segment.clusteringId().orElse(null))
        .metadata(segment.metadata())
        .build();
  }

  private int liveFragmentCount() {
    try (org.lance.Dataset dataset =
        Utils.openDatasetBuilder(LanceSparkReadOptions.from(tableDir)).build()) {
      return dataset.getFragmentStatistics().size();
    }
  }

  private long datasetVersion() {
    try (org.lance.Dataset dataset =
        Utils.openDatasetBuilder(LanceSparkReadOptions.from(tableDir)).build()) {
      return dataset.version();
    }
  }

  private static String causeChain(Throwable error) {
    StringBuilder messages = new StringBuilder();
    for (Throwable current = error; current != null; current = current.getCause()) {
      messages.append(current.getMessage()).append(" | ");
    }
    return messages.toString();
  }
}
