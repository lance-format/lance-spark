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
package org.lance.spark.read;

import org.lance.CommitBuilder;
import org.lance.Dataset;
import org.lance.Fragment;
import org.lance.Transaction;
import org.lance.compaction.CompactionOptions;
import org.lance.index.Index;
import org.lance.index.IndexParams;
import org.lance.index.IndexType;
import org.lance.index.scalar.ScalarIndexParams;
import org.lance.operation.CreateIndex;
import org.lance.spark.LanceSparkReadOptions;
import org.lance.spark.utils.Optional;

import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.ArrowStreamReader;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.apache.spark.sql.connector.expressions.Expression;
import org.apache.spark.sql.connector.expressions.FieldReference;
import org.apache.spark.sql.connector.expressions.LiteralValue;
import org.apache.spark.sql.connector.expressions.filter.Predicate;
import org.apache.spark.sql.types.DataTypes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class ScalarIndexScanPlannerTest {

  private static Set<Integer> intSet(int... values) {
    Set<Integer> s = new HashSet<>();
    for (int v : values) {
      s.add(v);
    }
    return s;
  }

  private static List<LanceSplit> splitsFor(int... fragmentIds) {
    List<LanceSplit> splits = new ArrayList<>(fragmentIds.length);
    for (int id : fragmentIds) {
      splits.add(new LanceSplit(Collections.singletonList(id)));
    }
    return splits;
  }

  @Test
  void testUncoveredWideFanoutNarrowCoexistingZonemapAndCountFilter() {
    Predicate idEq5 =
        new Predicate(
            "=",
            new Expression[] {
              FieldReference.column("id"), new LiteralValue<>(5, DataTypes.IntegerType)
            });

    LanceSparkReadOptions optsMax2 =
        LanceSparkReadOptions.builder()
            .datasetUri("s3://b/t.lance")
            .scalarIndexMaxSegmentFragments(2)
            .build();

    // 1. Global BTree covering {0, 1, 2}, fragment 3 uncovered:
    // Scanning all 4 splits -> touchedSplits=3 > 2 => all false
    ScalarIndexSegmentCoverage globalBtree =
        new ScalarIndexSegmentCoverage(
            Collections.singleton("id"), intSet(0, 1, 2), /* isZonemap= */ false);
    assertArrayEquals(
        new boolean[] {false, false, false, false},
        ScalarIndexScanPlanner.planPartitionUseScalarIndex(
            optsMax2,
            Optional.of("id = 5"),
            new Predicate[] {idEq5},
            null,
            Collections.singletonList(globalBtree),
            splitsFor(0, 1, 2, 3)));

    // 2. Same global BTree, pruned down to splits {1, 3}: touchedSplits=1 <= 2 => split 1 true,
    // uncovered split 3 false
    assertArrayEquals(
        new boolean[] {true, false},
        ScalarIndexScanPlanner.planPartitionUseScalarIndex(
            optsMax2,
            Optional.of("id = 5"),
            new Predicate[] {idEq5},
            null,
            Collections.singletonList(globalBtree),
            splitsFor(1, 3)));

    // 3. Co-existing wide ZONEMAP ({0, 1, 2, 3}) + fragment-scoped BTREE segments ({0}, {1}, {2}):
    // covered fragments {0, 1, 2} keep true; fragment 3 (covered only by wide ZONEMAP) gets false
    List<ScalarIndexSegmentCoverage> mixed =
        Arrays.asList(
            new ScalarIndexSegmentCoverage(Collections.singleton("id"), intSet(0, 1, 2, 3), true),
            new ScalarIndexSegmentCoverage(Collections.singleton("id"), intSet(0), false),
            new ScalarIndexSegmentCoverage(Collections.singleton("id"), intSet(1), false),
            new ScalarIndexSegmentCoverage(Collections.singleton("id"), intSet(2), false));
    assertArrayEquals(
        new boolean[] {true, true, true, false},
        ScalarIndexScanPlanner.planPartitionUseScalarIndex(
            optsMax2,
            Optional.of("id = 5"),
            new Predicate[] {idEq5},
            null,
            mixed,
            splitsFor(0, 1, 2, 3)));

    // 4. COUNT(col) pushed as countFilterColumn with empty pushedPredicates
    ScalarIndexSegmentCoverage narrowColIdx =
        new ScalarIndexSegmentCoverage(Collections.singleton("val"), intSet(0, 1), false);
    assertArrayEquals(
        new boolean[] {true, true, false},
        ScalarIndexScanPlanner.planPartitionUseScalarIndex(
            optsMax2,
            Optional.of("`val` IS NOT NULL"),
            new Predicate[0],
            "val",
            Collections.singletonList(narrowColIdx),
            splitsFor(0, 1, 2)));

    // 5. Legacy null segments fallback honors readOptions.isUseScalarIndex()
    assertArrayEquals(
        new boolean[] {true, true},
        ScalarIndexScanPlanner.planPartitionUseScalarIndex(
            optsMax2, Optional.of("id = 5"), new Predicate[0], null, null, splitsFor(0, 1)));

    // 6. Unknown manifest indexType (isUnknownType=true) conservatively preserves native scalar
    // index selection on covered fragments even above maxSegmentFragments
    ScalarIndexSegmentCoverage unknownPluginSeg =
        new ScalarIndexSegmentCoverage(
            Collections.singleton("id"),
            intSet(0, 1, 2),
            /* isZonemap= */ false,
            /* isUnknownType= */ true);
    assertArrayEquals(
        new boolean[] {true, true, true, false},
        ScalarIndexScanPlanner.planPartitionUseScalarIndex(
            optsMax2,
            Optional.of("id = 5"),
            new Predicate[] {idEq5},
            null,
            Collections.singletonList(unknownPluginSeg),
            splitsFor(0, 1, 2, 3)));

    // 7. Linear scaling on 10,000 fragment-scoped segments x 10,000 splits
    int n = 10_000;
    List<ScalarIndexSegmentCoverage> manySegments = new ArrayList<>(n);
    List<LanceSplit> manySplits = new ArrayList<>(n + 1);
    for (int i = 0; i < n; i++) {
      manySegments.add(
          new ScalarIndexSegmentCoverage(
              Collections.singleton("id"), Collections.singleton(i), false));
      manySplits.add(new LanceSplit(Collections.singletonList(i)));
    }
    manySplits.add(new LanceSplit(Collections.singletonList(n))); // 1 uncovered trailing fragment
    boolean[] largeFlags =
        ScalarIndexScanPlanner.planPartitionUseScalarIndex(
            optsMax2,
            Optional.of("id = 5"),
            new Predicate[] {idEq5},
            null,
            manySegments,
            manySplits);
    for (int i = 0; i < n; i++) {
      assertTrue(largeFlags[i]);
    }
    assertFalse(largeFlags[n]);
  }

  @Test
  void testLegacyNullIndexDetailsAndDeferredCompactionSystemIndex(@TempDir Path tempDir)
      throws Exception {
    Predicate idEq5 =
        new Predicate(
            "=",
            new Expression[] {
              FieldReference.column("id"), new LiteralValue<>(5, DataTypes.IntegerType)
            });

    // 1. Legacy BTree manifest entry without protobuf index_details (indexType() == null)
    String legacyUri = tempDir.resolve("legacy_idx.lance").toString();
    try (RootAllocator alloc = new RootAllocator(Long.MAX_VALUE);
        IntVector vec = new IntVector("id", alloc)) {
      int rows = 200;
      vec.allocateNew(rows);
      for (int i = 0; i < rows; i++) {
        vec.set(i, i);
      }
      vec.setValueCount(rows);
      ByteArrayOutputStream out = new ByteArrayOutputStream();
      try (VectorSchemaRoot root = VectorSchemaRoot.of(vec);
          ArrowStreamWriter writer = new ArrowStreamWriter(root, null, out)) {
        root.setRowCount(rows);
        writer.start();
        writer.writeBatch();
        writer.end();
      }
      try (ArrowStreamReader reader =
              new ArrowStreamReader(new ByteArrayInputStream(out.toByteArray()), alloc);
          Dataset ds = Dataset.write().allocator(alloc).reader(reader).uri(legacyUri).execute()) {
        ds.createIndex(
            Collections.singletonList("id"),
            IndexType.BTREE,
            java.util.Optional.of("id_idx"),
            IndexParams.builder().setScalarIndexParams(ScalarIndexParams.create("btree")).build(),
            false);
        List<Index> originals = ds.getIndexes();
        Index original = originals.get(0);
        Index stripped =
            Index.builder()
                .uuid(original.uuid())
                .fields(original.fields())
                .name(original.name())
                .datasetVersion(original.datasetVersion())
                .fragments(original.fragments().orElse(null))
                .indexVersion(0)
                .build();
        try (Transaction tx =
                new Transaction.Builder()
                    .readVersion(ds.version())
                    .operation(
                        CreateIndex.builder()
                            .withNewIndices(Collections.singletonList(stripped))
                            .withRemovedIndices(originals)
                            .build())
                    .build();
            Dataset legacy = new CommitBuilder(ds).execute(tx)) {
          List<ScalarIndexSegmentCoverage> segs =
              ScalarIndexScanPlanner.extractSegments(
                  legacy, legacy.getLanceSchema(), Collections.singleton(0));
          assertEquals(1, segs.size());
          assertTrue(segs.get(0).isUnknownType());
          boolean[] flags =
              ScalarIndexScanPlanner.planPartitionUseScalarIndex(
                  LanceSparkReadOptions.builder().datasetUri(legacyUri).build(),
                  Optional.of("id = 5"),
                  new Predicate[] {idEq5},
                  null,
                  segs,
                  splitsFor(0));
          assertArrayEquals(new boolean[] {true}, flags);
        }
      }
    }

    // 2. Compaction with deferIndexRemap=true creates __lance_frag_reuse (indexType() == null):
    // extractSegments must ignore reserved system indexes so wide-fanout guard still applies
    String compactUri = tempDir.resolve("deferred_compact.lance").toString();
    try (RootAllocator alloc = new RootAllocator(Long.MAX_VALUE);
        IntVector vec = new IntVector("id", alloc)) {
      int rows = 400;
      vec.allocateNew(rows);
      for (int i = 0; i < rows; i++) {
        vec.set(i, i);
      }
      vec.setValueCount(rows);
      ByteArrayOutputStream out = new ByteArrayOutputStream();
      try (VectorSchemaRoot root = VectorSchemaRoot.of(vec);
          ArrowStreamWriter writer = new ArrowStreamWriter(root, null, out)) {
        root.setRowCount(rows);
        writer.start();
        writer.writeBatch();
        writer.end();
      }
      try (ArrowStreamReader reader =
              new ArrowStreamReader(new ByteArrayInputStream(out.toByteArray()), alloc);
          Dataset ds =
              Dataset.write()
                  .allocator(alloc)
                  .reader(reader)
                  .uri(compactUri)
                  .maxRowsPerFile(50)
                  .maxRowsPerGroup(50)
                  .execute()) {
        // 8 fragments total; maxSegmentFragments = 2 => disabled before and after compaction
        ds.createIndex(
            Collections.singletonList("id"),
            IndexType.BTREE,
            java.util.Optional.of("id_idx"),
            IndexParams.builder().setScalarIndexParams(ScalarIndexParams.create("btree")).build(),
            false);
        ds.compact(
            CompactionOptions.builder()
                .withTargetRowsPerFragment(100)
                .withMaxRowsPerGroup(100)
                .withDeferIndexRemap(true)
                .build());
        ds.checkoutLatest();

        Set<Integer> liveIds = new HashSet<>();
        List<LanceSplit> splits = new ArrayList<>();
        for (Fragment f : ds.getFragments()) {
          liveIds.add(f.getId());
          splits.add(new LanceSplit(Collections.singletonList(f.getId())));
        }
        assertEquals(4, splits.size());

        List<ScalarIndexSegmentCoverage> segs =
            ScalarIndexScanPlanner.extractSegments(ds, ds.getLanceSchema(), liveIds);
        assertEquals(1, segs.size());
        assertFalse(segs.get(0).isUnknownType());

        boolean[] flags =
            ScalarIndexScanPlanner.planPartitionUseScalarIndex(
                LanceSparkReadOptions.builder()
                    .datasetUri(compactUri)
                    .scalarIndexMaxSegmentFragments(2)
                    .build(),
                Optional.of("id = 5"),
                new Predicate[] {idEq5},
                null,
                segs,
                splits);
        assertArrayEquals(new boolean[] {false, false, false, false}, flags);
      }
    }
  }
}
