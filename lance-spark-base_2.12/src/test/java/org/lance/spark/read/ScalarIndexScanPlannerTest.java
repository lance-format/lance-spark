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

import org.lance.spark.LanceSparkReadOptions;
import org.lance.spark.utils.Optional;

import org.apache.spark.sql.connector.expressions.Expression;
import org.apache.spark.sql.connector.expressions.FieldReference;
import org.apache.spark.sql.connector.expressions.LiteralValue;
import org.apache.spark.sql.connector.expressions.filter.Predicate;
import org.apache.spark.sql.types.DataTypes;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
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
}
