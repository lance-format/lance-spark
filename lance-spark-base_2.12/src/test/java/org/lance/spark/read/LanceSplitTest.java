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

import org.lance.Dataset;
import org.lance.spark.LanceSparkReadOptions;
import org.lance.spark.TestUtils;
import org.lance.spark.utils.Utils;

import org.apache.commons.io.FileUtils;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.net.URI;
import java.nio.file.Path;
import java.util.Collections;

import static org.junit.jupiter.api.Assertions.*;

public class LanceSplitTest {

  @Test
  public void testPlanScanPreservesFragmentIdsAndLogicalCountsAfterDelete(@TempDir Path dir)
      throws Exception {
    Path copy = dir.resolve("copy.lance");
    FileUtils.copyDirectory(
        new File(URI.create(TestUtils.TestTable1Config.datasetUri)), copy.toFile());
    LanceSparkReadOptions options = LanceSparkReadOptions.from(copy.toString());
    try (Dataset dataset = Utils.openDatasetBuilder(options).build()) {
      // Drop fragment 0 and delete one of the two rows in fragment 1.
      dataset.delete("x < 3");
      LanceSplit.ScanPlanResult plan = LanceSplit.planScan(dataset, options);
      assertEquals(1, plan.getSplits().size());
      assertEquals(Collections.singletonList(1), plan.getSplits().get(0).getFragments());
      assertEquals(Collections.singletonMap(1, 1L), plan.getFragmentRowCounts());
      assertEquals(dataset.version(), plan.getRef().getVersionNumber().get().longValue());
    }
  }

  @Test
  public void testPlanScanReturnsNonEmptySplits() {
    LanceSplit.ScanPlanResult result = LanceSplit.planScan(TestUtils.TestTable1Config.readOptions);
    assertFalse(result.getSplits().isEmpty());
    assertTrue(result.getRef().getVersionNumber().get() > 0);
  }

  @Test
  public void testPlanScanEachSplitHasSingleFragment() {
    LanceSplit.ScanPlanResult result = LanceSplit.planScan(TestUtils.TestTable1Config.readOptions);
    for (LanceSplit split : result.getSplits()) {
      assertEquals(1, split.getFragments().size());
    }
  }

  @Test
  public void testPlanScanReturnsFragmentRowCounts() {
    LanceSplit.ScanPlanResult result = LanceSplit.planScan(TestUtils.TestTable1Config.readOptions);
    assertFalse(result.getFragmentRowCounts().isEmpty());
    // Every fragment in splits should have a row count entry
    for (LanceSplit split : result.getSplits()) {
      for (int fragmentId : split.getFragments()) {
        assertTrue(
            result.getFragmentRowCounts().containsKey(fragmentId),
            "Missing row count for fragment " + fragmentId);
        assertTrue(
            result.getFragmentRowCounts().get(fragmentId) >= 0,
            "Row count should be non-negative for fragment " + fragmentId);
      }
    }
  }

  /**
   * Contract test: {@link LanceSplit#planScan(Dataset, LanceSparkReadOptions)} must not close the
   * externally-owned dataset handle. {@link LanceScanBuilder#build()} relies on this so it can keep
   * using the single open handle for both manifest/zonemap loading and split planning.
   */
  @Test
  public void testPlanScanWithDatasetDoesNotCloseExternalDataset() {
    try (Dataset dataset =
        Utils.openDatasetBuilder(TestUtils.TestTable1Config.readOptions).build()) {
      LanceSplit.ScanPlanResult result =
          LanceSplit.planScan(dataset, TestUtils.TestTable1Config.readOptions);
      assertFalse(result.getSplits().isEmpty());

      // If planScan(Dataset) accidentally closed the handle, subsequent native calls would
      // throw. Re-issue native calls to assert the dataset is still usable.
      assertFalse(dataset.getFragments().isEmpty());
      assertTrue(dataset.getVersion().getId() > 0);
    }
  }

  /**
   * Contract test: the long-typed resolved version returned by {@link LanceSplit#planScan(Dataset,
   * LanceSparkReadOptions)} must round-trip through {@link org.lance.spark.LanceSparkReadOptions}
   * as a LanceRef without truncation. This guards against silently casting to {@code int}, which
   * would corrupt the snapshot-isolation guarantee for long-lived high-write-frequency datasets.
   */
  @Test
  public void testResolvedVersionRoundTripsAsLong() {
    LanceSplit.ScanPlanResult result = LanceSplit.planScan(TestUtils.TestTable1Config.readOptions);
    long resolved = result.getRef().getVersionNumber().get();
    assertEquals(
        resolved,
        TestUtils.TestTable1Config.readOptions
            .withRef(org.lance.spark.LanceRef.ofMain(resolved))
            .getRef()
            .getVersionNumber()
            .get());
  }
}
