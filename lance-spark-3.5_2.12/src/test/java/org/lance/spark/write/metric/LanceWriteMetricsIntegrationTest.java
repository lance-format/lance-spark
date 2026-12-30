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
package org.lance.spark.write.metric;

import org.lance.Dataset;
import org.lance.Fragment;
import org.lance.fragment.DataFile;
import org.lance.spark.LanceSparkReadOptions;
import org.lance.spark.utils.Utils;

import org.junit.jupiter.api.Test;

import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;

public class LanceWriteMetricsIntegrationTest extends BaseLanceWriteMetricsIntegrationTest {

  /**
   * A MERGE task that both updates and inserts on a stable-row-ID table splits rows across two
   * writers; outputMetrics must report the combined updated + inserted rows and bytes rather than
   * letting insertWriter.commit() overwrite updateWriter.commit().
   */
  @Test
  void testMergeUpdateAndInsertPopulatesOutputMetrics() throws Exception {
    String table = "lance.default.write_metrics_merge_test";
    spark.sql(
        String.format(
            "CREATE TABLE %s (id INT, text STRING) USING LANCE"
                + " TBLPROPERTIES ('enable_stable_row_ids' = 'true');",
            table));
    spark.sql(
        String.format(
            "INSERT INTO %s (id, text) VALUES %s ;",
            table,
            IntStream.range(0, 10)
                .boxed()
                .map(i -> String.format("(%d, 'orig_%d')", i, i))
                .collect(Collectors.joining(","))));

    String datasetUri =
        spark.sql("DESCRIBE TABLE EXTENDED " + table).collectAsList().stream()
            .filter(r -> "Location".equals(r.getString(0)))
            .findFirst()
            .orElseThrow(() -> new AssertionError("Missing Location in DESCRIBE TABLE EXTENDED"))
            .getString(1);
    Set<Integer> fragmentIdsBefore;
    try (Dataset ds = Utils.openDatasetBuilder(LanceSparkReadOptions.from(datasetUri)).build()) {
      fragmentIdsBefore =
          ds.getFragments().stream().map(Fragment::getId).collect(Collectors.toSet());
    }

    spark.sparkContext().listenerBus().waitUntilEmpty(10000);
    listener.bytesWritten.set(0);
    listener.recordsWritten.set(0);

    String prevShufflePartitions = spark.conf().get("spark.sql.shuffle.partitions");
    spark.conf().set("spark.sql.shuffle.partitions", "1");
    try {
      // 6 matched updates (ids 0..5) + 3 unmatched inserts (ids 10..12) in a single task.
      spark.sql(
          String.format(
              "MERGE INTO %s t USING ("
                  + "SELECT CAST(id AS INT) AS id, CONCAT('updated_', id) AS text FROM range(0, 6) "
                  + "UNION ALL "
                  + "SELECT CAST(id AS INT) AS id, CONCAT('inserted_', id) AS text FROM range(10, 13)"
                  + ") s ON t.id = s.id "
                  + "WHEN MATCHED THEN UPDATE SET * "
                  + "WHEN NOT MATCHED THEN INSERT *",
              table));
    } finally {
      spark.conf().set("spark.sql.shuffle.partitions", prevShufflePartitions);
    }
    spark.sparkContext().listenerBus().waitUntilEmpty(10000);

    long expectedNewBytes;
    try (Dataset ds = Utils.openDatasetBuilder(LanceSparkReadOptions.from(datasetUri)).build()) {
      expectedNewBytes =
          ds.getFragments().stream()
              .filter(f -> !fragmentIdsBefore.contains(f.getId()))
              .flatMap(f -> f.metadata().getFiles().stream())
              .mapToLong(DataFile::getFileSizeBytes)
              .sum();
    }

    assertEquals(
        9,
        listener.recordsWritten.get(),
        "outputMetrics.recordsWritten must include both updated (6) and inserted (3) rows");
    assertEquals(
        expectedNewBytes,
        listener.bytesWritten.get(),
        "outputMetrics.bytesWritten must include both updated and inserted fragment bytes");
  }
}
