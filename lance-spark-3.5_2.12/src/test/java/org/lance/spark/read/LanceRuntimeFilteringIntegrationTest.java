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

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.Map;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class LanceRuntimeFilteringIntegrationTest extends BaseLanceRuntimeFilteringIntegrationTest {

  /**
   * After an {@code UPDATE} without {@code OPTIMIZE}, the same stable {@code _rowid} exists in both
   * the old fragment (marked deleted) and the new fragment (live). Both static and runtime {@code
   * _rowid} pruning must resolve to only the single live fragment and return the updated value.
   */
  @Test
  public void testRowIdPruningAfterUpdateWithoutOptimize() {
    String fact = createFact(defaultCatalog, false, false, true);
    String capturedPath = tempDir.resolve("captured_update_rowids_" + suffix()).toString();
    spark.sql("SELECT _rowid AS rid, id FROM " + fact).write().parquet(capturedPath);

    Row before = spark.sql("SELECT _rowid, _rowaddr FROM " + fact + " WHERE id = 30").first();
    long targetRowId = before.getLong(0);
    long originalRowAddr = before.getLong(1);

    // Update one row and intentionally skip OPTIMIZE so the old copy remains deleted in its
    // original fragment while the live copy resides in a newly appended fragment.
    spark.sql("UPDATE " + fact + " SET payload = 'v_3_0_updated' WHERE id = 30");

    Row after = spark.sql("SELECT _rowid, _rowaddr FROM " + fact + " WHERE id = 30").first();
    assertEquals(targetRowId, after.getLong(0));
    assertNotEquals(originalRowAddr, after.getLong(1));

    // Static _rowid = x scans only the single live fragment and returns the updated payload.
    Dataset<Row> staticQuery =
        spark.sql("SELECT id, payload FROM " + fact + " WHERE _rowid = " + targetRowId);
    assertEquals(
        Collections.singletonList(RowFactory.create(30, "v_3_0_updated")),
        staticQuery.collectAsList());
    Map<String, String> staticMeta = LanceScanTestHelper.extractLanceScanMetadata(staticQuery);
    assertNotNull(staticMeta);
    assertEquals("1", staticMeta.get("numPartitions"), staticMeta.toString());
    assertTrue(Integer.parseInt(staticMeta.get("originalFragmentCount")) >= 2);

    // Runtime join on _rowid also prunes to the single live fragment without OPTIMIZE.
    spark.conf().set("spark.sql.adaptive.enabled", "true");
    spark.conf().unset("spark.sql.optimizer.dynamicPartitionPruning.reuseBroadcastOnly");
    spark.conf().unset("spark.sql.optimizer.dynamicPartitionPruning.fallbackFilterRatio");
    spark.conf().unset("spark.sql.autoBroadcastJoinThreshold");
    spark.read().parquet(capturedPath).createOrReplaceTempView("captured_update_rowids");

    Dataset<Row> joined =
        spark.sql(
            "SELECT /*+ BROADCAST(c) */ f.id, f.payload FROM "
                + fact
                + " f JOIN captured_update_rowids c ON f._rowid = c.rid WHERE c.id = 30");
    assertEquals(
        Collections.singletonList("30:v_3_0_updated"),
        joined.collectAsList().stream()
            .map(row -> row.getInt(0) + ":" + row.getString(1))
            .collect(Collectors.toList()));
    assertRuntimePruned(joined);
    Map<String, String> runtimeMeta = runtimeMetadata(joined);
    assertEquals("[_rowid]", runtimeMeta.get("runtimeFilterColumns"), runtimeMeta.toString());
    assertEquals("1", runtimeMeta.get("numPartitions"), runtimeMeta.toString());
  }
}
