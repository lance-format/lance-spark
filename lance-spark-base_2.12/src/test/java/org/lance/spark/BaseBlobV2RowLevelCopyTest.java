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

import org.apache.spark.sql.Row;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public abstract class BaseBlobV2RowLevelCopyTest extends AbstractBlobV2CopyTest {

  @Test
  public void testUpdateScalarColumnPreservesCarriedForwardBlobs() throws Exception {
    String tgt = "v2_rl_upd_tgt_" + System.currentTimeMillis();
    String fqTgt = fq(tgt);
    byte[] blobA = deterministicBlob(150, 16);
    byte[] blobB = deterministicBlob(151, 16);
    createV2BlobTagTarget(fqTgt);
    insertTagRow(fqTgt, 1, blobA, "a");
    insertTagRow(fqTgt, 2, blobB, "b");
    try {
      spark.sql("UPDATE " + fqTgt + " SET tag = 'z' WHERE id = 1");

      List<Row> rows = spark.sql("SELECT id, tag FROM " + fqTgt + " ORDER BY id").collectAsList();
      assertEquals(2, rows.size());
      assertEquals("z", rows.get(0).getString(1));
      assertEquals("b", rows.get(1).getString(1));
      assertTargetBlobBytes(datasetUriOf(tgt), rowAddressesOf(fqTgt), new byte[][] {blobA, blobB});
    } finally {
      spark.sql("DROP TABLE IF EXISTS " + fqTgt);
    }
  }

  @Test
  public void testMergeMatchedUpdateCopiesSourceBlob() throws Exception {
    String src = "v2_rl_merge_src_" + System.currentTimeMillis();
    String tgt = "v2_rl_merge_tgt_" + System.currentTimeMillis();
    String fqSrc = fq(src);
    String fqTgt = fq(tgt);
    byte[] sourceBlob = deterministicBlob(152, 16);
    byte[] targetBlob = deterministicBlob(153, 16);
    createV2BlobSource(fqSrc, row(1, sourceBlob));
    createV2BlobTagTarget(fqTgt);
    insertTagRow(fqTgt, 1, targetBlob, "a");
    try {
      Map<String, String> properties = Collections.singletonMap("request", "blob-update");
      LanceSpark.executeSql(
          spark,
          "MERGE INTO "
              + fqTgt
              + " t USING "
              + fqSrc
              + " s ON t.id = s.id"
              + " WHEN MATCHED THEN UPDATE SET t.data = s.data",
          properties);

      assertTargetBlobBytes(datasetUriOf(tgt), rowAddressesOf(fqTgt), new byte[][] {sourceBlob});
      assertEquals(
          properties,
          TestUtils.readTransactionProperties(LanceSparkReadOptions.from(datasetUriOf(tgt))));
    } finally {
      spark.sql("DROP TABLE IF EXISTS " + fqSrc);
      spark.sql("DROP TABLE IF EXISTS " + fqTgt);
    }
  }

  @Test
  public void testMergeNotMatchedInsertCopiesSourceBlob() throws Exception {
    String src = "v2_rl_ins_src_" + System.currentTimeMillis();
    String tgt = "v2_rl_ins_tgt_" + System.currentTimeMillis();
    String fqSrc = fq(src);
    String fqTgt = fq(tgt);
    byte[] existingBlob = deterministicBlob(154, 16);
    byte[] insertedBlob = deterministicBlob(155, 16);
    createV2BlobSource(fqSrc, row(1, existingBlob), row(2, insertedBlob));
    createV2BlobTagTarget(fqTgt);
    insertTagRow(fqTgt, 1, existingBlob, "a");
    try {
      Map<String, String> properties = Collections.singletonMap("request", "blob-insert-only");
      LanceSpark.executeSql(
          spark,
          "MERGE INTO "
              + fqTgt
              + " t USING "
              + fqSrc
              + " s ON t.id = s.id"
              + " WHEN NOT MATCHED THEN INSERT (id, data, tag) VALUES (s.id, s.data, 'n')",
          properties);

      assertEquals(2, spark.sql("SELECT * FROM " + fqTgt).count());
      assertTargetBlobBytes(
          datasetUriOf(tgt), rowAddressesOf(fqTgt), new byte[][] {existingBlob, insertedBlob});
      assertEquals(
          properties,
          TestUtils.readTransactionProperties(LanceSparkReadOptions.from(datasetUriOf(tgt))));
    } finally {
      spark.sql("DROP TABLE IF EXISTS " + fqSrc);
      spark.sql("DROP TABLE IF EXISTS " + fqTgt);
    }
  }

  @Test
  public void testMergeMatchedAndNotMatchedCopiesBothBranches() throws Exception {
    String src = "v2_rl_both_src_" + System.currentTimeMillis();
    String tgt = "v2_rl_both_tgt_" + System.currentTimeMillis();
    String fqSrc = fq(src);
    String fqTgt = fq(tgt);
    byte[] updatedBlob = deterministicBlob(156, 16);
    byte[] insertedBlob = deterministicBlob(157, 16);
    byte[] originalBlob = deterministicBlob(158, 16);
    createV2BlobSource(fqSrc, row(1, updatedBlob), row(2, insertedBlob));
    createV2BlobTagTarget(fqTgt);
    insertTagRow(fqTgt, 1, originalBlob, "a");
    try {
      Map<String, String> properties = Collections.singletonMap("request", "blob-mixed-merge");
      LanceSpark.executeSql(
          spark,
          "MERGE INTO "
              + fqTgt
              + " t USING "
              + fqSrc
              + " s ON t.id = s.id"
              + " WHEN MATCHED THEN UPDATE SET t.data = s.data"
              + " WHEN NOT MATCHED THEN INSERT (id, data, tag) VALUES (s.id, s.data, 'n')",
          properties);

      assertTargetBlobBytes(
          datasetUriOf(tgt), rowAddressesOf(fqTgt), new byte[][] {updatedBlob, insertedBlob});
      assertEquals(
          properties,
          TestUtils.readTransactionProperties(LanceSparkReadOptions.from(datasetUriOf(tgt))));
    } finally {
      spark.sql("DROP TABLE IF EXISTS " + fqSrc);
      spark.sql("DROP TABLE IF EXISTS " + fqTgt);
    }
  }

  @Test
  public void testMergeScalarOnlyUpdatePreservesTargetBlob() throws Exception {
    String src = "v2_rl_scalar_src_" + System.currentTimeMillis();
    String tgt = "v2_rl_scalar_tgt_" + System.currentTimeMillis();
    String fqSrc = fq(src);
    String fqTgt = fq(tgt);
    byte[] sourceBlob = deterministicBlob(159, 16);
    byte[] targetBlob = deterministicBlob(160, 16);
    createV2BlobSource(fqSrc, row(1, sourceBlob));
    createV2BlobTagTarget(fqTgt);
    insertTagRow(fqTgt, 1, targetBlob, "a");
    try {
      spark.sql(
          "MERGE INTO "
              + fqTgt
              + " t USING "
              + fqSrc
              + " s ON t.id = s.id"
              + " WHEN MATCHED THEN UPDATE SET t.tag = 'm'");

      assertEquals("m", spark.sql("SELECT tag FROM " + fqTgt).first().getString(0));
      assertTargetBlobBytes(datasetUriOf(tgt), rowAddressesOf(fqTgt), new byte[][] {targetBlob});
    } finally {
      spark.sql("DROP TABLE IF EXISTS " + fqSrc);
      spark.sql("DROP TABLE IF EXISTS " + fqTgt);
    }
  }

  @Test
  public void testMergeMatchedUpdateCopiesNullBlobAsNull() throws Exception {
    String src = "v2_rl_null_src_" + System.currentTimeMillis();
    String tgt = "v2_rl_null_tgt_" + System.currentTimeMillis();
    String fqSrc = fq(src);
    String fqTgt = fq(tgt);
    byte[] targetBlob = deterministicBlob(161, 16);
    createV2BlobSource(fqSrc, row(1, null));
    createV2BlobTagTarget(fqTgt);
    insertTagRow(fqTgt, 1, targetBlob, "a");
    try {
      spark.sql(
          "MERGE INTO "
              + fqTgt
              + " t USING "
              + fqSrc
              + " s ON t.id = s.id"
              + " WHEN MATCHED THEN UPDATE SET t.data = s.data");
      Row desc =
          spark
              .sql(
                  "SELECT data.kind, data.position, data.size, data.blob_id, data.blob_uri FROM "
                      + fqTgt
                      + " WHERE id = 1")
              .first();
      // A null blob yields a null descriptor struct; before lance 9 a redundant rep/def validity
      // layer made it decode as a non-null zero-filled struct, silently dropping the null.
      for (int i = 0; i < 5; i++) {
        assertTrue(desc.isNullAt(i), "expected null blob descriptor field " + i + " to be null");
      }
    } finally {
      spark.sql("DROP TABLE IF EXISTS " + fqSrc);
      spark.sql("DROP TABLE IF EXISTS " + fqTgt);
    }
  }

  @Test
  public void testDeleteFromBlobV2TablePreservesRemainingBlobs() throws Exception {
    String tgt = "v2_rl_del_tgt_" + System.currentTimeMillis();
    String fqTgt = fq(tgt);
    byte[] blobA = deterministicBlob(162, 16);
    byte[] blobB = deterministicBlob(163, 16);
    createV2BlobTagTarget(fqTgt);
    insertTagRow(fqTgt, 1, blobA, "a");
    insertTagRow(fqTgt, 2, blobB, "b");
    try {
      spark.sql("DELETE FROM " + fqTgt + " WHERE id = 1");

      assertEquals(1, spark.sql("SELECT * FROM " + fqTgt).count());
      assertTargetBlobBytes(datasetUriOf(tgt), rowAddressesOf(fqTgt), new byte[][] {blobB});
    } finally {
      spark.sql("DROP TABLE IF EXISTS " + fqTgt);
    }
  }

  @Test
  public void testUpdateBlobWithBinaryLiteralFailsAtAnalysis() throws Exception {
    String tgt = "v2_rl_lit_tgt_" + System.currentTimeMillis();
    String fqTgt = fq(tgt);
    byte[] targetBlob = deterministicBlob(164, 16);
    createV2BlobTagTarget(fqTgt);
    insertTagRow(fqTgt, 1, targetBlob, "a");
    try {
      Exception ex =
          assertThrows(
              Exception.class,
              () -> spark.sql("UPDATE " + fqTgt + " SET data = X'00' WHERE id = 1"));
      assertTrue(
          ex.getMessage() != null && ex.getMessage().contains("Cannot safely cast"),
          "expected Spark's cast rejection, got: " + ex.getMessage());
      assertTargetBlobBytes(datasetUriOf(tgt), rowAddressesOf(fqTgt), new byte[][] {targetBlob});
    } finally {
      spark.sql("DROP TABLE IF EXISTS " + fqTgt);
    }
  }

  @Test
  public void testUpdateAndMergeOnPromotedFormat21BlobTable() throws Exception {
    String src = "v2_rl_prom_src_" + System.currentTimeMillis();
    String tgt = "v2_rl_prom_tgt_" + System.currentTimeMillis();
    String fqSrc = fq(src);
    String fqTgt = fq(tgt);
    byte[] blob1 = deterministicBlob(165, 16);
    byte[] blob2 = deterministicBlob(166, 16);
    byte[] blob2Updated = deterministicBlob(167, 16);
    byte[] blob3 = deterministicBlob(168, 16);
    createV2BlobSource(fqSrc, row(2, blob2Updated), row(3, blob3));
    spark.sql(
        "CREATE TABLE "
            + fqTgt
            + " (id INT NOT NULL, data BINARY, tag STRING) USING lance TBLPROPERTIES ("
            + "'data.lance.encoding' = 'blob', 'file_format_version' = '2.1')");
    try {
      insertTagRow(fqTgt, 1, blob1, "a");
      spark
          .sql("SELECT 2 AS id, " + hex(blob2) + " AS data, 'b' AS tag")
          .writeTo(fqTgt)
          .option("file_format_version", "2.2")
          .append();

      spark.sql("UPDATE " + fqTgt + " SET tag = 'z' WHERE id = 1");
      spark.sql(
          "MERGE INTO "
              + fqTgt
              + " t USING "
              + fqSrc
              + " s ON t.id = s.id"
              + " WHEN MATCHED THEN UPDATE SET t.data = s.data"
              + " WHEN NOT MATCHED THEN INSERT (id, data, tag) VALUES (s.id, s.data, 'm')");

      List<Row> rows = spark.sql("SELECT id, tag FROM " + fqTgt + " ORDER BY id").collectAsList();
      assertEquals(3, rows.size());
      assertEquals("z", rows.get(0).getString(1));
      assertEquals("b", rows.get(1).getString(1));
      assertEquals("m", rows.get(2).getString(1));
      assertTargetBlobBytes(
          datasetUriOf(tgt), rowAddressesOf(fqTgt), new byte[][] {blob1, blob2Updated, blob3});
    } finally {
      spark.sql("DROP TABLE IF EXISTS " + fqSrc);
      spark.sql("DROP TABLE IF EXISTS " + fqTgt);
    }
  }

  @Test
  public void testUpdateOnMultiFragmentStableRowIdTablePreservesCarriedForwardBlobs()
      throws Exception {
    String tgt = "v2_rl_srid_upd_tgt_" + System.currentTimeMillis();
    String fqTgt = fq(tgt);
    byte[] blobA = deterministicBlob(210, 32);
    byte[] blobB = deterministicBlob(211, 64);
    createV2BlobTagTarget(fqTgt, "'enable_stable_row_ids' = 'true'");
    try {
      // Each insert creates a separate fragment so id=2 has _rowid != _rowaddr.
      insertTagRow(fqTgt, 1, blobA, "a");
      insertTagRow(fqTgt, 2, blobB, "b");
      assertTrue(
          spark
                  .sql(
                      "SELECT COUNT(*) FROM "
                          + fqTgt
                          + " WHERE "
                          + LanceConstant.ROW_ID
                          + " != "
                          + LanceConstant.ROW_ADDRESS)
                  .first()
                  .getLong(0)
              > 0,
          "expected multi-fragment stable-row-ID target to have rows with _rowid != _rowaddr");

      spark.sql("UPDATE " + fqTgt + " SET tag = 'z' WHERE id = 2");

      List<Row> rows = spark.sql("SELECT id, tag FROM " + fqTgt + " ORDER BY id").collectAsList();
      assertEquals(2, rows.size());
      assertEquals("a", rows.get(0).getString(1));
      assertEquals("z", rows.get(1).getString(1));
      assertTargetBlobBytes(datasetUriOf(tgt), rowAddressesOf(fqTgt), new byte[][] {blobA, blobB});
    } finally {
      spark.sql("DROP TABLE IF EXISTS " + fqTgt);
    }
  }

  @Test
  public void testMergeFromMultiFragmentStableRowIdSourceCopiesBlobs() throws Exception {
    String src = "v2_rl_srid_merge_src_" + System.currentTimeMillis();
    String tgt = "v2_rl_srid_merge_tgt_" + System.currentTimeMillis();
    String fqSrc = fq(src);
    String fqTgt = fq(tgt);
    byte[] unusedBlob = deterministicBlob(220, 16);
    byte[] keptBlob = deterministicBlob(221, 32);
    byte[] oldBlob = deterministicBlob(222, 32);
    byte[] updatedBlob = deterministicBlob(223, 64);
    byte[] insertedBlob = deterministicBlob(224, 96);
    createV2BlobTable(fqSrc, "'enable_stable_row_ids' = 'true'");
    createV2BlobTagTarget(fqTgt, "'enable_stable_row_ids' = 'true'");
    try {
      // Put updated/inserted source rows in fragment 1 so _rowid != _rowaddr.
      spark
          .createDataFrame(Collections.singletonList(row(0, unusedBlob)), idDataBinarySchema())
          .coalesce(1)
          .writeTo(fqSrc)
          .append();
      spark
          .createDataFrame(
              Arrays.asList(row(2, updatedBlob), row(3, insertedBlob)), idDataBinarySchema())
          .coalesce(1)
          .writeTo(fqSrc)
          .append();
      assertTrue(
          spark
                  .sql(
                      "SELECT COUNT(*) FROM "
                          + fqSrc
                          + " WHERE "
                          + LanceConstant.ROW_ID
                          + " != "
                          + LanceConstant.ROW_ADDRESS)
                  .first()
                  .getLong(0)
              > 0,
          "expected multi-fragment stable-row-ID source to have rows with _rowid != _rowaddr");

      insertTagRow(fqTgt, 1, keptBlob, "a");
      insertTagRow(fqTgt, 2, oldBlob, "b");
      assertTrue(
          spark
                  .sql(
                      "SELECT COUNT(*) FROM "
                          + fqTgt
                          + " WHERE "
                          + LanceConstant.ROW_ID
                          + " != "
                          + LanceConstant.ROW_ADDRESS)
                  .first()
                  .getLong(0)
              > 0,
          "expected multi-fragment stable-row-ID target to have rows with _rowid != _rowaddr");

      spark.sql(
          "MERGE INTO "
              + fqTgt
              + " t USING "
              + fqSrc
              + " s ON t.id = s.id"
              + " WHEN MATCHED THEN UPDATE SET t.data = s.data, t.tag = 'u'"
              + " WHEN NOT MATCHED AND s.id = 3 THEN INSERT (id, data, tag) VALUES (s.id, s.data, 'n')");

      List<Row> rows = spark.sql("SELECT id, tag FROM " + fqTgt + " ORDER BY id").collectAsList();
      assertEquals(3, rows.size());
      assertEquals("a", rows.get(0).getString(1));
      assertEquals("u", rows.get(1).getString(1));
      assertEquals("n", rows.get(2).getString(1));
      assertTargetBlobBytes(
          datasetUriOf(tgt),
          rowAddressesOf(fqTgt),
          new byte[][] {keptBlob, updatedBlob, insertedBlob});
    } finally {
      spark.sql("DROP TABLE IF EXISTS " + fqSrc);
      spark.sql("DROP TABLE IF EXISTS " + fqTgt);
    }
  }

  private static String hex(byte[] bytes) {
    StringBuilder sb = new StringBuilder("X'");
    for (byte b : bytes) {
      sb.append(String.format("%02X", b));
    }
    return sb.append("'").toString();
  }

  private void insertTagRow(String fqTable, int id, byte[] blob, String tag) {
    String blobLiteral = blob == null ? "CAST(NULL AS BINARY)" : hex(blob);
    spark.sql(
        "INSERT INTO " + fqTable + " VALUES (" + id + ", " + blobLiteral + ", '" + tag + "')");
  }
}
