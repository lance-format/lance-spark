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
package org.lance.spark.search

import org.apache.arrow.memory.RootAllocator
import org.apache.arrow.vector.{Float4Vector, IntVector, UInt8Vector, VectorSchemaRoot}
import org.apache.arrow.vector.complex.FixedSizeListVector
import org.apache.arrow.vector.types.FloatingPointPrecision
import org.apache.arrow.vector.types.pojo.{ArrowType, Field, FieldType, Schema}
import org.apache.spark.sql.SparkSession
import org.junit.jupiter.api.Assertions.{assertEquals, assertThrows, assertTrue}
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import org.lance.Dataset
import org.lance.index.DistanceType
import org.lance.ipc.ScanOptions
import org.lance.spark.{LanceRef, LanceSparkReadOptions}
import org.lance.spark.utils.Utils
import org.lance.spark.write.SingleBatchArrowReader

import java.nio.file.Path
import java.util.{Arrays, Collections}

class LanceFragmentRefinementTest {
  @Test
  def matchesUnpartitionedRefinement(@TempDir root: Path): Unit = {
    val uri = root.resolve("refinement.lance").toString
    writeFixture(uri)
    val spark = SparkSession.builder()
      .master("local[2]")
      .appName("lance-fragment-refinement-test")
      .config("spark.ui.enabled", "false")
      .config("spark.sql.codegen.fallback", "false")
      .config("spark.sql.shuffle.partitions", "3")
      .getOrCreate()
    try {
      import spark.implicits._
      val latest = LanceSparkReadOptions.from(uri)
      val dataset = Utils.openDatasetBuilder(latest).build()
      val shared =
        try {
          assertTrue(dataset.hasStableRowIds())
          assertEquals(3, dataset.getFragments.size())
          val rowIds = stableRowIds(dataset)
          Seq(0, 2, 3, 5, 6, 8, 2).map(rowIds(_))
        } finally {
          dataset.close()
        }
      val candidates = Seq(
        (1L, Seq(2.5f, 2.5f), shared),
        (2L, Seq(6.1f, 6.1f), shared),
        (3L, Seq(0f, 0f), Seq.empty[Long]))
        .toDF("queryId", "vector", "candidateRowIds").repartition(2)
      val k = 3
      val metric = DistanceType.L2
      assertThrows(
        classOf[IllegalArgumentException],
        () =>
          LanceFragmentRefinement.refine(candidates, latest, "vector", metric, k, 3))
      val reference = Utils.openDatasetBuilder(latest).build()
      val (options, expected) =
        try {
          val readOptions = latest.withRef(LanceRef.ofMain(reference.getVersion.getId))
          val queryVectors = Array(Array(2.5f, 2.5f), Array(6.1f, 6.1f))
          val result = reference.refineVectorCandidates(
            "vector",
            metric,
            queryVectors,
            Array(shared.toArray, shared.toArray),
            k)
          (readOptions, result)
        } finally {
          reference.close()
        }
      assertThrows(
        classOf[IllegalArgumentException],
        () =>
          LanceFragmentRefinement.refine(candidates, options, "vector", DistanceType.Hamming, k, 3))
      val actual = LanceFragmentRefinement.refine(candidates, options, "vector", metric, k, 3)
        .orderBy("queryId", "rank").collect()
      assertEquals(2 * k, actual.length)
      for (query <- expected.indices; offset <- 0 until k) {
        val hit = actual(query * k + offset)
        assertEquals(query.toLong + 1, hit.getLong(0))
        assertEquals(expected(query)(offset).getRowId, hit.getLong(1))
        assertEquals(expected(query)(offset).getDistance, hit.getFloat(2))
        assertEquals(offset + 1, hit.getInt(3))
      }
    } finally {
      spark.stop()
    }
  }

  private def writeFixture(uri: String): Unit = {
    val schema = new Schema(Arrays.asList(
      Field.notNullable("id", new ArrowType.Int(32, true)),
      new Field(
        "vector",
        FieldType.notNullable(new ArrowType.FixedSizeList(2)),
        Collections.singletonList(
          Field.notNullable("item", new ArrowType.FloatingPoint(FloatingPointPrecision.SINGLE))))))
    val allocator = new RootAllocator()
    val root = VectorSchemaRoot.create(schema, allocator)
    val reader = new SingleBatchArrowReader(allocator, root)
    try {
      root.allocateNew()
      val ids = root.getVector("id").asInstanceOf[IntVector]
      val vectors = root.getVector("vector").asInstanceOf[FixedSizeListVector]
      val values = vectors.getDataVector.asInstanceOf[Float4Vector]
      for (index <- 0 until 9) {
        ids.setSafe(index, index)
        vectors.setNotNull(index)
        values.setSafe(2 * index, index.toFloat)
        values.setSafe(2 * index + 1, index.toFloat)
      }
      root.setRowCount(9)
      Dataset.write().allocator(allocator).reader(reader).uri(uri)
        .maxRowsPerFile(3).maxRowsPerGroup(3).enableStableRowIds(true).execute().close()
    } finally {
      reader.close()
      root.close()
      allocator.close()
    }
  }

  private def stableRowIds(dataset: Dataset): Seq[Long] = {
    val scanner =
      dataset.newScan(new ScanOptions.Builder().withRowId(true).withRowAddress(true).build())
    val reader = scanner.scanBatches()
    val rows = Vector.newBuilder[(Int, Long, Long)]
    try {
      while (reader.loadNextBatch()) {
        val root = reader.getVectorSchemaRoot
        val ids = root.getVector("id").asInstanceOf[IntVector]
        val rowIds = root.getVector("_rowid").asInstanceOf[UInt8Vector]
        val addresses = root.getVector("_rowaddr").asInstanceOf[UInt8Vector]
        for (index <- 0 until root.getRowCount) {
          rows += ((ids.get(index), rowIds.get(index), addresses.get(index)))
        }
      }
      val sorted = rows.result().sortBy(_._1)
      assertEquals(9, sorted.length)
      assertTrue(sorted.exists { case (_, id, address) => id != address })
      sorted.map(_._2)
    } finally {
      reader.close()
      scanner.close()
    }
  }
}
