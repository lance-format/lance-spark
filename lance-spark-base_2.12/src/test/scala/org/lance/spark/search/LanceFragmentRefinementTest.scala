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
import org.apache.spark.sql.{Row, SparkSession}
import org.junit.jupiter.api.Assertions.{assertEquals, assertThrows}
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import org.lance.Dataset
import org.lance.index.DistanceType
import org.lance.ipc.ScanOptions
import org.lance.spark.{LanceRef, LanceSparkReadOptions}
import org.lance.spark.utils.Utils
import org.lance.spark.write.SingleBatchArrowReader

import java.nio.file.Path
import java.util.{Arrays, Collections}

class LanceFragmentRefinementTest {
  @ParameterizedTest
  @ValueSource(booleans = Array(true, false))
  def matchesUnpartitionedRefinement(stable: Boolean, @TempDir root: Path): Unit = {
    val uri = root.resolve("refinement.lance").toString
    writeFixture(uri, stable, Seq.tabulate(9)(i => Array(i.toFloat, 1f)), rowsPerFile = 3)
    val spark = newSession()
    try {
      import spark.implicits._
      val latest = LanceSparkReadOptions.from(uri)
      val dataset = Utils.openDatasetBuilder(latest).build()
      val shared =
        try {
          assertEquals(stable, dataset.hasStableRowIds())
          assertEquals(3, dataset.getFragments.size())
          val rowIds = readRowIds(dataset, stable)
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
      val reference = Utils.openDatasetBuilder(latest).build()
      try {
        val options = latest.withRef(LanceRef.ofMain(reference.getVersion.getId))
        assertThrows(
          classOf[IllegalArgumentException],
          () =>
            LanceFragmentRefinement.refine(candidates, latest, "vector", DistanceType.L2, k, 3))
        assertThrows(
          classOf[IllegalArgumentException],
          () =>
            LanceFragmentRefinement.refine(
              candidates,
              options,
              "vector",
              DistanceType.Hamming,
              k,
              3))
        assertThrows(
          classOf[IllegalArgumentException],
          () =>
            LanceFragmentRefinement.refine(candidates, options, "vector", DistanceType.L2, 0, 3))

        assertThrows(
          classOf[IllegalArgumentException],
          () => LanceFragmentRefinement.refine(candidates, latest, "vector", DistanceType.L2, k))
        assertThrows(
          classOf[IllegalArgumentException],
          () =>
            LanceFragmentRefinement.refine(candidates, options, "vector", DistanceType.L2, k, 0))

        // Move the table head past the version that supplied the candidates.
        val writer = Utils.openDatasetBuilder(latest).build()
        try writer.delete("id = 2")
        finally writer.close()
        val queryVectors = Array(Array(2.5f, 2.5f), Array(6.1f, 6.1f))
        for (metric <- Seq(DistanceType.L2, DistanceType.Cosine, DistanceType.Dot)) {
          val expected = reference.refineVectorCandidates(
            "vector",
            metric,
            queryVectors,
            Array(shared.toArray, shared.toArray),
            k)
          val actual = LanceFragmentRefinement.refine(candidates, options, "vector", metric, k, 3)
            .orderBy("queryId", "rank").collect()
          val local = LanceFragmentRefinement.refine(candidates, options, "vector", metric, k)
          assertEquals(candidates.rdd.getNumPartitions, local.rdd.getNumPartitions)
          assertEquals(actual.toList, local.orderBy("queryId", "rank").collect().toList)
          assertEquals(2 * k, actual.length)
          for (query <- expected.indices; offset <- 0 until k) {
            val hit = actual(query * k + offset)
            assertEquals(query.toLong + 1, hit.getLong(0))
            assertEquals(expected(query)(offset).getRowId, hit.getLong(1))
            assertEquals(expected(query)(offset).getDistance, hit.getFloat(2))
            assertEquals(offset + 1, hit.getInt(3))
          }
        }
        // Cross a full native batch boundary and read the final partial batch in the same task.
        val repeated = (0 until 513).map(i => (i.toLong, Seq(0f, 0f), shared))
          .toDF("queryId", "vector", "candidateRowIds").coalesce(1)
        val matches =
          LanceFragmentRefinement.refine(repeated, options, "vector", DistanceType.L2, 1)
            .collect()
        assertEquals((0L until 513L).toSet, matches.iterator.map(_.getLong(0)).toSet)
        assertEquals(Set(shared.head), matches.iterator.map(_.getLong(1)).toSet)
      } finally {
        reference.close()
      }
    } finally {
      spark.stop()
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = Array(true, false))
  def skipsNonFiniteDistancesBeforeTopK(stable: Boolean, @TempDir root: Path): Unit = {
    val spark = newSession()
    try {
      val tiny = Array(1e-30f, 1e-30f)
      val exact = Array(1f, 0f)
      val uri = root.resolve("finite.lance").toString
      writeFixture(uri, stable, Seq(tiny, Array(Float.MaxValue, 0f), exact), rowsPerFile = 2)
      // Cosine norm underflow must not displace the exact match at k=1. Squared L2
      // overflow must not fill a spare slot at k=2. Neither expectation uses native scores.
      checkBoth(spark, uri, stable, Seq(0, 2), exact, DistanceType.Cosine, 1, Seq(2 -> 0f))
      checkBoth(spark, uri, stable, Seq(1, 2), exact, DistanceType.L2, 2, Seq(2 -> 0f))

      // 2,048 distinct IDs in one fragment exceed 32 MiB by the projected row ID bytes.
      // The exact match is alone in the second chunk. The runner-up is in the first.
      val wideUri = root.resolve("oversized.lance").toString
      val query = exact.padTo(4096, 0f)
      val opposite = Array(-1f, 0f).padTo(4096, 0f)
      val rows = Seq(tiny.padTo(4096, 0f), Array(0f, 1f).padTo(4096, 0f)) ++
        Seq.fill(2045)(opposite) :+ query
      writeFixture(wideUri, stable, rows, rowsPerFile = rows.size)
      checkBoth(
        spark,
        wideUri,
        stable,
        rows.indices,
        query,
        DistanceType.Cosine,
        2,
        Seq(2047 -> 0f, 1 -> 1f))
    } finally {
      spark.stop()
    }
  }

  private def checkBoth(
      spark: SparkSession,
      uri: String,
      stable: Boolean,
      indices: Seq[Int],
      query: Array[Float],
      metric: DistanceType,
      k: Int,
      expected: Seq[(Int, Float)]): Unit = {
    import spark.implicits._
    val latest = LanceSparkReadOptions.from(uri)
    val dataset = Utils.openDatasetBuilder(latest).build()
    try {
      val options = latest.withRef(LanceRef.ofMain(dataset.getVersion.getId))
      val ids = readRowIds(dataset, stable)
      val candidates = Seq((1L, query.toSeq, indices.map(ids(_))))
        .toDF("queryId", "vector", "candidateRowIds")
      val hits = expected.zipWithIndex.map { case ((index, distance), rank) =>
        Row(1L, ids(index), distance, rank + 1)
      }
      val local = LanceFragmentRefinement.refine(candidates, options, "vector", metric, k)
      val routed = LanceFragmentRefinement.refine(candidates, options, "vector", metric, k, 2)
      for (result <- Seq(local, routed)) {
        assertEquals(hits, result.collect().sortBy(_.getInt(3)).toSeq)
      }
    } finally {
      dataset.close()
    }
  }

  private def newSession(): SparkSession =
    SparkSession.builder()
      .master("local[2]")
      .appName("lance-fragment-refinement-test")
      .config("spark.ui.enabled", "false")
      .config("spark.sql.codegen.fallback", "false")
      .config("spark.sql.shuffle.partitions", "3")
      .getOrCreate()

  private def writeFixture(
      uri: String,
      stable: Boolean,
      rows: Seq[Array[Float]],
      rowsPerFile: Int): Unit = {
    val dim = rows.head.length
    val schema = new Schema(Arrays.asList(
      Field.notNullable("id", new ArrowType.Int(32, true)),
      new Field(
        "vector",
        FieldType.notNullable(new ArrowType.FixedSizeList(dim)),
        Collections.singletonList(
          Field.notNullable("item", new ArrowType.FloatingPoint(FloatingPointPrecision.SINGLE))))))
    val allocator = new RootAllocator()
    val root = VectorSchemaRoot.create(schema, allocator)
    val reader = new SingleBatchArrowReader(allocator, root)
    try {
      val ids = root.getVector("id").asInstanceOf[IntVector]
      val vectors = root.getVector("vector").asInstanceOf[FixedSizeListVector]
      val values = vectors.getDataVector.asInstanceOf[Float4Vector]
      vectors.setInitialCapacity(rows.size)
      root.allocateNew()
      for (index <- rows.indices) {
        ids.setSafe(index, index)
        vectors.setNotNull(index)
        val vector = rows(index)
        for (j <- vector.indices) values.setSafe(dim * index + j, vector(j))
      }
      root.setRowCount(rows.size)
      Dataset.write().allocator(allocator).reader(reader).uri(uri)
        .maxRowsPerFile(rowsPerFile).maxRowsPerGroup(rowsPerFile)
        .enableStableRowIds(stable).execute().close()
    } finally {
      reader.close()
      root.close()
      allocator.close()
    }
  }

  private def readRowIds(dataset: Dataset, stable: Boolean): Seq[Long] = {
    val scanner = dataset.newScan(new ScanOptions.Builder()
      .columns(Collections.singletonList("id")).withRowId(true).withRowAddress(true).build())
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
      assertEquals(dataset.countRows(), sorted.length.toLong)
      assertEquals(stable, dataset.hasStableRowIds())
      if (dataset.getFragments.size() > 1) {
        assertEquals(stable, sorted.exists { case (_, id, address) => id != address })
      }
      sorted.map(_._2)
    } finally {
      reader.close()
      scanner.close()
    }
  }
}
