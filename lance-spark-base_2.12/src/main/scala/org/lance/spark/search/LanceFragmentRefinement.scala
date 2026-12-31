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

import org.apache.spark.{HashPartitioner, TaskContext}
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.types.{ArrayType, FloatType, LongType}
import org.lance.Dataset
import org.lance.index.DistanceType
import org.lance.spark.LanceSparkReadOptions
import org.lance.spark.join.FragmentAwareJoinUtils
import org.lance.spark.utils.Utils

import java.lang.{Float => JavaFloat, Long => JavaLong}

import scala.collection.JavaConverters._
import scala.collection.mutable.ArrayBuffer

/** Batch exact refinement for candidate rows from the same Lance snapshot. */
object LanceFragmentRefinement extends Serializable {
  // Estimate the projected vector bytes conservatively by counting repeated IDs too.
  private val MaxProjectedBytes = 32L * 1024 * 1024
  private val MaxQueriesPerRead = 512

  private case class FragmentWork(
      inputId: Long,
      queryId: Long,
      vector: Array[Float],
      rowIds: Array[Long]) {
    def projectedBytes: Long = rowIds.length.toLong * (8L + 4L * vector.length)
    def maxRows: Int = Math.max(1L, MaxProjectedBytes / (8L + 4L * vector.length)).toInt
  }

  private case class Scored(rowId: Long, distance: Float)

  /**
   * Re-score candidates in bounded native batches within each input partition, without a shuffle.
   *
   * Input requires `queryId: long`, `vector: array<float>` and `candidateRowIds: array<long>`.
   * Each input row represents one search and should have a unique `queryId`. The row IDs are
   * logical Lance row IDs from the version in `readOptions`. Output contains `queryId`,
   * `rowId`, `distance` and one-based `rank`.
   * Share the same read version and distance metric as the candidate search.
   *
   * {{{
   * val hits = LanceFragmentRefinement.refine(
   *   candidates, readOptions, "embedding", DistanceType.L2, k = 10)
   * }}}
   */
  def refine(
      candidates: DataFrame,
      readOptions: LanceSparkReadOptions,
      column: String,
      metric: DistanceType,
      k: Int): DataFrame =
    run(candidates, readOptions, column, metric, k, None)

  /**
   * Route candidates to fragment owners across input partitions, then merge their top-k results.
   * This adds two shuffles and can improve read sharing for candidates spread across many tasks.
   */
  def refine(
      candidates: DataFrame,
      readOptions: LanceSparkReadOptions,
      column: String,
      metric: DistanceType,
      k: Int,
      numPartitions: Int): DataFrame = {
    require(numPartitions > 0, s"numPartitions must be positive, got $numPartitions")
    run(candidates, readOptions, column, metric, k, Some(new HashPartitioner(numPartitions)))
  }

  private def run(
      candidates: DataFrame,
      readOptions: LanceSparkReadOptions,
      column: String,
      metric: DistanceType,
      k: Int,
      owners: Option[HashPartitioner]): DataFrame = {
    require(k > 0, s"k must be positive, got $k")
    require(column != null && column.nonEmpty, "column must be a non-empty vector column name")
    require(
      metric == DistanceType.L2 || metric == DistanceType.Cosine || metric == DistanceType.Dot,
      "metric must be L2, Cosine or Dot")
    require(
      readOptions.getNamespace == null && readOptions.getTableId == null,
      "fragment refinement requires direct dataset read options")
    val ref = readOptions.getRef
    require(
      ref != null && !ref.isTag && ref.getVersionNumber.isPresent,
      "fragment refinement requires the dataset version used to select the candidates")

    val input = candidates.select("queryId", "vector", "candidateRowIds")
    val expectedTypes = Seq(LongType, ArrayType(FloatType), ArrayType(LongType))
    require(
      input.schema.fields.map(_.dataType).zip(expectedTypes).forall {
        case (ArrayType(actual, _), ArrayType(expected, _)) => actual == expected
        case (actual, expected) => actual == expected
      },
      "expected queryId: long, vector: array<float> and candidateRowIds: array<long>")

    val queries = input.rdd.zipWithUniqueId().map { case (row, inputId) =>
      decode(row, inputId)
    }.filter(_.rowIds.nonEmpty)
    val grouped = owners match {
      // A single group per input partition lets Lance fetch shared IDs across queries in one take.
      case None => queries.map(query => 0 -> query)
      case Some(partitioner) =>
        route(queries, readOptions).repartitionAndSortWithinPartitions(partitioner)
    }
    val partial = grouped.mapPartitions { rows =>
      val pending = rows.buffered
      if (!pending.hasNext) Iterator.empty
      else {
        val dataset = openForTask(readOptions)
        Iterator.continually(()).takeWhile(_ => pending.hasNext).flatMap { _ =>
          val fragment = pending.head._1
          val batch = new ArrayBuffer[FragmentWork]()
          var bytes = 0L
          while (pending.hasNext && pending.head._1 == fragment &&
            batch.size < MaxQueriesPerRead &&
            bytes + pending.head._2.projectedBytes <= MaxProjectedBytes) {
            val work = pending.next()._2
            batch += work
            bytes += work.projectedBytes
          }
          // Split an oversized query before reading and merge its results in this task.
          if (batch.isEmpty) {
            val query = pending.next()._2
            val hits = query.rowIds.distinct.grouped(query.maxRows).map { ids =>
              val result = dataset.refineVectorCandidates(
                column,
                metric,
                Array(query.vector),
                Array(ids),
                k)
              result.head.map(hit => Scored(hit.getRowId, hit.getDistance))
            }.reduce((left, right) => mergeTopK(left, right, k))
            Iterator.single((query.inputId, (query.queryId, hits)))
          } else {
            val results = dataset.refineVectorCandidates(
              column,
              metric,
              batch.iterator.map(_.vector).toArray,
              batch.iterator.map(_.rowIds).toArray,
              k)
            batch.iterator.zip(results.iterator).map { case (work, hits) =>
              (work.inputId, (work.queryId, hits.map(hit => Scored(hit.getRowId, hit.getDistance))))
            }
          }
        }
      }
    }

    val ranked = owners match {
      case None => partial
      case Some(partitioner) =>
        partial.reduceByKey(
          partitioner,
          (left, right) => (left._1, mergeTopK(left._2, right._2, k)))
    }
    val hits = ranked.values
      .flatMap { case (queryId, hits) =>
        hits.iterator.zipWithIndex.map { case (hit, offset) =>
          (queryId, hit.rowId, hit.distance, offset + 1)
        }
      }
    val spark = candidates.sparkSession
    import spark.implicits._
    spark.createDataset(hits).toDF("queryId", "rowId", "distance", "rank")
  }

  private def decode(row: Row, inputId: Long): FragmentWork = {
    require(!row.anyNull, "queryId, vector and candidateRowIds must be non-null")
    val queryId = row.getLong(0)
    val vector = row.getSeq[JavaFloat](1).iterator.map { value =>
      require(value != null, s"query $queryId has a null vector element")
      value.floatValue()
    }.toArray
    require(vector.nonEmpty, s"query $queryId has an empty vector")
    val ids = row.getSeq[JavaLong](2).iterator.map { id =>
      require(id != null, s"query $queryId has a null candidate row ID")
      id.longValue()
    }.toArray
    FragmentWork(inputId, queryId, vector, ids)
  }

  private def route(
      queries: RDD[FragmentWork],
      options: LanceSparkReadOptions): RDD[(Int, FragmentWork)] =
    queries.mapPartitions { rows =>
      if (!rows.hasNext) Iterator.empty
      else {
        val dataset = openForTask(options)
        val stableRowIds = dataset.hasStableRowIds()
        rows.flatMap { query =>
          // Physical IDs are already addresses. Only stable IDs require an extra lookup.
          val ids = query.rowIds.distinct
          val addresses =
            if (stableRowIds)
              // JNI looks up each position by index.
              dataset.getRowAddresses(ids.iterator.map(JavaLong.valueOf).toIndexedSeq.asJava)
                .iterator().asScala.map(address =>
                  if (address == null) -1L else address.longValue())
            else ids.iterator
          ids.iterator.zip(addresses)
            .collect {
              case (id, address) if address != -1L =>
                (FragmentAwareJoinUtils.extractFragmentId(address), id)
            }
            .toVector.groupBy(_._1).iterator.flatMap { case (fragment, entries) =>
              entries.iterator.map(_._2).grouped(query.maxRows).map { chunk =>
                fragment -> query.copy(rowIds = chunk.toArray)
              }
            }
        }
      }
    }

  private def openForTask(options: LanceSparkReadOptions): Dataset = {
    val dataset = Utils.openDatasetBuilder(options).build()
    TaskContext.get().addTaskCompletionListener[Unit](_ => dataset.close())
    dataset
  }

  private def mergeTopK(left: Array[Scored], right: Array[Scored], k: Int): Array[Scored] = {
    val hits = new Array[Scored](Math.min(k.toLong, left.length.toLong + right.length).toInt)
    var i = 0
    var j = 0
    for (offset <- hits.indices) {
      if (j == right.length || (i < left.length && compare(left(i), right(j)) <= 0)) {
        hits(offset) = left(i)
        i += 1
      } else {
        hits(offset) = right(j)
        j += 1
      }
    }
    hits
  }

  private def compare(left: Scored, right: Scored): Int = {
    val distanceOrder = JavaFloat.compare(left.distance, right.distance)
    if (distanceOrder == 0) JavaLong.compareUnsigned(left.rowId, right.rowId)
    else distanceOrder
  }
}
