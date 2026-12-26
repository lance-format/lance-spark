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
package org.apache.spark.sql.execution.datasources.v2

import org.apache.spark.SparkContext
import org.apache.spark.sql.util.LanceSerializeUtil.{decode, encode}
import org.apache.spark.util.Utils.tryWithSafeFinally
import org.lance.Dataset
import org.lance.index.{IndexType, OptimizeOptions}
import org.lance.index.optimize.{IndexSegmentResult, OptimizeIndexMerge, OptimizeIndexTask, OptimizeIndices}
import org.lance.operation.CreateIndex
import org.lance.spark.LanceSparkReadOptions
import org.lance.spark.internal.ExecutorNamespace
import org.lance.spark.utils.Utils

import java.util.Collections

import scala.collection.JavaConverters._

/** Append vector segments with the trained model of the existing index. */
private[v2] object VectorIndexRefresh {
  // Manifest metadata can identify the vector family without its concrete IVF variant.
  def supports(indexType: IndexType): Boolean = indexType match {
    case IndexType.VECTOR | IndexType.IVF_FLAT | IndexType.IVF_SQ | IndexType.IVF_PQ |
        IndexType.IVF_RQ | IndexType.IVF_HNSW_FLAT | IndexType.IVF_HNSW_PQ |
        IndexType.IVF_HNSW_SQ | IndexType.IVF_HNSW_RQ => true
    case _ => false
  }

  def run(
      sc: SparkContext,
      dataset: Dataset,
      refresh: RefreshPlan,
      namespaceImpl: Option[String],
      namespaceProperties: Option[Map[String, String]],
      initialStorageOptions: Option[Map[String, String]]): (Long, Long) = {
    val name = refresh.resolvedName
    val uncovered = refresh.unindexedFragments
    val rows = uncovered.foldLeft(0L)((sum, f) => Math.addExact(sum, f.numRows))
    val parallelism = math.min(uncovered.size, sc.defaultParallelism)
    // A row bound enables native splitting. Leave each fragment intact, even if it exceeds it.
    val options = OptimizeOptions.builder()
      .indexNames(Collections.singletonList(name))
      .numIndicesToMerge(0)
      .retrain(false)
      .maxRowsPerSegment(1L + (math.max(1L, rows) - 1L) / parallelism)
      .build()
    val plan = OptimizeIndices.plan(dataset, options)
    val tasks = plan.getTasks.asScala.toList
    val merges = plan.getMerges.asScala.toList

    // Lance allows partial optimization. REFRESH promises every uncovered fragment, exactly once.
    val planned = tasks.flatMap(_.getFragments.asScala)
    val groups = tasks.groupBy(_.getGroup)
    if (!tasks.forall(_.getIndexName == name) || planned.size != uncovered.size ||
      planned.toSet != uncovered.iterator.map(_.fragmentId).toSet ||
      merges.size != groups.size || merges.map(_.getGroup).toSet != groups.keySet) {
      throw new IllegalStateException(s"Incomplete vector refresh plan for index '$name'")
    }

    // With a segment bound and no smaller task bound each merge has a single build. Run both
    // on the same executor to avoid a second Spark job and shipping intermediate segments.
    val work = merges.map(merge => (merge, groups(merge.getGroup)))
    val encoded = encode(refresh.buildReadOptions)
    val results = sc.parallelize(work, work.size).map { case (merge, builds) =>
      val readOptions = decode[LanceSparkReadOptions](encoded)
      val namespace = ExecutorNamespace.acquire(
        readOptions,
        if (readOptions.getTableId == null) null else namespaceImpl.orNull,
        namespaceProperties.map(_.asJava).orNull)
      tryWithSafeFinally {
        val worker = Utils.openDatasetBuilder(readOptions)
          .initialStorageOptions(initialStorageOptions.map(_.asJava).orNull)
          .build()
        tryWithSafeFinally {
          execute(worker, builds, merge)
        } {
          worker.close()
        }
      } {
        namespace.close()
      }
    }.collect()

    OptimizeIndices.commit(dataset, results.toList.asJava, options)
    committedCounts(dataset, name)
  }

  private def execute(
      dataset: Dataset,
      builds: List[OptimizeIndexTask],
      merge: OptimizeIndexMerge): IndexSegmentResult = {
    val inputs = builds.map { task =>
      task.execute(dataset).orElseThrow(() =>
        new IllegalStateException(s"No result for vector refresh task $task"))
    }
    merge.execute(dataset, inputs.asJava).orElseThrow(() =>
      new IllegalStateException(s"No result for vector refresh merge $merge"))
  }

  private def committedCounts(dataset: Dataset, name: String): (Long, Long) = {
    val transaction = dataset.readTransaction().orElseThrow(() =>
      new IllegalStateException(s"Missing transaction after refreshing vector index '$name'"))
    try {
      transaction.operation() match {
        case op: CreateIndex =>
          val added = op.getNewIndices.asScala.toList.filter(_.name() == name)
          val committed = dataset.getIndexes.asScala.toList.filter(_.name() == name)
          val coverage = IndexUtils.establishedCoverage(
            added,
            committed,
            IndexUtils.liveFragmentIds(dataset),
            name)
          (coverage.size.toLong, added.size.toLong)
        case other =>
          throw new IllegalStateException(
            s"Unexpected transaction ${other.name()} after refreshing vector index '$name'")
      }
    } finally {
      transaction.close()
    }
  }
}
