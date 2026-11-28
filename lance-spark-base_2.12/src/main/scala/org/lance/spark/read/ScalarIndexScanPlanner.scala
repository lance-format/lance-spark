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
package org.lance.spark.read

import org.apache.spark.sql.connector.expressions.filter.Predicate
import org.lance.Dataset
import org.lance.index.{Index, IndexType}
import org.lance.schema.LanceSchema
import org.lance.spark.LanceSparkReadOptions
import org.lance.spark.utils.{FieldPathUtils, Optional => LanceOptional}

import java.io.Serializable
import java.util.{ArrayList => JArrayList, Arrays => JArrays, Collections, HashSet => JHashSet, IdentityHashMap, List => JList, Locale, Set => JSet}

import scala.collection.JavaConverters._

@SerialVersionUID(1L)
final class ScalarIndexSegmentCoverage(
    val columns: JSet[String],
    val coveredFragments: JSet[Integer],
    val isZonemap: Boolean)
  extends Serializable

object ScalarIndexScanPlanner {

  def isScalarFilterIndexType(indexType: IndexType): Boolean = {
    indexType match {
      case IndexType.SCALAR | IndexType.BTREE | IndexType.BITMAP | IndexType.LABEL_LIST |
          IndexType.INVERTED | IndexType.NGRAM | IndexType.BLOOM_FILTER | IndexType.ZONEMAP =>
        true
      case _ => false
    }
  }

  /**
   * Extracts lightweight scalar-index segment coverage metadata from the already-opened dataset
   * manifest without opening any index files.
   */
  def extractSegments(
      dataset: Dataset,
      lanceSchema: LanceSchema,
      liveFragmentIds: JSet[Integer]): JList[ScalarIndexSegmentCoverage] = {
    if (dataset == null || lanceSchema == null || liveFragmentIds == null || liveFragmentIds.isEmpty) {
      return Collections.emptyList()
    }
    val indexes: JList[Index] = dataset.getIndexes
    if (indexes == null || indexes.isEmpty) {
      return Collections.emptyList()
    }

    val result = new JArrayList[ScalarIndexSegmentCoverage]()
    val iter = indexes.iterator()
    while (iter.hasNext) {
      val index = iter.next()
      val indexType = index.indexType()
      val fieldIds = index.fields()
      if (isScalarFilterIndexType(indexType) && fieldIds != null && !fieldIds.isEmpty) {
        val cols = new JHashSet[String]()
        val fieldIter = fieldIds.iterator()
        while (fieldIter.hasNext) {
          val fieldId = fieldIter.next()
          if (fieldId != null) {
            val path = FieldPathUtils.pathByFieldId(lanceSchema, fieldId.intValue())
            if (path != null && path.nonEmpty) {
              cols.add(path.toLowerCase(Locale.ROOT))
            }
          }
        }
        if (!cols.isEmpty) {
          val covered = new JHashSet[Integer]()
          val fragOpt = index.fragments()
          if (fragOpt != null && fragOpt.isPresent) {
            val fragIter = fragOpt.get().iterator()
            while (fragIter.hasNext) {
              val fragId = fragIter.next()
              if (liveFragmentIds.contains(fragId)) {
                covered.add(fragId)
              }
            }
          } else {
            covered.addAll(liveFragmentIds)
          }
          if (!covered.isEmpty) {
            result.add(
              new ScalarIndexSegmentCoverage(
                Collections.unmodifiableSet(cols),
                Collections.unmodifiableSet(covered),
                indexType == IndexType.ZONEMAP))
          }
        }
      }
    }
    Collections.unmodifiableList(result)
  }

  /**
   * Computes per-partition `useScalarIndex` flags for `splits`.
   *
   * <p>When `segments` is `null` (legacy `LanceScan` constructors without manifest index metadata),
   * falls back to `readOptions.isUseScalarIndex()` when a filter is present.
   */
  def planPartitionUseScalarIndex(
      readOptions: LanceSparkReadOptions,
      effectiveWhereCondition: LanceOptional[String],
      effectivePredicates: Array[Predicate],
      countFilterColumn: String,
      segments: JList[ScalarIndexSegmentCoverage],
      splits: JList[LanceSplit]): Array[Boolean] = {
    val numSplits = if (splits == null) 0 else splits.size()
    if (numSplits == 0) {
      return Array.emptyBooleanArray
    }
    if (readOptions == null
      || !readOptions.isUseScalarIndex
      || effectiveWhereCondition == null
      || !effectiveWhereCondition.isPresent) {
      return Array.fill(numSplits)(false)
    }
    if (segments == null) {
      return Array.fill(numSplits)(true)
    }
    if (segments.isEmpty) {
      return Array.fill(numSplits)(false)
    }

    val referencedColumns = collectReferencedColumns(effectivePredicates, countFilterColumn)
    if (referencedColumns.isEmpty) {
      return Array.fill(numSplits)(false)
    }

    val relevantSegments = segments.asScala.filter { seg =>
      seg.columns.asScala.exists(referencedColumns.contains)
    }
    if (relevantSegments.isEmpty) {
      return Array.fill(numSplits)(false)
    }

    val maxSegFragments = readOptions.getScalarIndexMaxSegmentFragments
    val wideFanoutSegments =
      Collections.newSetFromMap(new IdentityHashMap[
        ScalarIndexSegmentCoverage,
        java.lang.Boolean]())
    if (maxSegFragments > 0) {
      relevantSegments.foreach { seg =>
        if (seg.coveredFragments.size() > maxSegFragments) {
          var touchedSplits = 0
          var idx = 0
          while (idx < numSplits && touchedSplits <= maxSegFragments) {
            if (intersects(splits.get(idx), seg.coveredFragments)) {
              touchedSplits += 1
            }
            idx += 1
          }
          if (touchedSplits > maxSegFragments) {
            wideFanoutSegments.add(seg)
          }
        }
      }
    }

    val flags = new Array[Boolean](numSplits)
    var i = 0
    while (i < numSplits) {
      val split = splits.get(i)
      var hasRowLevelCovering = false
      var hasWideRowLevelCovering = false
      var hasZonemapCovering = false
      var hasWideZonemapCovering = false

      relevantSegments.foreach { seg =>
        if (intersects(split, seg.coveredFragments)) {
          val isWide = wideFanoutSegments.contains(seg)
          if (seg.isZonemap) {
            hasZonemapCovering = true
            if (isWide) {
              hasWideZonemapCovering = true
            }
          } else {
            hasRowLevelCovering = true
            if (isWide) {
              hasWideRowLevelCovering = true
            }
          }
        }
      }

      flags(i) =
        if (hasRowLevelCovering) {
          !hasWideRowLevelCovering
        } else if (hasZonemapCovering) {
          !hasWideZonemapCovering
        } else {
          false
        }
      i += 1
    }
    flags
  }

  private def intersects(split: LanceSplit, coveredFragments: JSet[Integer]): Boolean = {
    val frags = split.getFragments
    var idx = 0
    while (idx < frags.size()) {
      if (coveredFragments.contains(frags.get(idx))) {
        return true
      }
      idx += 1
    }
    false
  }

  private def collectReferencedColumns(
      predicates: Array[Predicate],
      countFilterColumn: String): Set[String] = {
    val builder = Set.newBuilder[String]
    if (predicates != null) {
      var pIdx = 0
      while (pIdx < predicates.length) {
        val pred = predicates(pIdx)
        if (pred != null) {
          val refs = pred.references()
          var rIdx = 0
          while (rIdx < refs.length) {
            val names = refs(rIdx).fieldNames()
            if (names != null && names.nonEmpty) {
              val canonical = FieldPathUtils.canonicalPath(JArrays.asList(names: _*))
              builder += canonical.toLowerCase(Locale.ROOT)
            }
            rIdx += 1
          }
        }
        pIdx += 1
      }
    }
    if (countFilterColumn != null && countFilterColumn.nonEmpty) {
      val canonical = FieldPathUtils.canonicalPath(Collections.singletonList(countFilterColumn))
      builder += canonical.toLowerCase(Locale.ROOT)
    }
    builder.result()
  }
}
