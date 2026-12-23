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
import org.apache.spark.sql.execution.datasources.v2.IndexUtils
import org.lance.Dataset
import org.lance.index.{Index, IndexType}
import org.lance.schema.{LanceField, LanceSchema}
import org.lance.spark.LanceSparkReadOptions
import org.lance.spark.utils.{FieldPathUtils, Optional => LanceOptional}

import java.io.Serializable
import java.util.{ArrayList => JArrayList, Arrays => JArrays, Collections, HashMap => JHashMap, HashSet => JHashSet, List => JList, Locale, Map => JMap, Set => JSet}

import scala.collection.JavaConverters._

/**
 * Serializable manifest-level coverage summary for a single scalar or unknown-type index segment.
 *
 * @param columns lowercased canonical column paths keyed by this segment, or empty when an
 *                unknown-type manifest entry could not be mapped to specific schema columns (in
 *                which case `isUnknownType` is true and coverage applies conservatively to all
 *                filter predicates)
 * @param coveredFragments live dataset fragment IDs covered by this segment
 * @param isZonemap true for `ZONEMAP` segments
 * @param isUnknownType true when the manifest did not report a recognized `IndexType` (`null`),
 *                      preserving native scalar-index selection on covered fragments
 */
@SerialVersionUID(2L)
final class ScalarIndexSegmentCoverage(
    val columns: JSet[String],
    val coveredFragments: JSet[Integer],
    val isZonemap: Boolean,
    val isUnknownType: Boolean)
  extends Serializable {

  def this(columns: JSet[String], coveredFragments: JSet[Integer], isZonemap: Boolean) = {
    this(columns, coveredFragments, isZonemap, false)
  }
}

object ScalarIndexScanPlanner {

  final private val HAS_UNKNOWN = 1
  final private val HAS_ROW_LEVEL = 2
  final private val HAS_WIDE_ROW_LEVEL = 4
  final private val HAS_ZONEMAP = 8
  final private val HAS_WIDE_ZONEMAP = 16

  def isKnownNonScalarIndexType(indexType: IndexType): Boolean = {
    if (indexType == null) {
      return false
    }
    indexType == IndexType.FRAGMENT_REUSE ||
    indexType == IndexType.MEM_WAL ||
    indexType == IndexType.RTREE ||
    indexType.getValue >= 100
  }

  def isKnownScalarFilterIndexType(indexType: IndexType): Boolean = {
    indexType match {
      case IndexType.SCALAR | IndexType.BTREE | IndexType.BITMAP | IndexType.LABEL_LIST |
          IndexType.INVERTED | IndexType.NGRAM | IndexType.BLOOM_FILTER | IndexType.ZONEMAP =>
        true
      case _ => false
    }
  }

  /**
   * Extracts lightweight scalar-index segment coverage metadata from the already-opened dataset
   * manifest without opening any index files. Unknown manifest index types (`indexType == null`)
   * are retained with `isUnknownType = true` so executors preserve native index selection.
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

    val pathsByFieldId = indexFieldPathsById(lanceSchema)
    val result = new JArrayList[ScalarIndexSegmentCoverage]()
    val iter = indexes.iterator()
    while (iter.hasNext) {
      val index = iter.next()
      val indexType = index.indexType()
      if (!IndexUtils.isSystemIndex(index.name()) && !isKnownNonScalarIndexType(indexType)) {
        val unknownType = !isKnownScalarFilterIndexType(indexType)
        val cols = resolveKeyColumns(index, pathsByFieldId)
        if (!cols.isEmpty || unknownType) {
          val covered = resolveCoveredLiveFragments(index, liveFragmentIds)
          if (!covered.isEmpty) {
            result.add(
              new ScalarIndexSegmentCoverage(
                Collections.unmodifiableSet(cols),
                Collections.unmodifiableSet(covered),
                indexType == IndexType.ZONEMAP,
                unknownType))
          }
        }
      }
    }
    Collections.unmodifiableList(result)
  }

  /**
   * Computes per-partition `useScalarIndex` flags for `splits` in `O(|splits| + sum min(|seg|, |splits|))`
   * time via fragment-to-split indexing (avoiding quadratic `splits * segments` scans on large
   * fragment-scoped indexes).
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
      // A non-empty SQL filter whose column references were not represented as V2 Predicates
      // conservatively preserves native scalar-index selection.
      return Array.fill(numSplits)(true)
    }

    val relevantSegments = new JArrayList[ScalarIndexSegmentCoverage]()
    val segIter = segments.iterator()
    while (segIter.hasNext) {
      val seg = segIter.next()
      if (isSegmentRelevant(seg, referencedColumns)) {
        relevantSegments.add(seg)
      }
    }
    if (relevantSegments.isEmpty) {
      return Array.fill(numSplits)(false)
    }

    // Build fragmentId -> split indices map once in O(|splits|)
    val splitsByFragment = new JHashMap[Integer, JArrayList[Int]](numSplits * 2)
    var splitIdx = 0
    while (splitIdx < numSplits) {
      val frags = splits.get(splitIdx).getFragments
      var fIdx = 0
      while (fIdx < frags.size()) {
        val fragId = frags.get(fIdx)
        var list = splitsByFragment.get(fragId)
        if (list == null) {
          list = new JArrayList[Int](1)
          splitsByFragment.put(fragId, list)
        }
        list.add(splitIdx)
        fIdx += 1
      }
      splitIdx += 1
    }

    val maxSegFragments = readOptions.getScalarIndexMaxSegmentFragments
    val splitStates = new Array[Int](numSplits)
    val touchedSplitSet =
      if (maxSegFragments > 0) new JHashSet[Int](Math.min(numSplits, maxSegFragments + 2) * 2)
      else null

    var sIdx = 0
    while (sIdx < relevantSegments.size()) {
      val seg = relevantSegments.get(sIdx)
      val isWide =
        if (!seg.isUnknownType && maxSegFragments > 0 && seg.coveredFragments.size() > maxSegFragments) {
          countTouchedSplitsBounded(
            seg.coveredFragments,
            splitsByFragment,
            touchedSplitSet,
            maxSegFragments) >
            maxSegFragments
        } else {
          false
        }

      val segMask =
        if (seg.isUnknownType) {
          HAS_UNKNOWN
        } else if (seg.isZonemap) {
          if (isWide) HAS_ZONEMAP | HAS_WIDE_ZONEMAP else HAS_ZONEMAP
        } else {
          if (isWide) HAS_ROW_LEVEL | HAS_WIDE_ROW_LEVEL else HAS_ROW_LEVEL
        }

      applySegmentMask(seg.coveredFragments, splitsByFragment, splitStates, segMask)
      sIdx += 1
    }

    val flags = new Array[Boolean](numSplits)
    var i = 0
    while (i < numSplits) {
      val state = splitStates(i)
      flags(i) =
        if ((state & HAS_UNKNOWN) != 0) {
          true
        } else if ((state & HAS_ROW_LEVEL) != 0) {
          (state & HAS_WIDE_ROW_LEVEL) == 0
        } else if ((state & HAS_ZONEMAP) != 0) {
          (state & HAS_WIDE_ZONEMAP) == 0
        } else {
          false
        }
      i += 1
    }
    flags
  }

  private def isSegmentRelevant(
      seg: ScalarIndexSegmentCoverage,
      referencedColumns: Set[String]): Boolean = {
    if (seg.isUnknownType && (seg.columns == null || seg.columns.isEmpty)) {
      return true
    }
    if (seg.columns == null || seg.columns.isEmpty) {
      return false
    }
    val colIter = seg.columns.iterator()
    while (colIter.hasNext) {
      if (referencedColumns.contains(colIter.next())) {
        return true
      }
    }
    false
  }

  private def countTouchedSplitsBounded(
      coveredFragments: JSet[Integer],
      splitsByFragment: JMap[Integer, JArrayList[Int]],
      scratch: JHashSet[Int],
      limit: Int): Int = {
    scratch.clear()
    if (coveredFragments.size() <= splitsByFragment.size()) {
      val fragIter = coveredFragments.iterator()
      while (fragIter.hasNext && scratch.size() <= limit) {
        val splitIndices = splitsByFragment.get(fragIter.next())
        if (splitIndices != null) {
          var k = 0
          while (k < splitIndices.size() && scratch.size() <= limit) {
            scratch.add(splitIndices.get(k))
            k += 1
          }
        }
      }
    } else {
      val entryIter = splitsByFragment.entrySet().iterator()
      while (entryIter.hasNext && scratch.size() <= limit) {
        val entry = entryIter.next()
        if (coveredFragments.contains(entry.getKey)) {
          val splitIndices = entry.getValue
          var k = 0
          while (k < splitIndices.size() && scratch.size() <= limit) {
            scratch.add(splitIndices.get(k))
            k += 1
          }
        }
      }
    }
    scratch.size()
  }

  private def applySegmentMask(
      coveredFragments: JSet[Integer],
      splitsByFragment: JMap[Integer, JArrayList[Int]],
      splitStates: Array[Int],
      segMask: Int): Unit = {
    if (coveredFragments.size() <= splitsByFragment.size()) {
      val fragIter = coveredFragments.iterator()
      while (fragIter.hasNext) {
        val splitIndices = splitsByFragment.get(fragIter.next())
        if (splitIndices != null) {
          var k = 0
          while (k < splitIndices.size()) {
            val idx = splitIndices.get(k)
            splitStates(idx) |= segMask
            k += 1
          }
        }
      }
    } else {
      val entryIter = splitsByFragment.entrySet().iterator()
      while (entryIter.hasNext) {
        val entry = entryIter.next()
        if (coveredFragments.contains(entry.getKey)) {
          val splitIndices = entry.getValue
          var k = 0
          while (k < splitIndices.size()) {
            val idx = splitIndices.get(k)
            splitStates(idx) |= segMask
            k += 1
          }
        }
      }
    }
  }

  private def indexFieldPathsById(lanceSchema: LanceSchema): JMap[Integer, String] = {
    val out = new JHashMap[Integer, String]()
    val ancestors = new JArrayList[String]()
    val fields = lanceSchema.fields()
    if (fields != null) {
      val iter = fields.iterator()
      while (iter.hasNext) {
        collectFieldPaths(iter.next(), ancestors, out)
      }
    }
    out
  }

  private def collectFieldPaths(
      field: LanceField,
      ancestors: JArrayList[String],
      out: JMap[Integer, String]): Unit = {
    ancestors.add(field.getName)
    try {
      if (field.getId >= 0) {
        out.put(
          Integer.valueOf(field.getId),
          FieldPathUtils.canonicalPath(ancestors).toLowerCase(Locale.ROOT))
      }
      val children = field.getChildren
      if (children != null) {
        val iter = children.iterator()
        while (iter.hasNext) {
          collectFieldPaths(iter.next(), ancestors, out)
        }
      }
    } finally {
      ancestors.remove(ancestors.size() - 1)
    }
  }

  private def resolveKeyColumns(
      index: Index,
      pathsByFieldId: JMap[Integer, String]): JSet[String] = {
    val cols = new JHashSet[String]()
    val fields = index.fields()
    if (fields == null || fields.isEmpty) {
      return cols
    }
    val covering = index.coveringFields()
    val keyCount =
      if (covering != null && !covering.isEmpty && covering.size() < fields.size() &&
        fields.subList(fields.size() - covering.size(), fields.size()) == covering) {
        fields.size() - covering.size()
      } else {
        fields.size()
      }
    var i = 0
    while (i < keyCount) {
      val fieldId = fields.get(i)
      if (fieldId != null) {
        val path = pathsByFieldId.get(fieldId)
        if (path != null && path.nonEmpty) {
          cols.add(path)
        }
      }
      i += 1
    }
    cols
  }

  private def resolveCoveredLiveFragments(
      index: Index,
      liveFragmentIds: JSet[Integer]): JSet[Integer] = {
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
    covered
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
