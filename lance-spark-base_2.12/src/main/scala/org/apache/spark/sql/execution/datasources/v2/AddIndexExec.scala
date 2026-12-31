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

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.node.ObjectNode
import org.apache.spark.SparkContext
import org.apache.spark.internal.Logging
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Attribute, GenericInternalRow}
import org.apache.spark.sql.catalyst.plans.logical.{AddIndexOutputType, LanceNamedArgument}
import org.apache.spark.sql.connector.catalog.{Identifier, TableCatalog}
import org.apache.spark.sql.util.LanceSerializeUtil.{decode, encode}
import org.apache.spark.unsafe.types.UTF8String
import org.lance.Dataset
import org.lance.index.{Index, IndexOptions, IndexParams, IndexType}
import org.lance.index.scalar.ScalarIndexParams
import org.lance.schema.{LanceField, LanceSchema}
import org.lance.spark.{BaseLanceNamespaceSparkCatalog, LanceDataset, LanceSparkReadOptions}
import org.lance.spark.utils.{FieldPathUtils, Utils}

import java.util.{Collections, Locale, UUID}

import scala.collection.JavaConverters._
import scala.collection.mutable.{ArrayBuffer, PriorityQueue}
import scala.reflect.ClassTag

/**
 * Physical execution of distributed CREATE INDEX (ALTER TABLE ... CREATE INDEX ...) for Lance datasets.
 *
 * <p>All supported index methods build uncommitted segments in parallel across fragment
 * batches and commit the logical index on the driver.
 *
 * <p><b>Deferred training ({@code WITH (train=false)})</b>: commits an empty index on the driver
 * with an empty fragment bitmap (all rows appear unindexed), skipping data processing. Supported
 * for all supported scalar index methods. Empty tables use the same path even when
 * {@code train=true}, since there are no fragments to train. Populate the index later with
 * {@code REFRESH INDEX} (a distributed build of the fragments the index does not cover) or by
 * re-running {@code CREATE INDEX} with the same name (a full distributed rebuild); the SQL
 * {@code OPTIMIZE} only compacts fragments. {@code num_segments} is rejected with
 * {@code train=false}, since no segmented build occurs.
 *
 * <p>The following options are consumed at the Spark execution layer and are never forwarded
 * to the Lance index backend: {@code train}, {@code build_mode}, {@code rows_per_range},
 * {@code num_segments}.
 */
case class AddIndexExec(
    catalog: TableCatalog,
    ident: Identifier,
    indexName: String,
    method: String,
    columns: Seq[String],
    args: Seq[LanceNamedArgument]) extends LeafV2CommandExec {

  override def output: Seq[Attribute] = AddIndexOutputType.SCHEMA

  override protected def run(): Seq[InternalRow] = {
    val lanceDataset = LanceDataset.requireWritable(catalog.loadTable(ident), "AddIndex")

    val readOptions = lanceDataset.readOptions()
    val indexType = IndexUtils.buildIndexType(method)
    IndexUtils.validateMethodOptions(indexType, args)

    // Plan and build at one pinned version; the commit opens the live dataset.
    val (fragmentWorkloads, canonicalColumns, buildReadOptions) = {
      val ds = Utils.openDatasetBuilder(readOptions).build()
      try {
        val canonical = columns.map { column =>
          val field = IndexUtils.resolveIndexField(ds.getLanceSchema, indexType, column)
          FieldPathUtils.pathByFieldId(ds.getLanceSchema, field.getId)
        }
        (
          IndexUtils.fragmentWorkloads(ds),
          canonical,
          IndexUtils.pinVersion(readOptions, ds))
      } finally {
        ds.close()
      }
    }

    val train = IndexUtils.extractTrain(args)

    if (canonicalColumns.size != 1) {
      throw new UnsupportedOperationException(
        s"${indexType.name()} indexes currently support a single column only")
    }

    val numSegmentsOpt = args.find(_.name == "num_segments")
    if (numSegmentsOpt.isDefined && !train) {
      throw new IllegalArgumentException(
        "num_segments is not supported with train=false: a deferred index performs no segmented build")
    }
    val validatedNumSegments: Option[Int] = numSegmentsOpt.map(IndexUtils.parseNumSegments)

    // train=false, or an empty table: commit an empty index on the driver and skip data
    // processing. Index and option validation above still applies to empty tables.
    if (!train || fragmentWorkloads.isEmpty) {
      val uuid = UUID.randomUUID()
      val dataset = Utils.openDatasetBuilder(readOptions).build()
      try {
        return commitEmptyIndex(
          dataset,
          indexName,
          indexType,
          canonicalColumns,
          uuid)
      } finally {
        dataset.close()
      }
    }

    val (nsImpl, nsProps, tableId, initialStorageOpts) =
      IndexUtils.extractNamespaceInfo(catalog, lanceDataset, readOptions)

    val segments = new ScalarSegmentIndexJob(
      session.sparkContext,
      indexName,
      method,
      canonicalColumns.toList,
      IndexUtils.toJson(args),
      buildReadOptions,
      fragmentWorkloads,
      validatedNumSegments,
      nsImpl,
      nsProps,
      tableId,
      initialStorageOpts).run()
    val indexed = commitIndexSegments(readOptions, canonicalColumns.head, segments)
    Seq(new GenericInternalRow(Array[Any](
      indexed.toLong,
      UTF8String.fromString(indexName))))
  }

  /** Commits an empty (untrained) index on the driver, with an empty fragment bitmap. */
  private def commitEmptyIndex(
      dataset: Dataset,
      indexName: String,
      indexType: IndexType,
      canonicalColumns: Seq[String],
      uuid: UUID): Seq[InternalRow] = {
    val argsJson = IndexUtils.toJson(args)
    val params = IndexParams.builder()
      .setScalarIndexParams(
        ScalarIndexParams.create(IndexUtils.buildScalarIndexParamType(method), argsJson))
      .build()
    val opts = IndexOptions
      .builder(canonicalColumns.asJava, indexType, params)
      .replace(true)
      .withIndexName(indexName)
      .withIndexUUID(uuid.toString)
      .train(false)
      .build()

    // Without fragmentIds, Lance commits createIndex atomically. Do not manually commit the
    // returned metadata a second time.
    dataset.createIndex(opts)

    Seq(new GenericInternalRow(Array[Any](0L, UTF8String.fromString(indexName))))
  }

  // Lance core's commitExistingIndexSegments handles atomic replacement:
  // it finds existing segments whose fragments overlap with incoming ones
  // and removes them in the same CreateIndex transaction.
  //
  // Returns the number of fragments the commit actually covers, which is what the command reports.
  private def commitIndexSegments(
      readOptions: LanceSparkReadOptions,
      column: String,
      segments: Seq[Index]): Int = {
    val dataset = Utils.openDatasetBuilder(readOptions).build()
    try {
      IndexUtils.requireCommittableCoverage(
        IndexUtils.liveFragmentIds(dataset),
        segments,
        indexName)
      val committed = dataset.commitExistingIndexSegments(
        indexName,
        column,
        segments.toList.asJava)
      // The commit advances this handle to the manifest it wrote, so both the returned metadata and
      // the fragment list below describe the committed state rather than the one validated above.
      IndexUtils
        .establishedCoverage(
          segments,
          committed.asScala.toSeq,
          IndexUtils.liveFragmentIds(dataset),
          indexName)
        .size
    } finally {
      dataset.close()
    }
  }

}

/**
 * A job implementation for creating scalar segment indexes using logical segment commit.
 * Fragments are batched into segments, each built in parallel, and committed
 * as a logical index on the driver.
 *
 * Shared by CREATE INDEX, which passes every fragment, and REFRESH INDEX, which passes only the
 * fragments an existing index does not cover.
 */
class ScalarSegmentIndexJob(
    sc: SparkContext,
    indexName: String,
    method: String,
    columns: List[String],
    argsJson: String,
    readOptions: LanceSparkReadOptions,
    fragmentWorkloads: List[FragmentWorkload],
    numSegments: Option[Int],
    nsImpl: Option[String],
    nsProps: Option[Map[String, String]],
    tableId: Option[List[String]],
    initialStorageOpts: Option[Map[String, String]]) {

  def run(): Seq[Index] = {
    val indexType = IndexUtils.scalarSegmentIndexType(method).getOrElse {
      throw new UnsupportedOperationException(
        s"Unsupported Lance index method: $method")
    }
    val encodedReadOptions = encode(readOptions)
    val fragmentBatches = IndexUtils.batchFragments(
      fragmentWorkloads,
      numSegments,
      sc.defaultParallelism)

    val tasks = fragmentBatches.map { batch =>
      ScalarSegmentIndexTask(
        encodedReadOptions,
        indexName,
        columns,
        method,
        argsJson,
        batch,
        nsImpl,
        nsProps,
        tableId,
        initialStorageOpts)
    }.toSeq

    IndexUtils.runSegmentTasks(
      sc,
      tasks,
      s"${indexType.name()} index build failed. Uncommitted segments are not " +
        "visible to readers and will not affect query correctness.")(_.execute())
  }
}

final private[v2] case class FragmentWorkload(fragmentId: Integer, numRows: Long)

// Named after the index it joins with replace=true: on the uncommitted path Lance uses replace only
// to skip its name collision check. Without it, Lance derives `{column}_idx` and rejects the build
// when that name is taken.
case class ScalarSegmentIndexTask(
    encodedReadOptions: String,
    indexName: String,
    columns: List[String],
    method: String,
    argsJson: String,
    fragmentIds: List[Integer],
    namespaceImpl: Option[String],
    namespaceProperties: Option[Map[String, String]],
    tableId: Option[List[String]],
    initialStorageOptions: Option[Map[String, String]]) extends Serializable {

  def execute(): String = {
    val readOptions = decode[LanceSparkReadOptions](encodedReadOptions)
    val indexType = IndexUtils.scalarSegmentIndexType(method).getOrElse {
      throw new UnsupportedOperationException(
        s"Unsupported Lance index method: $method")
    }
    val params = IndexParams.builder()
      .setScalarIndexParams(
        ScalarIndexParams.create(IndexUtils.buildScalarIndexParamType(method), argsJson))
      .build()

    val indexOptions = IndexOptions
      .builder(java.util.Arrays.asList(columns: _*), indexType, params)
      .withIndexName(indexName)
      .withFragmentIds(fragmentIds.asJava)
      .replace(true)
      .build()

    val dataset = Utils.openDatasetBuilder(readOptions)
      .initialStorageOptions(initialStorageOptions.map(_.asJava).orNull)
      .runtimeNamespace(
        namespaceImpl.orNull,
        namespaceProperties.map(_.asJava).orNull,
        tableId.map(_.asJava).orNull)
      .build()

    try {
      encode(dataset.createIndex(indexOptions))
    } finally {
      dataset.close()
    }
  }
}

/**
 * Utility methods for working with index types.
 */
object IndexUtils extends Logging {

  private val jsonMapper = new ObjectMapper()

  private val methodToIndexTypes: Map[String, IndexType] = Map(
    "btree" -> IndexType.BTREE,
    "zonemap" -> IndexType.ZONEMAP,
    "bitmap" -> IndexType.BITMAP,
    "label_list" -> IndexType.LABEL_LIST,
    "ngram" -> IndexType.NGRAM,
    "bloomfilter" -> IndexType.BLOOM_FILTER,
    "rtree" -> IndexType.RTREE,
    "fts" -> IndexType.INVERTED,
    "inverted" -> IndexType.INVERTED)

  private val scalarSegmentIndexTypes: Set[IndexType] = Set(
    IndexType.BTREE,
    IndexType.ZONEMAP,
    IndexType.BITMAP,
    IndexType.LABEL_LIST,
    IndexType.NGRAM,
    IndexType.BLOOM_FILTER,
    IndexType.RTREE,
    IndexType.INVERTED)

  // Field-shape requirements are independent of the distributed execution path. These index
  // types reject container fields in Lance Core, so validate them before launching Spark tasks.
  private val leafFieldIndexTypes: Set[IndexType] = Set(
    IndexType.BTREE,
    IndexType.BITMAP,
    IndexType.NGRAM,
    IndexType.BLOOM_FILTER)

  // ScalarIndexParams uses Lance Core's scalar plugin names, which are a separate contract from
  // both Spark SQL method names and the Java IndexType enum names. Keep the mapping explicit instead
  // of deriving it from either naming convention.
  private val scalarParamTypesByIndexType: Map[IndexType, String] = Map(
    IndexType.BTREE -> "btree",
    IndexType.ZONEMAP -> "zonemap",
    IndexType.BITMAP -> "bitmap",
    IndexType.LABEL_LIST -> "labellist",
    IndexType.NGRAM -> "ngram",
    IndexType.BLOOM_FILTER -> "bloomfilter",
    IndexType.RTREE -> "rtree",
    IndexType.INVERTED -> "inverted")

  // INVERTED maps to the canonical "fts" spelling.
  private val methodByIndexType: Map[IndexType, String] = Map(
    IndexType.BTREE -> "btree",
    IndexType.ZONEMAP -> "zonemap",
    IndexType.BITMAP -> "bitmap",
    IndexType.LABEL_LIST -> "label_list",
    IndexType.NGRAM -> "ngram",
    IndexType.BLOOM_FILTER -> "bloomfilter",
    IndexType.RTREE -> "rtree",
    IndexType.INVERTED -> "fts")

  def scalarSegmentIndexType(method: String): Option[IndexType] =
    methodToIndexTypes
      .get(method.toLowerCase(Locale.ROOT))
      .filter(scalarSegmentIndexTypes.contains)

  /** The SQL method name for an index type that supports segmented builds, if any. */
  def methodForIndexType(indexType: IndexType): Option[String] =
    Option(indexType).filter(scalarSegmentIndexTypes.contains).flatMap(methodByIndexType.get)

  private val SystemIndexNames: Set[String] = Set("__lance_frag_reuse", "__lance_mem_wal")

  /** True for indexes Lance maintains itself, which user commands must not target. */
  def isSystemIndex(indexName: String): Boolean =
    indexName != null && SystemIndexNames.exists(_.equalsIgnoreCase(indexName))

  /** Parses and range-checks the `num_segments` option shared by the segmented build paths. */
  def parseNumSegments(arg: LanceNamedArgument): Int = arg.value match {
    case null =>
      throw new IllegalArgumentException("num_segments must be a positive integer, got: null")
    case n: Number =>
      val asLong = n.longValue()
      if (asLong < 1L || asLong > Int.MaxValue) {
        throw new IllegalArgumentException(
          s"num_segments must be a positive integer that fits in Int, got: $asLong")
      }
      asLong.toInt
    case other =>
      throw new IllegalArgumentException(s"num_segments must be a positive integer, got: $other")
  }

  /** Pins `readOptions` to the version `dataset` is open at. */
  def pinVersion(
      readOptions: LanceSparkReadOptions,
      dataset: Dataset): LanceSparkReadOptions =
    readOptions.withRef(Utils.pinOpenedRef(dataset, readOptions.getRef))

  /**
   * Fragment ids and live row counts of `dataset`, in manifest order.
   *
   * Reads the primitive fragment-statistics view rather than [[Dataset#getFragments]], which
   * materializes a Java object per fragment and per data file. Both commands enumerate fragments on
   * the driver, once to plan and once to check the commit, so on a large table that difference is
   * the bulk of planning cost.
   */
  def fragmentWorkloads(dataset: Dataset): List[FragmentWorkload] = {
    val stats = dataset.getFragmentStatistics
    val ids = stats.getIds
    val rowCounts = stats.getRowCounts
    List.tabulate(ids.length)(index =>
      FragmentWorkload(Integer.valueOf(ids(index)), rowCounts(index)))
  }

  /** Fragment ids live in `dataset`. See [[fragmentWorkloads]] for why this avoids getFragments. */
  def liveFragmentIds(dataset: Dataset): Set[Int] =
    dataset.getFragmentStatistics.getIds.toSet

  /** Fragment ids the given segments declare coverage of. */
  def declaredCoverage(segments: Seq[Index]): Set[Int] =
    segments.iterator
      .flatMap(_.fragments().orElse(Collections.emptyList[Integer]()).asScala)
      .map(_.intValue)
      .toSet

  /**
   * Refuses a segment set that declares coverage but intersects no live fragment. Partial loss is
   * accepted: fragments can be retired by compaction or deletion during the build, and the segments
   * covering what remains are still correct. [[establishedCoverage]] reports what was actually
   * committed.
   */
  def requireCommittableCoverage(
      liveFragmentIds: Set[Int],
      segments: Seq[Index],
      indexName: String): Unit = {
    val declared = declaredCoverage(segments)
    if (declared.nonEmpty && declared.intersect(liveFragmentIds).isEmpty) {
      throw new IllegalStateException(
        s"Index '$indexName' build raced a concurrent operation: every fragment it covers " +
          s"(${describeFragmentIds(declared)}) was retired while the build ran, so the segments " +
          "would cover nothing. No index change was committed; re-run the command.")
    }
  }

  /**
   * Committed fragment ids from the segments this build produced, intersected with what is still
   * live. Only segments whose UUID matches `builtSegments` are counted; pre-existing survivors are
   * not this command's coverage.
   */
  def establishedCoverage(
      builtSegments: Seq[Index],
      committedSegments: Seq[Index],
      liveFragmentIds: Set[Int],
      indexName: String): Set[Int] = {
    val builtUuids = builtSegments.map(_.uuid).toSet
    val established =
      declaredCoverage(committedSegments.filter(segment => builtUuids.contains(segment.uuid)))
        .intersect(liveFragmentIds)
    val uncovered = declaredCoverage(builtSegments).diff(established)
    if (uncovered.nonEmpty) {
      logWarning(
        s"Index '$indexName' build raced a concurrent operation: fragments " +
          s"${describeFragmentIds(uncovered)} are not covered by this commit, because they were " +
          "retired or because their indexed field was rewritten while the build ran. The segments " +
          "for the remaining fragments are committed; re-run the command to cover them.")
    }
    established
  }

  private def describeFragmentIds(ids: Set[Int]): String = {
    val ordered = ids.toSeq.sorted
    val shown = ordered.take(10).mkString(", ")
    if (ordered.size > 10) s"$shown, ... (${ordered.size} total)" else shown
  }

  // FTS loads one config for all segments and rejects disagreement; other types query segments
  // independently, so mismatched options only affect performance.
  private val uniformDetailsIndexTypes: Set[IndexType] = Set(IndexType.INVERTED)

  /** True when segments of this index type must all share one build configuration. */
  def requiresUniformSegmentDetails(indexType: IndexType): Boolean =
    indexType != null && uniformDetailsIndexTypes.contains(indexType)

  /** Pre-commit guard: rejects built segments whose configuration differs from retained ones. */
  def requireUniformSegmentDetails(
      indexType: IndexType,
      indexName: String,
      method: String,
      retainedSegments: Seq[Index],
      builtSegments: Seq[Index]): Unit = {
    if (!requiresUniformSegmentDetails(indexType)) {
      return
    }
    val retained = distinctIndexDetails(retainedSegments)
    val built = distinctIndexDetails(builtSegments)
    if (retained.isEmpty || built.isEmpty) {
      return
    }
    if (retained.size > 1 || built.size > 1 || retained != built) {
      throw new IllegalArgumentException(
        s"Index '$indexName' uses the $method method, whose segments must all share one " +
          "configuration, and the segments this build produced are configured differently from the " +
          "ones they would join. Nothing was committed and the index is unchanged. Re-run with the " +
          "options the index was created with, or rebuild it in full with " +
          "ALTER TABLE ... CREATE INDEX.")
    }
  }

  private def distinctIndexDetails(segments: Seq[Index]): Set[Seq[Byte]] =
    segments.iterator
      .flatMap(segment => Option(segment.indexDetails().orElse(null)))
      .map(_.toSeq)
      .toSet

  /**
   * Segments of `indexName` that the commit will keep. Fails if the index was dropped: committing
   * against an unknown name creates a new index rather than extending the existing one.
   */
  def resolveRetainedSegments(
      dataset: Dataset,
      indexName: String,
      liveFragmentIds: Set[Int]): Seq[Index] =
    retainedSegments(dataset.getIndexes.asScala.toSeq, indexName, liveFragmentIds)

  /** Dataset-free form of [[resolveRetainedSegments]]. */
  def retainedSegments(
      allSegments: Seq[Index],
      indexName: String,
      liveFragmentIds: Set[Int]): Seq[Index] = {
    val current = allSegments.filter(segment => indexName == segment.name())
    if (current.isEmpty) {
      throw new IllegalStateException(
        s"Index '$indexName' no longer exists: it was dropped or replaced while the build was " +
          "running. Nothing was committed; re-create it with ALTER TABLE ... CREATE INDEX.")
    }
    current.filter(segment => declaredCoverage(Seq(segment)).exists(liveFragmentIds.contains))
  }

  /** Namespace and storage context that tasks need to reopen the dataset on an executor. */
  def extractNamespaceInfo(
      catalog: TableCatalog,
      lanceDataset: LanceDataset,
      readOptions: LanceSparkReadOptions): (
      Option[String],
      Option[Map[String, String]],
      Option[List[String]],
      Option[Map[String, String]]) = {
    catalog match {
      case nsCatalog: BaseLanceNamespaceSparkCatalog =>
        (
          Option(nsCatalog.getNamespaceImpl),
          Option(nsCatalog.getNamespaceProperties).map(_.asScala.toMap),
          Option(readOptions.getTableId).map(_.asScala.toList),
          Option(lanceDataset.getInitialStorageOptions).map(_.asScala.toMap))
      case _ => (None, None, None, None)
    }
  }

  def resolveIndexField(
      schema: LanceSchema,
      indexType: IndexType,
      column: String): LanceField = {
    if (leafFieldIndexTypes.contains(indexType)) {
      FieldPathUtils.resolveLeafField(schema, column)
    } else {
      FieldPathUtils.resolveField(schema, column)
    }
  }

  private[v2] def validateMethodOptions(
      indexType: IndexType,
      args: Seq[LanceNamedArgument]): Unit = {
    if (indexType == IndexType.BTREE) {
      args.foreach {
        case LanceNamedArgument("build_mode", "range") | LanceNamedArgument("rows_per_range", _) =>
          throw new IllegalArgumentException(
            "BTREE range builds are no longer supported. " +
              "Remove build_mode='range' and rows_per_range.")
        case LanceNamedArgument("build_mode", mode) if mode != "fragment" =>
          throw new IllegalArgumentException(
            s"Unrecognized build_mode: '$mode'. Only 'fragment' is supported for BTREE.")
        case _ =>
      }
    }
  }

  /**
   * Extracts the `train` option from named arguments, defaulting to `true`.
   *
   * When `train=false`, index creation registers an empty index without processing any data.
   * All existing rows are left unindexed until a subsequent REFRESH INDEX covers them.
   */
  def extractTrain(args: Seq[LanceNamedArgument]): Boolean =
    args.find(_.name == "train") match {
      case Some(LanceNamedArgument(_, b: java.lang.Boolean)) => b.booleanValue()
      case Some(LanceNamedArgument(_, other)) =>
        throw new IllegalArgumentException(
          s"'train' option must be a boolean literal (true/false), got: $other")
      case None => true
    }

  /**
   * Build an [[IndexType]] from the given index method string.
   *
   * @param method the index method name
   * @return the corresponding [[IndexType]]
   * @throws UnsupportedOperationException if the method is not supported
   */
  def buildIndexType(method: String): IndexType = {
    val normalized = method.toLowerCase(Locale.ROOT)
    methodToIndexTypes.getOrElse(
      normalized,
      throw new UnsupportedOperationException(s"Unsupported index method: $normalized"))
  }

  def buildScalarIndexParamType(method: String): String = {
    val normalized = method.toLowerCase(Locale.ROOT)
    val indexType = buildIndexType(normalized)
    scalarParamTypesByIndexType.getOrElse(
      indexType,
      throw new UnsupportedOperationException(s"Unsupported scalar index method: $normalized"))
  }

  // Options consumed at the Spark execution layer that must not be forwarded to the Lance
  // index backend as index parameters.
  private val SparkOnlyOptions: Set[String] =
    Set("train", "build_mode", "rows_per_range", "num_segments")

  def toJson(args: Seq[LanceNamedArgument]): String = {
    val indexArgs = args.filterNot(a => SparkOnlyOptions.contains(a.name))
    if (indexArgs.isEmpty) {
      "{}"
    } else {
      val node: ObjectNode = jsonMapper.createObjectNode()
      indexArgs.foreach { a =>
        a.value match {
          case null => node.putNull(a.name)
          case s: java.lang.String =>
            val trimmed = s.stripPrefix("\"").stripSuffix("\"").stripPrefix("'").stripSuffix("'")
            node.put(a.name, trimmed)
          case b: java.lang.Boolean => node.put(a.name, b.booleanValue())
          case c: java.lang.Character => node.put(a.name, String.valueOf(c))
          case by: java.lang.Byte => node.put(a.name, by.intValue())
          case sh: java.lang.Short => node.put(a.name, sh.intValue())
          case i: java.lang.Integer => node.put(a.name, i.intValue())
          case l: java.lang.Long => node.put(a.name, l.longValue())
          case f: java.lang.Float => node.put(a.name, f.doubleValue())
          case d: java.lang.Double => node.put(a.name, d.doubleValue())
          case other => node.put(a.name, String.valueOf(other))
        }
      }
      jsonMapper.writeValueAsString(node)
    }
  }

  def runSegmentTasks[T <: Serializable: ClassTag](
      sc: org.apache.spark.SparkContext,
      tasks: Seq[T],
      failureMessage: String)(execute: T => String): Seq[Index] = {
    if (tasks.isEmpty) {
      Seq.empty
    } else {
      try {
        sc.parallelize(tasks, tasks.size)
          .map(execute)
          .collect()
          .map(encoded => decode[Index](encoded))
          .toSeq
      } catch {
        case e: Exception => throw new RuntimeException(failureMessage, e)
      }
    }
  }

  /**
   * Splits `fragments` into `numSegments` batches, each a contiguous run of fragment ids, chosen so
   * that the heaviest batch is as light as possible.
   *
   * Contiguity matters: Lance's compaction planner only groups fragments covered by the identical
   * set of index segments, so interleaved batches make OPTIMIZE a no-op for the whole table.
   */
  def batchFragments(
      fragments: List[FragmentWorkload],
      numSegments: Option[Int],
      defaultParallelism: Int): Seq[List[Integer]] = {
    val fragmentCount = fragments.size
    if (fragmentCount == 0) {
      return Seq.empty
    }

    val segmentCount = numSegments match {
      case Some(requested) =>
        val clamped = math.max(1, math.min(fragmentCount, requested))
        if (clamped != requested) {
          logWarning(
            s"num_segments=$requested clamped to $clamped " +
              s"(fragment count=$fragmentCount)")
        }
        clamped
      case None => math.max(1, math.min(fragmentCount, defaultParallelism))
    }

    val ordered = fragments.sortBy(_.fragmentId.intValue)
    val rowsUpTo = cumulativeRows(ordered)
    var offset = 0
    balancedRunLengths(rowsUpTo, segmentCount).map { length =>
      val batch = ordered.slice(offset, offset + length).map(_.fragmentId)
      offset += length
      batch
    }
  }

  /**
   * Lance packs whole fragments in unsigned id order. Rounding the average row count up
   * can still produce too many segments, e.g. three equal fragments on two cores. Increase
   * the budget only when needed to avoid another wave of builds and extra index segments.
   */
  private[v2] def vectorSegmentRowLimit(
      fragments: List[FragmentWorkload],
      defaultParallelism: Int): Long = {
    val parallelism = math.max(1, math.min(fragments.size, defaultParallelism))
    val ordered = fragments.sortBy(f => Integer.toUnsignedLong(f.fragmentId))
    val rowsUpTo = cumulativeRows(ordered)
    val target = 1L + (math.max(1L, rowsUpTo.last) - 1L) / parallelism
    // Native packing allows a fragment larger than the budget to stand alone.
    if (runsWithin(rowsUpTo, target) <= parallelism) target
    else minRunBudget(rowsUpTo, parallelism, target)
  }

  private def cumulativeRows(ordered: List[FragmentWorkload]): Array[Long] = {
    // Reject a workload that cannot be summed rather than balancing against a wrapped total.
    val rowsUpTo = new Array[Long](ordered.size + 1)
    ordered.iterator.zipWithIndex.foreach { case (fragment, index) =>
      rowsUpTo(index + 1) = Math.addExact(rowsUpTo(index), fragment.numRows)
    }
    rowsUpTo
  }

  private def minRunBudget(
      rowsUpTo: Array[Long],
      segmentCount: Int,
      minimum: Long): Long = {
    var low = minimum
    var high = rowsUpTo.last
    while (low < high) {
      val budget = low + (high - low) / 2
      if (runsWithin(rowsUpTo, budget) <= segmentCount) high = budget else low = budget + 1
    }
    low
  }

  /**
   * Lengths of exactly `segmentCount` contiguous runs over `rowsUpTo`, minimising the heaviest run.
   *
   * Binary-searches the smallest budget a contiguous packing can respect, then splits the heaviest
   * runs until the count is reached.
   */
  private def balancedRunLengths(rowsUpTo: Array[Long], segmentCount: Int): Seq[Int] = {
    val fragmentCount = rowsUpTo.length - 1
    def rowsOf(start: Int, length: Int): Long = rowsUpTo(start + length) - rowsUpTo(start)

    var widestFragment = 0L
    var index = 0
    while (index < fragmentCount) {
      widestFragment = math.max(widestFragment, rowsOf(index, 1))
      index += 1
    }

    val budget = minRunBudget(rowsUpTo, segmentCount, widestFragment)

    // runLengthAt(start) is the length of the run beginning at `start`, and 0 elsewhere.
    val runLengthAt = new Array[Int](fragmentCount)
    var runCount = 0
    var start = 0
    while (start < fragmentCount) {
      var length = 1
      while (start + length < fragmentCount && rowsOf(start, length + 1) <= budget) {
        length += 1
      }
      runLengthAt(start) = length
      runCount += 1
      start += length
    }

    if (runCount < segmentCount) {
      // Heaviest splittable run first. Ties break on length then position for determinism.
      val splittable = PriorityQueue.empty[(Long, Int, Int)](
        Ordering.by[(Long, Int, Int), (Long, Int, Int)] {
          case (rows, length, begin) => (rows, length, -begin)
        })
      var scan = 0
      while (scan < fragmentCount) {
        val length = runLengthAt(scan)
        if (length > 1) {
          splittable.enqueue((rowsOf(scan, length), length, scan))
        }
        scan += length
      }
      while (runCount < segmentCount && splittable.nonEmpty) {
        val (_, length, begin) = splittable.dequeue()
        val cut = balancePoint(rowsUpTo, begin, length)
        runLengthAt(begin) = cut
        runLengthAt(begin + cut) = length - cut
        runCount += 1
        if (cut > 1) {
          splittable.enqueue((rowsOf(begin, cut), cut, begin))
        }
        if (length - cut > 1) {
          splittable.enqueue((rowsOf(begin + cut, length - cut), length - cut, begin + cut))
        }
      }
    }

    val runs = ArrayBuffer.empty[Int]
    var cursor = 0
    while (cursor < fragmentCount) {
      val length = runLengthAt(cursor)
      runs += length
      cursor += length
    }
    runs.toList
  }

  /**
   * Fewest contiguous runs that keep every run's row count within `budget`.
   *
   * A fragment wider than `budget` forms a run of its own. To minimize the heaviest run,
   * set the lower bound to the widest fragment, as in `balancedRunLengths`.
   */
  private def runsWithin(rowsUpTo: Array[Long], budget: Long): Int = {
    val fragmentCount = rowsUpTo.length - 1
    var runs = 0
    var start = 0
    while (start < fragmentCount) {
      var length = 1
      while (start + length < fragmentCount &&
        rowsUpTo(start + length + 1) - rowsUpTo(start) <= budget) {
        length += 1
      }
      runs += 1
      start += length
    }
    runs
  }

  /** Where to cut a run of `length` fragments so the two halves are as even as possible. */
  private def balancePoint(rowsUpTo: Array[Long], start: Int, length: Int): Int = {
    val total = rowsUpTo(start + length) - rowsUpTo(start)
    def leftOf(at: Int): Long = rowsUpTo(start + at) - rowsUpTo(start)
    def heavierHalf(at: Int): Long = math.max(leftOf(at), total - leftOf(at))

    var cut = 1
    while (cut < length - 1 && leftOf(cut) < total - leftOf(cut)) {
      cut += 1
    }
    if (cut > 1 && heavierHalf(cut - 1) < heavierHalf(cut)) cut - 1 else cut
  }

}
