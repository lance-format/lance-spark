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

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.{CatalystCompat, InternalRow}
import org.apache.spark.sql.catalyst.analysis.{UnresolvedAttribute, UnresolvedStar}
import org.apache.spark.sql.catalyst.expressions.{Ascending, CreateArray, Descending, Expression, Literal, NamedExpression, SortOrder}
import org.apache.spark.sql.catalyst.plans.logical.{Filter, GlobalLimit, Limit, LocalLimit, LogicalPlan, Offset, Project}
import org.apache.spark.sql.connector.catalog.{Identifier, TableCatalog}
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.types.{DataTypes, StructField, StructType}
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.lance.ipc.FullTextQuery
import org.lance.spark.{LanceDataset, LanceSparkReadOptions}
import org.lance.spark.search.LanceSearchQuery.SearchType
import org.lance.spark.utils.{FullTextQueryUtils, Utils}

import java.util.Locale

import scala.collection.JavaConverters._
import scala.collection.mutable.ArrayBuffer

object LanceSearchTableFunctions {
  private val DefaultK: Integer = Integer.valueOf(10)
  private val TableArg = "table"
  private val QueryVectorArg = "query_vector"
  private val QueryArg = "query"
  private val SearchQueryArg = "search_query"
  private val ColumnsArg = "columns"
  private val SearchColumnsArg = "search_columns"
  private val DistanceMetricColumn = "_distance"
  private val FtsScoreColumn = "_score"
  private val HybridScoreColumn = "_relevance_score"
  private val RowIdColumn = "_rowid"
  private val KArgAliases = Seq("num_results", "limit", "k")
  private val QueryArgAliases = Seq(QueryArg, SearchQueryArg)
  private val CandidateArgAliases = Seq("candidates", "num_candidates", "candidate_count")
  private val VectorSearchNamedArgs: Set[String] = Set(
    TableArg,
    QueryVectorArg,
    ColumnsArg,
    "filter",
    "with_row_id",
    "offset",
    "version",
    "vector_column",
    "distance_type",
    "nprobes",
    "ef",
    "refine_factor",
    "lower_bound",
    "upper_bound",
    "bypass_vector_index",
    "fast_search",
    "prefilter") ++ KArgAliases
  private val SearchNamedArgs: Set[String] = Set(
    TableArg,
    QueryArg,
    SearchQueryArg,
    SearchColumnsArg,
    ColumnsArg,
    "filter",
    "with_row_id",
    "version") ++ KArgAliases
  private val HybridSearchNamedArgs: Set[String] = Set(
    TableArg,
    QueryVectorArg,
    QueryArg,
    SearchQueryArg,
    SearchColumnsArg,
    ColumnsArg,
    "filter",
    "with_row_id",
    "offset",
    "version",
    "vector_column",
    "distance_type",
    "nprobes",
    "ef",
    "refine_factor",
    "lower_bound",
    "upper_bound",
    "bypass_vector_index",
    "fast_search",
    "prefilter",
    "rrf_k") ++ KArgAliases ++ CandidateArgAliases
  private val NamedArgumentExpressionClass =
    "org.apache.spark.sql.catalyst.expressions.NamedArgumentExpression"

  def vectorSearch(args: Seq[Expression]): LogicalPlan = {
    val parsed = parseArgs(
      "VECTOR_SEARCH",
      args,
      Seq(TableArg, QueryVectorArg, "k"),
      VectorSearchNamedArgs,
      Seq(KArgAliases))
    val tableName = requiredString(parsed, TableArg)
    val queryVector = requiredFloatArray(parsed, QueryVectorArg)
    val k = optionalInt(parsed, "num_results")
      .orElse(optionalInt(parsed, "limit"))
      .orElse(optionalInt(parsed, "k"))
      .getOrElse(DefaultK)
    val outputColumns = optionalStringArray(parsed, ColumnsArg).getOrElse(Seq.empty)
    val filter = optionalString(parsed, "filter").orNull
    val withRowId = effectiveWithRowId(parsed, outputColumns)
    val offset = optionalInt(parsed, "offset")
    val version = optionalLong(parsed, "version")
    val requestK = offset
      .map { value =>
        try {
          Integer.valueOf(Math.addExact(k.intValue(), value.intValue()))
        } catch {
          case _: ArithmeticException =>
            throw new IllegalArgumentException(
              "VECTOR_SEARCH num_results + offset overflows an integer")
        }
      }
      .getOrElse(k)
    val resolved = resolveLanceTable(tableName, version)
    val schemaColumns =
      requestOutputColumns(resolved.table.schema(), outputColumns, DistanceMetricColumn)
    val requestColumns = namespaceOutputColumns(schemaColumns)
    val schema =
      outputSchema(resolved.table.schema(), schemaColumns, DistanceMetricColumn, withRowId)

    val builder = LanceSearchQuery
      .builder(SearchType.VECTOR)
      .tableId(resolved.table.readOptions().getTableId)
      .namespaceImpl(resolved.table.getNamespaceImpl)
      .namespaceProperties(resolved.table.getNamespaceProperties)
      // Only the distributed path reads these; it opens the dataset itself.
      .readOptions(resolved.table.readOptions())
      .initialStorageOptions(resolved.table.getInitialStorageOptions)
      .outputColumns(requestColumns.asJava)
      .vector(queryVector.asJava)
      .topK(requestK)
      .vectorColumn(optionalString(parsed, "vector_column").orNull)
      .distanceType(optionalString(parsed, "distance_type").orNull)
      .filter(filter)
      .offset(offset.orNull)
      .version(version.orNull)
      .withRowId(withRowId.orNull)
      .nprobes(optionalInt(parsed, "nprobes").orNull)
      .ef(optionalInt(parsed, "ef").orNull)
      .refineFactor(optionalInt(parsed, "refine_factor").orNull)
      .lowerBound(optionalFloat(parsed, "lower_bound").orNull)
      .upperBound(optionalFloat(parsed, "upper_bound").orNull)
      .bypassVectorIndex(optionalBoolean(parsed, "bypass_vector_index").orNull)
      .fastSearch(optionalBoolean(parsed, "fast_search").orNull)
      .prefilter(optionalBoolean(parsed, "prefilter").orNull)

    relation("VECTOR_SEARCH", schema, builder.build(), resolved)
  }

  def search(args: Seq[Expression]): LogicalPlan = {
    val parsed = parseArgs(
      "SEARCH",
      args,
      Seq(TableArg, QueryArg, "k"),
      SearchNamedArgs,
      Seq(KArgAliases, QueryArgAliases))
    val tableName = requiredString(parsed, TableArg)
    val queryText = optionalString(parsed, QueryArg)
      .orElse(optionalString(parsed, SearchQueryArg))
      .getOrElse(throw new IllegalArgumentException("SEARCH requires query"))
    val searchColumns = optionalStringArray(parsed, SearchColumnsArg).getOrElse(Seq.empty)
    if (searchColumns.isEmpty) {
      throw new IllegalArgumentException(
        "SEARCH requires search_columns for full-text search, " +
          "e.g. search_columns => array('body')")
    }
    val k = optionalInt(parsed, "num_results")
      .orElse(optionalInt(parsed, "limit"))
      .orElse(optionalInt(parsed, "k"))
      .getOrElse(DefaultK)
    val outputColumns = optionalStringArray(parsed, ColumnsArg).getOrElse(Seq.empty)
    val withRowId = effectiveWithRowId(parsed, outputColumns)
    val version = optionalLong(parsed, "version")
    val resolved = resolveLanceTable(tableName, version)

    // Build the canonical FullTextQuery and carry it through the shared scan path via options,
    // instead of the bespoke LanceSearchTable. One column -> match, several -> multi_match.
    val fullTextQuery =
      if (searchColumns.size == 1) {
        FullTextQuery.`match`(queryText, searchColumns.head)
      } else {
        FullTextQuery.multiMatch(queryText, searchColumns.asJava)
      }
    val options = new java.util.HashMap[String, String]()
    options.put(
      LanceSparkReadOptions.CONFIG_FULL_TEXT_QUERY,
      FullTextQueryUtils.fullTextQueryToString(fullTextQuery))
    version.foreach(v => options.put(LanceSparkReadOptions.CONFIG_VERSION, v.toString))

    val relation = DataSourceV2Relation.create(
      resolved.table,
      Some(resolved.catalog),
      Some(resolved.identifier),
      new CaseInsensitiveStringMap(options))

    // SEARCH is ranked top-k: optional filter, project requested columns + _score, order by
    // _score descending, limit k. k flows to the scan through Spark's limit pushdown; _score is
    // resolved as a metadata column on LanceDataset.
    val filtered = optionalString(parsed, "filter")
      .map(f =>
        Filter(SparkSession.active.sessionState.sqlParser.parseExpression(f), relation))
      .getOrElse(relation)
    val projected = Project(searchProjectList(outputColumns, withRowId), filtered)
    val ordered =
      CatalystCompat.sort(
        Seq(SortOrder(UnresolvedAttribute(FtsScoreColumn), Descending)),
        global = true,
        projected)
    Limit(Literal(k.intValue()), ordered)
  }

  private def searchProjectList(
      outputColumns: Seq[String],
      withRowId: Option[java.lang.Boolean]): Seq[NamedExpression] = {
    val normalized = normalizeOutputColumns(outputColumns)
    val buf = ArrayBuffer.empty[NamedExpression]
    if (normalized.isEmpty) {
      buf += UnresolvedStar(None)
    } else {
      normalized.foreach(column => buf += UnresolvedAttribute.quoted(column))
    }
    if (!normalized.exists(_.equalsIgnoreCase(FtsScoreColumn))) {
      buf += UnresolvedAttribute.quoted(FtsScoreColumn)
    }
    if (withRowId.contains(java.lang.Boolean.TRUE) &&
      !normalized.exists(_.equalsIgnoreCase(RowIdColumn))) {
      buf += UnresolvedAttribute.quoted(RowIdColumn)
    }
    buf.toSeq
  }

  def hybridSearch(args: Seq[Expression]): LogicalPlan = {
    val parsed = parseArgs(
      "HYBRID_SEARCH",
      args,
      Seq(TableArg, QueryVectorArg, QueryArg, "k"),
      HybridSearchNamedArgs,
      Seq(KArgAliases, QueryArgAliases, CandidateArgAliases))
    val tableName = requiredString(parsed, TableArg)
    val queryVector = requiredFloatArray(parsed, QueryVectorArg)
    val queryText = optionalString(parsed, QueryArg)
      .orElse(optionalString(parsed, SearchQueryArg))
      .getOrElse(throw new IllegalArgumentException("HYBRID_SEARCH requires query"))
    val k = optionalInt(parsed, "num_results")
      .orElse(optionalInt(parsed, "limit"))
      .orElse(optionalInt(parsed, "k"))
      .getOrElse(DefaultK)
    val offset = optionalInt(parsed, "offset").getOrElse(Integer.valueOf(0))
    val requestedK =
      try {
        Math.addExact(k.intValue(), offset.intValue())
      } catch {
        case _: ArithmeticException =>
          throw new IllegalArgumentException(
            "HYBRID_SEARCH num_results + offset overflows an integer")
      }
    val candidateK = optionalInt(parsed, "candidates")
      .orElse(optionalInt(parsed, "num_candidates"))
      .orElse(optionalInt(parsed, "candidate_count"))
      .map(value => Integer.valueOf(math.max(value.intValue(), requestedK)))
      .getOrElse(Integer.valueOf(requestedK))
    val outputColumns = optionalStringArray(parsed, ColumnsArg).getOrElse(Seq.empty)
    val filter = optionalString(parsed, "filter").orNull
    val withRowId = effectiveWithRowId(parsed, outputColumns)
    val rrfK = optionalFloat(parsed, "rrf_k").getOrElse(java.lang.Float.valueOf(60.0f))
    val version = optionalLong(parsed, "version")

    val resolved = resolveLanceTable(tableName, version)
    Utils.validateFullTextSearchSchema(resolved.table.schema())
    val vectorSchemaColumns =
      hybridSideOutputColumns(resolved.table.schema(), outputColumns, DistanceMetricColumn)
    val ftsSchemaColumns =
      hybridSideOutputColumns(resolved.table.schema(), outputColumns, FtsScoreColumn)
    val vectorSchema =
      outputSchema(
        resolved.table.schema(),
        vectorSchemaColumns,
        DistanceMetricColumn,
        Some(java.lang.Boolean.TRUE))
    val ftsSchema =
      outputSchema(
        resolved.table.schema(),
        ftsSchemaColumns,
        FtsScoreColumn,
        Some(java.lang.Boolean.TRUE))
    val schema = hybridOutputSchema(resolved.table.schema(), outputColumns, withRowId)

    val vectorRequestColumns = namespaceOutputColumns(vectorSchemaColumns)
    val ftsRequestColumns = namespaceOutputColumns(ftsSchemaColumns)

    val vectorQuery = LanceSearchQuery
      .builder(SearchType.VECTOR)
      .tableId(resolved.table.readOptions().getTableId)
      .namespaceImpl(resolved.table.getNamespaceImpl)
      .namespaceProperties(resolved.table.getNamespaceProperties)
      .outputColumns(vectorRequestColumns.asJava)
      .vector(queryVector.asJava)
      .topK(candidateK)
      .vectorColumn(optionalString(parsed, "vector_column").orNull)
      .distanceType(optionalString(parsed, "distance_type").orNull)
      .filter(filter)
      .version(version.orNull)
      .withRowId(java.lang.Boolean.TRUE)
      .nprobes(optionalInt(parsed, "nprobes").orNull)
      .ef(optionalInt(parsed, "ef").orNull)
      .refineFactor(optionalInt(parsed, "refine_factor").orNull)
      .lowerBound(optionalFloat(parsed, "lower_bound").orNull)
      .upperBound(optionalFloat(parsed, "upper_bound").orNull)
      .bypassVectorIndex(optionalBoolean(parsed, "bypass_vector_index").orNull)
      .fastSearch(optionalBoolean(parsed, "fast_search").orNull)
      .prefilter(optionalBoolean(parsed, "prefilter").orNull)
      .build()

    val ftsQuery = LanceSearchQuery
      .builder(SearchType.FULL_TEXT)
      .tableId(resolved.table.readOptions().getTableId)
      .namespaceImpl(resolved.table.getNamespaceImpl)
      .namespaceProperties(resolved.table.getNamespaceProperties)
      .outputColumns(ftsRequestColumns.asJava)
      .textQuery(queryText)
      .searchColumns(optionalStringArray(parsed, SearchColumnsArg).getOrElse(Seq.empty).asJava)
      .topK(candidateK)
      .filter(filter)
      .prefilter(optionalBoolean(parsed, "prefilter").orNull)
      .version(version.orNull)
      .withRowId(java.lang.Boolean.TRUE)
      .build()

    val hybridQuery =
      new LanceHybridSearchQuery(vectorQuery, ftsQuery, vectorSchema, ftsSchema, k, offset, rrfK)
    hybridRelation("HYBRID_SEARCH", schema, hybridQuery, resolved)
  }

  private def relation(
      functionName: String,
      schema: StructType,
      query: LanceSearchQuery,
      resolved: ResolvedLanceTable): LogicalPlan =
    if (shouldUseDistributed(query)) {
      distributedRelation(functionName, schema, query, resolved)
    } else {
      searchRelation(functionName, schema, query, resolved)
    }

  /** Search served by the namespace itself: one partition, results already globally ranked. */
  private def searchRelation(
      functionName: String,
      schema: StructType,
      query: LanceSearchQuery,
      resolved: ResolvedLanceTable): LogicalPlan =
    DataSourceV2Relation.create(
      new LanceSearchTable(functionName, schema, query),
      Some(resolved.catalog),
      Some(resolved.identifier),
      CaseInsensitiveStringMap.empty())

  /**
   * Search executed by Spark tasks, one per searchable unit of the dataset. Every worker requests
   * `k + offset` rows (LanceSearchQuery.k = userK + offset, set by
   * LanceSearchTableFunctions.vectorSearch), so the merge has to happen here: sort globally, drop
   * the first `offset` rows, then take `userK`.
   */
  private def distributedRelation(
      functionName: String,
      schema: StructType,
      query: LanceSearchQuery,
      resolved: ResolvedLanceTable): LogicalPlan = {
    // lance-core sorts by (`_distance`, row id); on distance alone, tied rows land on the k and
    // offset boundaries in task arrival order and paging stops being repeatable. So read the row
    // id even when the query did not ask for it, and project it away afterwards.
    val wantsRowId = java.lang.Boolean.TRUE == query.getWithRowId
    val scanSchema =
      if (wantsRowId) schema
      else schema.add(StructField(RowIdColumn, DataTypes.LongType, nullable = true))
    val scanQuery = if (wantsRowId) query else query.toBuilder.withRowId(true).build()

    val rel = DataSourceV2Relation.create(
      new LanceDistributedSearchTable(functionName, scanSchema, scanQuery),
      Some(resolved.catalog),
      Some(resolved.identifier),
      CaseInsensitiveStringMap.empty())

    def internalColumn(name: String) =
      rel.output
        .find(attr => attr.name == name)
        .getOrElse {
          throw new IllegalStateException(
            s"Internal column ${name} is missing from vector_search plan.")
        }

    val sortOrder =
      Seq(
        SortOrder(internalColumn(DistanceMetricColumn), Ascending),
        SortOrder(internalColumn(RowIdColumn), Ascending))
    val sorted = CatalystCompat.sort(sortOrder, global = true, rel)
    val totalCandidates = query.getK
    val effectiveOffset =
      if (query.getOffset != null) query.getOffset.intValue() else 0
    val userK = math.max(totalCandidates - effectiveOffset, 0)
    val candidateLimited =
      GlobalLimit(Literal(totalCandidates), LocalLimit(Literal(totalCandidates), sorted))
    val limited =
      if (effectiveOffset > 0) {
        GlobalLimit(
          Literal(userK),
          LocalLimit(Literal(userK), Offset(Literal(effectiveOffset), candidateLimited)))
      } else {
        candidateLimited
      }

    if (wantsRowId) limited
    else Project(rel.output.filterNot(attr => attr.name == RowIdColumn), limited)
  }

  private def shouldUseDistributed(query: LanceSearchQuery): Boolean = {
    val spark = SparkSession.active
    // Not String.toBoolean: it throws on anything but "true"/"false", and this runs for every
    // VECTOR_SEARCH.
    val enabled = java.lang.Boolean.parseBoolean(
      spark.conf.get("spark.sql.lance.search.distributed.enabled", "false"))
    if (!enabled) return false
    // A distributed plan can only prefilter, while namespace execution defaults to post-filtering
    // the top k, which returns a different set of rows. Make the user pick.
    val hasFilter = query.getFilter != null && !query.getFilter.isEmpty
    if (hasFilter && java.lang.Boolean.TRUE != query.getPrefilter) {
      throw new IllegalArgumentException(
        "Distributed VECTOR_SEARCH with a filter requires prefilter=true, which returns the true " +
          "filtered top k; disable spark.sql.lance.search.distributed.enabled to keep namespace " +
          "post-filter semantics, where the filter is applied after the top k is chosen")
    }
    if (java.lang.Boolean.FALSE == query.getPrefilter) {
      throw new IllegalArgumentException(
        "Distributed VECTOR_SEARCH does not support prefilter=false; disable " +
          "spark.sql.lance.search.distributed.enabled to use namespace execution")
    }
    // lance-core's Java scanner cannot apply distance bounds yet.
    if (query.getLowerBound != null || query.getUpperBound != null) {
      throw new IllegalArgumentException(
        "Distributed VECTOR_SEARCH does not support lower_bound or upper_bound; disable " +
          "spark.sql.lance.search.distributed.enabled to use namespace execution")
    }
    true
  }

  private def hybridRelation(
      functionName: String,
      schema: StructType,
      query: LanceHybridSearchQuery,
      resolved: ResolvedLanceTable): LogicalPlan = {
    val table = new LanceHybridSearchTable(functionName, schema, query)
    DataSourceV2Relation.create(
      table,
      Some(resolved.catalog),
      Some(resolved.identifier),
      CaseInsensitiveStringMap.empty())
  }

  private def parseArgs(
      functionName: String,
      args: Seq[Expression],
      positionalNames: Seq[String],
      allowedNames: Set[String],
      aliasGroups: Seq[Seq[String]]): ParsedArgs = {
    val named = scala.collection.mutable.LinkedHashMap.empty[String, Expression]
    val positional = ArrayBuffer.empty[Expression]

    args.foreach { expr =>
      namedArgument(expr) match {
        case Some((key, value)) =>
          val normalized = normalizeName(key)
          if (named.contains(normalized)) {
            throw new IllegalArgumentException(
              s"Duplicate $functionName argument: $normalized")
          }
          named.put(normalized, value)
        case None =>
          positional += expr
      }
    }

    if (named.nonEmpty && positional.nonEmpty) {
      throw new IllegalArgumentException(
        s"$functionName does not support mixing named and positional arguments")
    }
    if (named.nonEmpty) {
      val unknown = named.keys.filterNot(allowedNames).toSeq.sorted
      if (unknown.nonEmpty) {
        val suffix = if (unknown.size == 1) "" else "s"
        throw new IllegalArgumentException(
          s"Unknown $functionName argument$suffix: ${unknown.mkString(", ")}. " +
            s"Allowed arguments: ${allowedNames.toSeq.sorted.mkString(", ")}")
      }
      aliasGroups.foreach { group =>
        val present = group.filter(named.contains)
        if (present.size > 1) {
          throw new IllegalArgumentException(
            s"$functionName arguments ${present.mkString("/")} are mutually exclusive")
        }
      }
      ParsedArgs(named.toMap)
    } else {
      if (positional.size > positionalNames.size) {
        throw new IllegalArgumentException(s"$functionName received too many positional arguments")
      }
      ParsedArgs(positionalNames.zip(positional).map { case (name, expr) => name -> expr }.toMap)
    }
  }

  private def requiredString(parsed: ParsedArgs, name: String): String =
    optionalString(parsed, name).getOrElse(throw new IllegalArgumentException(s"$name is required"))

  private def requiredFloatArray(parsed: ParsedArgs, name: String): Seq[java.lang.Float] =
    optionalFloatArray(parsed, name).getOrElse(
      throw new IllegalArgumentException(s"$name is required"))

  private def optionalString(parsed: ParsedArgs, name: String): Option[String] =
    parsed.get(name).map {
      case attr: UnresolvedAttribute => attr.name
      case expr => literalValue(expr) match {
          case value: org.apache.spark.unsafe.types.UTF8String => value.toString
          case value: String => value
          case null => null
          case other => other.toString
        }
    }

  private def optionalStringArray(parsed: ParsedArgs, name: String): Option[Seq[String]] =
    parsed.get(name).map(expr =>
      literalArray(expr).map {
        case value: org.apache.spark.unsafe.types.UTF8String => value.toString
        case value: String => value
        case other => other.toString
      })

  private def optionalFloatArray(parsed: ParsedArgs, name: String): Option[Seq[java.lang.Float]] =
    parsed.get(name).map(expr => literalArray(expr).map(toFloat))

  private def optionalInt(parsed: ParsedArgs, name: String): Option[Integer] =
    parsed.get(name).map { value =>
      val raw = literalValue(value)
      val number = toExactLong(raw, name)
      if (number < Int.MinValue || number > Int.MaxValue) {
        throw new IllegalArgumentException(
          s"$name must be an integer literal in Int range, got $raw")
      }
      Integer.valueOf(number.toInt)
    }

  private def optionalLong(parsed: ParsedArgs, name: String): Option[java.lang.Long] =
    parsed.get(name).map { value =>
      val raw = literalValue(value)
      java.lang.Long.valueOf(toExactLong(raw, name))
    }

  private def optionalFloat(parsed: ParsedArgs, name: String): Option[java.lang.Float] =
    parsed.get(name).map(value => toFloat(literalValue(value)))

  private def optionalBoolean(parsed: ParsedArgs, name: String): Option[java.lang.Boolean] =
    parsed.get(name).map(value =>
      java.lang.Boolean.valueOf(literalValue(value).asInstanceOf[Boolean]))

  private def literalArray(expr: Expression): Seq[Any] = expr match {
    case array: CreateArray => array.children.map(literalValue)
    case literal: Literal if literal.value == null => Seq.empty
    case other =>
      literalValue(other) match {
        case values: Seq[_] => values
        case values: Array[_] => values.toSeq
        case value =>
          throw new IllegalArgumentException(s"Expected array literal, got $value")
      }
  }

  private def literalValue(expr: Expression): Any = expr match {
    case literal: Literal => literal.value
    case array: CreateArray => array.children.map(literalValue)
    case other if other.foldable => other.eval(InternalRow.empty)
    case other =>
      throw new IllegalArgumentException(s"Argument must be a foldable literal: ${other.sql}")
  }

  private def toNumber(value: Any): Number = value match {
    case number: Number => number
    case decimal: org.apache.spark.sql.types.Decimal => decimal.toJavaBigDecimal
    case other => throw new IllegalArgumentException(s"Expected numeric literal, got $other")
  }

  private def toExactLong(value: Any, name: String): Long = {
    def invalid(cause: Throwable = null): IllegalArgumentException =
      new IllegalArgumentException(s"$name must be an integer literal, got $value", cause)

    val decimal =
      try {
        toNumber(value) match {
          case number: java.math.BigDecimal => number
          case number: java.math.BigInteger => new java.math.BigDecimal(number)
          case number: Number => new java.math.BigDecimal(number.toString)
        }
      } catch {
        case error: IllegalArgumentException =>
          throw invalid(error)
      }

    try {
      val exact = decimal.longValueExact()
      if (decimal.compareTo(java.math.BigDecimal.valueOf(exact)) == 0) {
        exact
      } else {
        throw invalid()
      }
    } catch {
      case error: ArithmeticException => throw invalid(error)
    }
  }

  private def toFloat(value: Any): java.lang.Float =
    java.lang.Float.valueOf(toNumber(value).floatValue())

  private def namedArgument(expr: Expression): Option[(String, Expression)] = {
    if (expr.getClass.getName != NamedArgumentExpressionClass) {
      None
    } else {
      val key = expr.getClass.getMethod("key").invoke(expr).asInstanceOf[String]
      val value = expr.getClass.getMethod("value").invoke(expr).asInstanceOf[Expression]
      Some((key, value))
    }
  }

  private def normalizeName(name: String): String =
    name.toLowerCase(Locale.ROOT)

  private def normalizeOutputColumns(columns: Seq[String]): Seq[String] =
    if (columns.exists(_ == "*")) {
      Seq.empty
    } else {
      columns
    }

  private def requestOutputColumns(
      baseSchema: StructType,
      columns: Seq[String],
      metricName: String): Seq[String] = {
    val normalizedColumns = normalizeOutputColumns(columns)
    if (normalizedColumns.isEmpty) {
      normalizedColumns
    } else {
      val resolvedColumns = normalizedColumns.map { column =>
        if (column.equalsIgnoreCase(metricName)) {
          metricName
        } else if (column.equalsIgnoreCase(RowIdColumn)) {
          RowIdColumn
        } else {
          findField(baseSchema, column).name
        }
      }
      if (resolvedColumns.exists(_.equalsIgnoreCase(metricName))) {
        resolvedColumns
      } else {
        resolvedColumns :+ metricName
      }
    }
  }

  private def hybridSideOutputColumns(
      baseSchema: StructType,
      columns: Seq[String],
      metricName: String): Seq[String] = {
    val normalizedColumns = normalizeOutputColumns(columns)
    if (normalizedColumns.isEmpty) {
      normalizedColumns
    } else {
      val resolvedColumns = normalizedColumns.flatMap { column =>
        if (isHybridMetricColumn(column) || column.equalsIgnoreCase(RowIdColumn)) {
          None
        } else {
          Some(findField(baseSchema, column).name)
        }
      }
      if (resolvedColumns.exists(_.equalsIgnoreCase(metricName))) {
        resolvedColumns
      } else {
        resolvedColumns :+ metricName
      }
    }
  }

  private def namespaceOutputColumns(columns: Seq[String]): Seq[String] =
    normalizeOutputColumns(columns).filterNot(_.equalsIgnoreCase(RowIdColumn))

  private def effectiveWithRowId(
      parsed: ParsedArgs,
      outputColumns: Seq[String]): Option[java.lang.Boolean] =
    if (normalizeOutputColumns(outputColumns).exists(_.equalsIgnoreCase(RowIdColumn))) {
      Some(java.lang.Boolean.TRUE)
    } else {
      optionalBoolean(parsed, "with_row_id")
    }

  private def outputSchema(
      baseSchema: StructType,
      columns: Seq[String],
      metricName: String,
      withRowId: Option[java.lang.Boolean]): StructType = {
    val normalizedColumns = normalizeOutputColumns(columns)
    val fields =
      if (normalizedColumns.isEmpty) {
        baseSchema.fields.toSeq
      } else {
        normalizedColumns.map { column =>
          if (column.equalsIgnoreCase(metricName)) {
            StructField(metricName, DataTypes.FloatType, nullable = true)
          } else if (column.equalsIgnoreCase(RowIdColumn)) {
            StructField(RowIdColumn, DataTypes.LongType, nullable = true)
          } else {
            findField(baseSchema, column)
          }
        }
      }
    val result = ArrayBuffer(fields: _*)
    if (!result.exists(_.name.equalsIgnoreCase(metricName))) {
      result += StructField(metricName, DataTypes.FloatType, nullable = true)
    }
    if (withRowId.contains(java.lang.Boolean.TRUE) &&
      !result.exists(_.name.equalsIgnoreCase(RowIdColumn))) {
      result += StructField(RowIdColumn, DataTypes.LongType, nullable = true)
    }
    new StructType(result.toArray)
  }

  private def hybridOutputSchema(
      baseSchema: StructType,
      columns: Seq[String],
      withRowId: Option[java.lang.Boolean]): StructType = {
    val normalizedColumns = normalizeOutputColumns(columns)
    val fields =
      if (normalizedColumns.isEmpty) {
        baseSchema.fields.toSeq
      } else {
        normalizedColumns.map { column =>
          if (column.equalsIgnoreCase(DistanceMetricColumn)) {
            StructField(DistanceMetricColumn, DataTypes.FloatType, nullable = true)
          } else if (column.equalsIgnoreCase(FtsScoreColumn)) {
            StructField(FtsScoreColumn, DataTypes.FloatType, nullable = true)
          } else if (column.equalsIgnoreCase(HybridScoreColumn)) {
            StructField(HybridScoreColumn, DataTypes.FloatType, nullable = false)
          } else if (column.equalsIgnoreCase(RowIdColumn)) {
            StructField(RowIdColumn, DataTypes.LongType, nullable = true)
          } else {
            findField(baseSchema, column)
          }
        }
      }
    val result = ArrayBuffer(fields: _*)
    if (!result.exists(_.name.equalsIgnoreCase(DistanceMetricColumn))) {
      result += StructField(DistanceMetricColumn, DataTypes.FloatType, nullable = true)
    }
    if (!result.exists(_.name.equalsIgnoreCase(FtsScoreColumn))) {
      result += StructField(FtsScoreColumn, DataTypes.FloatType, nullable = true)
    }
    if (!result.exists(_.name.equalsIgnoreCase(HybridScoreColumn))) {
      result += StructField(HybridScoreColumn, DataTypes.FloatType, nullable = false)
    }
    if (withRowId.contains(java.lang.Boolean.TRUE) &&
      !result.exists(_.name.equalsIgnoreCase(RowIdColumn))) {
      result += StructField(RowIdColumn, DataTypes.LongType, nullable = true)
    }
    new StructType(result.toArray)
  }

  private def isHybridMetricColumn(column: String): Boolean =
    column.equalsIgnoreCase(DistanceMetricColumn) ||
      column.equalsIgnoreCase(FtsScoreColumn) ||
      column.equalsIgnoreCase(HybridScoreColumn)

  private def findField(schema: StructType, column: String): StructField =
    schema.fields
      .find(_.name.equalsIgnoreCase(column))
      .getOrElse(throw new IllegalArgumentException(s"Unknown column '$column'"))

  private def resolveLanceTable(
      tableName: String,
      version: Option[java.lang.Long]): ResolvedLanceTable = {
    val spark = SparkSession.active
    val parts = spark.sessionState.sqlParser.parseMultipartIdentifier(tableName).toArray
    if (parts.isEmpty) {
      throw new IllegalArgumentException("table is required")
    }
    val catalogManager = spark.sessionState.catalogManager
    val (catalog, identifier) =
      if (parts.length >= 2 && isConfiguredCatalog(spark, parts.head)) {
        val catalog = catalogManager.catalog(parts.head)
        val identParts = parts.tail
        (catalog, Identifier.of(identParts.dropRight(1), identParts.last))
      } else {
        val namespace =
          if (parts.length > 1) parts.dropRight(1) else catalogManager.currentNamespace
        (catalogManager.currentCatalog, Identifier.of(namespace, parts.last))
      }

    val tableCatalog = catalog match {
      case tableCatalog: TableCatalog => tableCatalog
      case other =>
        throw new IllegalArgumentException(s"Catalog '${other.name()}' is not a table catalog")
    }

    val table =
      version
        .map(value => tableCatalog.loadTable(identifier, value.toString))
        .getOrElse(tableCatalog.loadTable(identifier))
    table match {
      case table: LanceDataset =>
        if (table.getNamespaceImpl == null || table.readOptions().getTableId == null) {
          throw new IllegalArgumentException(
            "Lance search table functions require namespace-backed Lance tables")
        }
        ResolvedLanceTable(tableCatalog, identifier, table)
      case other =>
        throw new IllegalArgumentException(
          s"Table '$tableName' is not a Lance table: ${other.getClass.getName}")
    }
  }

  private def isConfiguredCatalog(spark: SparkSession, name: String): Boolean =
    spark.sessionState.catalogManager.isCatalogRegistered(name) ||
      spark.conf.getOption(s"spark.sql.catalog.$name").isDefined

  private case class ParsedArgs(args: Map[String, Expression]) {
    def get(name: String): Option[Expression] = args.get(normalizeName(name))
  }

  private case class ResolvedLanceTable(
      catalog: TableCatalog,
      identifier: Identifier,
      table: LanceDataset)
}
