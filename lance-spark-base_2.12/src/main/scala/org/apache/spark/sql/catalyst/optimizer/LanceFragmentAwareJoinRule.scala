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
package org.apache.spark.sql.catalyst.optimizer

import org.apache.spark.internal.Logging
import org.apache.spark.sql.catalyst.expressions.{Alias, Attribute, AttributeReference, Cast, EqualNullSafe, EqualTo, Expression, NamedExpression}
import org.apache.spark.sql.catalyst.optimizer.BlobPlanUtils.LanceRelation
import org.apache.spark.sql.catalyst.plans.JoinType
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, CTERelationDef, CTERelationRef, Join, JoinHint, LogicalPlan, Project, RepartitionByExpression, Union}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.execution.datasources.v2.{DataSourceV2Relation, DataSourceV2ScanRelation}
import org.lance.spark.LanceDataset
import org.lance.spark.join.FragmentAwareJoinUtils
import org.lance.spark.read.LanceScan

import scala.collection.mutable
import scala.util.control.NonFatal

/**
 * Optimizer rule for fragment-aware joins on Lance tables.
 *
 * This rule detects joins on `_rowaddr` or `_rowid` columns and optimizes them by:
 * 1. Extracting fragment IDs from row addresses (`key >>> 32`)
 * 2. Repartitioning both sides by fragment ID
 * 3. Enabling co-located, shuffle-free joins
 *
 * Target join condition: `A.origin_row_id = B._rowid` or `A.origin_row_addr = B._rowaddr`
 *
 * Applicability by key type and stable row ID mode:
 *
 * 1. `_rowaddr` join keys:
 *    - `_rowaddr` always encodes `(fragment_id << 32) | row_index`, regardless of whether
 *      `enable_stable_row_ids` is enabled, so the optimization always applies.
 *
 * 2. `_rowid` join keys on non-stable row ID tables (`enable_stable_row_ids=false`):
 *    - `_rowid` equals `_rowaddr`, so fragment ID can be extracted directly via `_rowid >>> 32`.
 *    - The optimization applies.
 *
 * 3. `_rowid` join keys on stable row ID tables (`enable_stable_row_ids=true`):
 *    - `_rowid` is a logical ID and does NOT encode the fragment ID in its upper 32 bits.
 *    - The optimization is skipped whenever either side of the join key originates from `_rowid`
 *      on a table with stable row IDs enabled.
 */
case class LanceFragmentAwareJoinRule() extends Rule[LogicalPlan] with Logging {

  private val FRAGMENT_ID_COL = "_lance_frag_id"

  // Track which joins have been optimized using object identity
  private val optimizedJoins = mutable.WeakHashMap[Join, Boolean]()

  override def apply(plan: LogicalPlan): LogicalPlan = {
    val cteDefs: Map[Long, LogicalPlan] = plan.collect {
      case d: CTERelationDef => d.id -> d.child
    }.toMap

    plan.transformDown {
      case join @ Join(left, right, joinType, condition, hint) =>
        // Skip if already processed
        if (optimizedJoins.getOrElse(join, false)) {
          join
        } else if (isChildRepartitioned(left) || isChildRepartitioned(right)) {
          // Skip if children are already repartitioned by fragment ID
          join
        } else {
          condition match {
            case Some(expr) if canOptimizeJoin(expr, hint) =>
              val result =
                optimizeFragmentAwareJoin(join, left, right, joinType, expr, hint, cteDefs)
              result match {
                case Project(_, newJoin: Join) =>
                  optimizedJoins.put(newJoin, true)
                case _ =>
              }
              result
            case _ => join
          }
        }
    }
  }

  /**
   * Check if a child plan is already repartitioned by fragment ID.
   */
  private def isChildRepartitioned(plan: LogicalPlan): Boolean = {
    plan match {
      case r: RepartitionByExpression =>
        r.partitionExpressions.exists { expr =>
          expr.find {
            case a: AttributeReference => a.name == FRAGMENT_ID_COL
            case _ => false
          }.isDefined
        }
      case Project(_, child) => isChildRepartitioned(child)
      case _ => false
    }
  }

  /**
   * Check if a join can be optimized using fragment-aware strategy.
   */
  private def canOptimizeJoin(condition: Expression, hint: JoinHint): Boolean = {
    // Check if hint explicitly enables fragment-aware join
    val hasFragmentAwareHint = hint.leftHint.exists(h =>
      h.strategy.exists(
        _.toString.equalsIgnoreCase("FRAGMENT_AWARE_JOIN"))) || hint.rightHint.exists(h =>
      h.strategy.exists(_.toString.equalsIgnoreCase("FRAGMENT_AWARE_JOIN")))

    // Check if join condition involves _rowid or _rowaddr metadata column
    val hasRowIdJoin = condition.exists {
      case attr: AttributeReference =>
        FragmentAwareJoinUtils.isRowAddressOrIdColumn(attr.name)
      case _ => false
    }

    hasFragmentAwareHint || hasRowIdJoin
  }

  /**
   * Transform the join to use fragment-aware optimization.
   */
  private def optimizeFragmentAwareJoin(
      originalJoin: Join,
      left: LogicalPlan,
      right: LogicalPlan,
      joinType: JoinType,
      condition: Expression,
      hint: JoinHint,
      cteDefs: Map[Long, LogicalPlan]): LogicalPlan = {

    val joinKeys = findJoinKeyColumns(condition, left, right, cteDefs)

    if (joinKeys.isEmpty) {
      return originalJoin
    }

    val (leftKey, rightKey) = joinKeys.head

    // Add fragment ID extraction to both sides
    val leftWithFragId = addFragmentIdColumn(left, leftKey)
    val rightWithFragId = addFragmentIdColumn(right, rightKey)

    // Create repartitioned plans
    val leftFragIdExpr = leftWithFragId.output.find(_.name == FRAGMENT_ID_COL).get
    val leftRepartitioned = RepartitionByExpression(Seq(leftFragIdExpr), leftWithFragId, None)

    val rightFragIdExpr = rightWithFragId.output.find(_.name == FRAGMENT_ID_COL).get
    val rightRepartitioned = RepartitionByExpression(Seq(rightFragIdExpr), rightWithFragId, None)

    // Create new join with repartitioned inputs
    val newJoin = Join(leftRepartitioned, rightRepartitioned, joinType, Some(condition), hint)

    // Project to remove the temporary fragment ID column
    Project(originalJoin.output, newJoin)
  }

  /**
   * Find join key columns that can be used for fragment-aware optimization.
   */
  private def findJoinKeyColumns(
      condition: Expression,
      left: LogicalPlan,
      right: LogicalPlan,
      cteDefs: Map[Long, LogicalPlan]): Seq[(AttributeReference, AttributeReference)] = {

    val leftAttrs = left.outputSet
    val rightAttrs = right.outputSet

    def extractPair(
        l: AttributeReference,
        r: AttributeReference): Option[(AttributeReference, AttributeReference)] = {
      val ordered =
        if (leftAttrs.contains(l) && rightAttrs.contains(r)) Some((l, r))
        else if (leftAttrs.contains(r) && rightAttrs.contains(l)) Some((r, l))
        else None

      ordered.filter { case (leftAttr, rightAttr) =>
        val hasRowAddrOrId =
          FragmentAwareJoinUtils.isRowAddressOrIdColumn(leftAttr.name) ||
            FragmentAwareJoinUtils.isRowAddressOrIdColumn(rightAttr.name)
        hasRowAddrOrId &&
        !isStableRowIdAttribute(leftAttr, left, cteDefs) &&
        !isStableRowIdAttribute(rightAttr, right, cteDefs)
      }
    }

    condition.collect {
      case EqualTo(l: AttributeReference, r: AttributeReference) =>
        extractPair(l, r)
      case EqualNullSafe(l: AttributeReference, r: AttributeReference) =>
        extractPair(l, r)
    }.flatten
  }

  /**
   * Returns true if `attr` originates from a `_rowid` column on a Lance table with stable row IDs
   * enabled. Returns false for `_rowaddr` columns (which always encode the fragment ID) and for
   * non-stable Lance tables or non-Lance sources.
   */
  private def isStableRowIdAttribute(
      attr: Attribute,
      plan: LogicalPlan,
      cteDefs: Map[Long, LogicalPlan],
      visitedCtes: Set[Long] = Set.empty): Boolean = {
    plan match {
      case LanceRelation(rel, ds) =>
        val matched = (rel.output ++ rel.metadataOutput).find(_.exprId == attr.exprId)
        matched.exists { col =>
          FragmentAwareJoinUtils.isRowIdColumn(col.name) && hasStableRowIds(rel, ds)
        }

      case sr: DataSourceV2ScanRelation =>
        val matched =
          (sr.output ++ sr.relation.output ++ sr.relation.metadataOutput)
            .find(_.exprId == attr.exprId)
        matched.exists { col =>
          FragmentAwareJoinUtils.isRowIdColumn(col.name) && {
            sr.scan match {
              case scan: LanceScan => !scan.isRowIdRowAddress()
              case _ =>
                sr.relation.table match {
                  case ds: LanceDataset => hasStableRowIds(sr.relation, ds)
                  case _ => false
                }
            }
          }
        }

      case p: Project =>
        traceNamedExpressions(attr, p.projectList, p.child, cteDefs, visitedCtes)

      case agg: Aggregate =>
        traceNamedExpressions(attr, agg.aggregateExpressions, agg.child, cteDefs, visitedCtes)

      case u: Union =>
        val idx = u.output.indexWhere(_.exprId == attr.exprId)
        idx >= 0 && u.children.exists { child =>
          idx < child.output.size &&
          isStableRowIdAttribute(child.output(idx), child, cteDefs, visitedCtes)
        }

      case ref: CTERelationRef =>
        if (visitedCtes.contains(ref.cteId)) {
          false
        } else {
          val idx = ref.output.indexWhere(_.exprId == attr.exprId)
          cteDefs.get(ref.cteId).exists { cteChild =>
            idx >= 0 && idx < cteChild.output.size &&
            isStableRowIdAttribute(
              cteChild.output(idx),
              cteChild,
              cteDefs,
              visitedCtes + ref.cteId)
          }
        }

      case other =>
        other.children.exists { child =>
          (child.outputSet.contains(attr) || child.metadataOutput.exists(
            _.exprId == attr.exprId)) &&
          isStableRowIdAttribute(attr, child, cteDefs, visitedCtes)
        }
    }
  }

  private def traceNamedExpressions(
      attr: Attribute,
      expressions: Seq[NamedExpression],
      child: LogicalPlan,
      cteDefs: Map[Long, LogicalPlan],
      visitedCtes: Set[Long]): Boolean = {
    expressions.find(_.exprId == attr.exprId).exists {
      case a: Attribute =>
        isStableRowIdAttribute(a, child, cteDefs, visitedCtes)
      case Alias(expr, _) =>
        extractSourceAttrs(expr).exists(
          isStableRowIdAttribute(_, child, cteDefs, visitedCtes))
      case _ =>
        false
    }
  }

  private def extractSourceAttrs(expr: Expression): Seq[Attribute] = expr match {
    case a: Attribute => Seq(a)
    case Alias(child, _) => extractSourceAttrs(child)
    case c: Cast => extractSourceAttrs(c.child)
    case _ => Seq.empty
  }

  private def hasStableRowIds(rel: DataSourceV2Relation, ds: LanceDataset): Boolean = {
    try {
      ds.hasStableRowIds(rel.options)
    } catch {
      case NonFatal(e) =>
        logWarning(
          s"Could not determine whether Lance dataset '${ds.readOptions().getDatasetUri}' " +
            s"has stable row IDs; skipping fragment-aware join optimization for _rowid: " +
            s"${e.getMessage}")
        true
    }
  }

  /**
   * Add a virtual column that extracts fragment ID from a row ID column.
   */
  private def addFragmentIdColumn(
      plan: LogicalPlan,
      rowIdCol: AttributeReference): LogicalPlan = {

    val fragmentIdExpr = FragmentAwareJoinUtils.createFragmentIdExtractor(rowIdCol)
    val fragmentIdAlias = Alias(fragmentIdExpr, FRAGMENT_ID_COL)()

    Project(plan.output :+ fragmentIdAlias, plan)
  }
}
