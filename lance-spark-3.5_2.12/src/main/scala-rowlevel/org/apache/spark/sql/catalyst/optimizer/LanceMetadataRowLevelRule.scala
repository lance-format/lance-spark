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

import org.apache.spark.sql.catalyst.CatalystCompat.TreeNodeArgs
import org.apache.spark.sql.catalyst.analysis.{EliminateSubqueryAliases, ResolveRowLevelCommandAssignments, RewriteMergeIntoTable, RewriteUpdateTable}
import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeReference, Expression, MetadataAttribute}
import org.apache.spark.sql.catalyst.plans.logical.{Assignment, LogicalPlan, MergeIntoTable, UpdateTable}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.lance.spark.LanceDataset

/**
 * Works around SPARK-60667 in Spark releases prior to the upstream fix: when an UPDATE or MERGE
 * statement references a target metadata column (such as `_rowid`, `_rowaddr`, `_fragid`, or CDF
 * version columns), Spark's `AddMetadataColumns` widens the target relation's output with all
 * metadata columns before row-level rewriting runs. Subsequent assignment alignment then treats
 * every metadata column as a writable table column, forcing `_score` into the scan or failing
 * MERGE INSERT with missing assignments.
 *
 * Rewriting resolved UPDATE/MERGE plans referencing target metadata columns at the end of the
 * resolution iteration (after type coercion, and stripping any metadata columns already appended
 * to the target output) prevents the widened target from reaching assignment alignment.
 *
 * Must be injected after [[LanceBlobV2RowLevelResolutionRule]] so blob v2 targets are already
 * masked before rewriting.
 */
case class LanceMetadataRowLevelRule() extends Rule[LogicalPlan] {

  override def apply(plan: LogicalPlan): LogicalPlan = plan.resolveOperatorsDown {
    case u: UpdateTable if u.resolved && referencesTargetMetadata(u.table, u.expressions) =>
      val targetWidened = hasTargetMetadataInOutput(u.table)
      val stripped = u.withNewChildren(Seq(stripTargetMetadata(u.table)))
      val cleaned =
        if (targetWidened) {
          stripSynthesizedMetadataAssignments(stripped.asInstanceOf[UpdateTable])
        } else {
          stripped
        }
      RewriteUpdateTable(ResolveRowLevelCommandAssignments(cleaned))
    case m: MergeIntoTable
        if m.resolved && referencesTargetMetadata(m.targetTable, m.expressions) =>
      val cleaned = m.withNewChildren(Seq(stripTargetMetadata(m.targetTable), m.sourceTable))
      RewriteMergeIntoTable(ResolveRowLevelCommandAssignments(cleaned))
  }

  private def referencesTargetMetadata(
      target: LogicalPlan,
      expressions: Seq[Expression]): Boolean =
    findLanceTarget(target).exists { rel =>
      val targetMetadataIds =
        (rel.metadataOutput.map(_.exprId) ++
          rel.output.filter(isMetadataAttr).map(_.exprId)).toSet
      expressions.exists(_.references.exists(a => targetMetadataIds.contains(a.exprId)))
    }

  private def hasTargetMetadataInOutput(target: LogicalPlan): Boolean =
    findLanceTarget(target).exists(_.output.exists(isMetadataAttr))

  private def stripTargetMetadata(target: LogicalPlan): LogicalPlan = target.resolveOperators {
    case r: DataSourceV2Relation if isLanceTable(r) && r.output.exists(isMetadataAttr) =>
      val dataCols: Seq[AttributeReference] = r.output.filterNot(isMetadataAttr)
      r.withArg(_.output)(dataCols)
  }

  private def stripSynthesizedMetadataAssignments(u: UpdateTable): UpdateTable = {
    val filtered = u.assignments.filterNot {
      case Assignment(k: Attribute, v: Attribute) =>
        isMetadataAttr(k) && k.exprId == v.exprId
      case _ => false
    }
    if (filtered.size == u.assignments.size) u else u.withArg(_.assignments)(filtered)
  }

  private def findLanceTarget(target: LogicalPlan): Option[DataSourceV2Relation] =
    EliminateSubqueryAliases(target) match {
      case r: DataSourceV2Relation if isLanceTable(r) => Some(r)
      case _ => None
    }

  private def isLanceTable(r: DataSourceV2Relation): Boolean =
    r.table.isInstanceOf[LanceDataset] || r.table.isInstanceOf[RowLevelMaskedLanceTable]

  private def isMetadataAttr(attr: Attribute): Boolean =
    MetadataAttribute.isValid(attr.metadata)
}
