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
import org.apache.spark.sql.catalyst.expressions.{Attribute, Exists, Expression, MetadataAttribute}
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, WriteDelta}
import org.apache.spark.sql.catalyst.rules.Rule
import org.lance.spark.LancePositionDeltaOperation

/**
 * Works around a Spark 4.2 bug in {@code RewriteMergeIntoTable.toGroupFilterCondition}: when a
 * MERGE condition references a target metadata column (such as {@code _rowid} or CDF version
 * columns), {@code toGroupFilterCondition} only wraps attributes in {@code relation.outputSet} in
 * {@code OuterReference}. Metadata attributes remain bare inside the {@code Exists} subquery's
 * {@code Filter} over the source plan, failing analysis with {@code MISSING_ATTRIBUTES}.
 *
 * Clearing {@code groupFilterCondition} on Lance {@code WriteDelta} nodes when it contains an
 * {@code Exists} subquery referencing an unresolved metadata attribute avoids the broken
 * group-filter hint while preserving full MERGE semantics.
 *
 * Must be injected as a resolution rule after [[LanceMetadataRowLevelRule]] so it covers both
 * Spark-rewritten and Lance-rewritten MERGE plans before {@code CheckAnalysis} runs.
 */
case class LanceWriteDeltaGroupFilterRule() extends Rule[LogicalPlan] {

  override def apply(plan: LogicalPlan): LogicalPlan = plan.transformDown {
    case w: WriteDelta
        if w.operation.isInstanceOf[LancePositionDeltaOperation] &&
          w.groupFilterCondition.exists(hasMetadataExistsSubquery) =>
      w.withArg(_.groupFilterCondition)(None)
  }

  private def hasMetadataExistsSubquery(expr: Expression): Boolean =
    expr.exists {
      case e: Exists =>
        e.plan.exists { node =>
          node.expressions.exists(_.exists {
            case attr: Attribute => MetadataAttribute.isValid(attr.metadata)
            case _ => false
          })
        }
      case _ => false
    }
}
