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

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Alias, Attribute, Literal, NamedExpression, ShiftRightUnsigned}
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, Project}
import org.apache.spark.sql.connector.catalog._
import org.lance.spark.{LanceConstant, LanceDataset}
import org.lance.spark.utils.SchemaConverter

case class AddColumnsBackfillExec(
    catalog: TableCatalog,
    ident: Identifier,
    columnNames: Seq[String],
    query: LogicalPlan,
    writeOptions: Map[String, String] = Map.empty)
  extends LeafV2CommandExec {

  override def output: Seq[Attribute] = Seq.empty

  override protected def run(): Seq[InternalRow] = {
    val originalTable =
      LanceDataset.requireWritable(catalog.loadTable(ident), "AddColumnsBackfill")

    // Check the added columns must not exist
    val originalFields = originalTable.schema().fieldNames.toSet
    val existedFields = columnNames.filter(p => originalFields.contains(p))
    if (existedFields.nonEmpty) {
      throw new IllegalArgumentException(
        s"Can't add existed columns: ${existedFields.toList.mkString(", ")}")
    }

    val rowAddrAttr = query.output
      .find(p => LanceDataset.ROW_ADDRESS_COLUMN.name().equals(p.name))
      .getOrElse(
        throw new IllegalArgumentException(
          s"ADD COLUMNS source must include '${LanceDataset.ROW_ADDRESS_COLUMN.name()}'"))

    // Derive physical fragment routing from _rowaddr so a stored _fragid column cannot hijack
    // fragment distribution or collide with the routing key.
    val needFields: Seq[NamedExpression] = query.output.filter(p =>
      columnNames.contains(p.name)
        || LanceDataset.ROW_ADDRESS_COLUMN.name().equals(p.name)) :+
      Alias(
        ShiftRightUnsigned(rowAddrAttr, Literal(32)),
        LanceConstant.BACKFILL_FRAGMENT_ID)()

    val actualQuery = Project(needFields, query)

    val tableProperties = originalTable.configProperties()
    val backfillSchema = SchemaConverter.processSchemaWithProperties(
      actualQuery.schema,
      tableProperties,
      originalTable.getFileFormatVersion)

    val relation = DataSourceV2Relation.create(
      new LanceDataset(
        originalTable.readOptions(),
        backfillSchema,
        originalTable.getInitialStorageOptions,
        originalTable.getNamespaceImpl,
        originalTable.getNamespaceProperties,
        originalTable.getManagedVersioning,
        null,
        originalTable.getFileFormatVersion,
        tableProperties,
        null),
      Some(catalog),
      Some(ident))

    val append =
      AppendDataCompat.byPosition(
        relation,
        actualQuery,
        writeOptions + (LanceConstant.BACKFILL_COLUMNS_KEY -> columnNames.mkString(",")))
    val qe = session.sessionState.executePlan(append)
    qe.assertCommandExecuted()

    Nil
  }
}
