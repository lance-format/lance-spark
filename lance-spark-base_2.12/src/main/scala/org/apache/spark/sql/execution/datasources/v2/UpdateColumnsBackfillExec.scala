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
import org.apache.spark.sql.types.{BinaryType, DataType, MetadataBuilder, StructType}
import org.lance.spark.{LanceConstant, LanceDataset}
import org.lance.spark.utils.BlobUtils

/**
 * Execution plan for UPDATE COLUMNS FROM command.
 *
 * This updates existing columns in a Lance table by computing their values
 * from a source TABLE/VIEW. Only rows that match (by _rowaddr) are updated;
 * rows in source that don't exist in target are ignored.
 */
case class UpdateColumnsBackfillExec(
    catalog: TableCatalog,
    ident: Identifier,
    columnNames: Seq[String],
    query: LogicalPlan,
    writeOptions: Map[String, String] = Map.empty)
  extends LeafV2CommandExec {

  override def output: Seq[Attribute] = Seq.empty

  override protected def run(): Seq[InternalRow] = {
    val originalTable =
      LanceDataset.requireWritable(catalog.loadTable(ident), "UpdateColumnsBackfill")

    // Check the updated columns must exist
    val originalFields = originalTable.schema().fieldNames.toSet
    val missingFields = columnNames.filterNot(p => originalFields.contains(p))
    if (missingFields.nonEmpty) {
      throw new IllegalArgumentException(
        s"Can't update non-existent columns: ${missingFields.toList.mkString(", ")}")
    }

    val rowAddrAttr = query.output
      .find(p => LanceDataset.ROW_ADDRESS_COLUMN.name().equals(p.name))
      .getOrElse(
        throw new IllegalArgumentException(
          s"UPDATE COLUMNS source must include '${LanceDataset.ROW_ADDRESS_COLUMN.name()}'"))

    // Derive physical fragment routing from _rowaddr so a stored _fragid column cannot hijack
    // fragment distribution or collide with the routing key (including when updating _fragid).
    val needFields: Seq[NamedExpression] = query.output.filter(p =>
      columnNames.contains(p.name)
        || LanceDataset.ROW_ADDRESS_COLUMN.name().equals(p.name)) :+
      Alias(
        ShiftRightUnsigned(rowAddrAttr, Literal(32)),
        LanceConstant.BACKFILL_FRAGMENT_ID)()

    val actualQuery = Project(needFields, query)

    val writeSchema = UpdateColumnsBackfillExec.withTargetMetadataForUpdateColumns(
      actualQuery.schema,
      originalTable.schema(),
      columnNames)

    val relation = DataSourceV2Relation.create(
      new LanceDataset(
        originalTable.readOptions(),
        writeSchema,
        originalTable.getInitialStorageOptions,
        originalTable.getNamespaceImpl,
        originalTable.getNamespaceProperties,
        originalTable.getManagedVersioning,
        originalTable.getFileFormatVersion),
      Some(catalog),
      Some(ident))

    val append =
      AppendDataCompat.byPosition(
        relation,
        actualQuery,
        writeOptions + (LanceConstant.UPDATE_COLUMNS_KEY -> columnNames.mkString(",")))
    val qe = session.sessionState.executePlan(append)
    qe.assertCommandExecuted()

    Nil
  }
}

object UpdateColumnsBackfillExec {
  private[sql] def withTargetMetadataForUpdateColumns(
      sourceSchema: StructType,
      targetSchema: StructType,
      columnNames: Seq[String]): StructType = {
    val updateColumnSet = columnNames.toSet
    val targetFieldsByName = targetSchema.fields.map(field => field.name -> field).toMap

    StructType(sourceSchema.fields.map { sourceField =>
      targetFieldsByName.get(sourceField.name) match {
        case Some(targetField) if updateColumnSet.contains(sourceField.name) =>
          val metadata = new MetadataBuilder()
            .withMetadata(sourceField.metadata)
            .withMetadata(targetField.metadata)
            .build()
          // Blob v2 exposes a descriptor on read but accepts binary values on write.
          val targetDataType =
            if (BlobUtils.isBlobV2SparkField(targetField)) BinaryType else targetField.dataType
          require(
            DataType.equalsIgnoreNullability(sourceField.dataType, targetDataType),
            s"UPDATE COLUMNS source '${sourceField.name}' has type ${sourceField.dataType}, expected $targetDataType")
          sourceField.copy(
            dataType = targetDataType,
            nullable = targetField.nullable,
            metadata = metadata)
        case _ =>
          sourceField
      }
    })
  }
}
