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
import org.apache.spark.sql.catalyst.expressions.{Attribute, GenericInternalRow}
import org.apache.spark.sql.catalyst.plans.logical.{LanceNamedArgument, VacuumOutputType}
import org.apache.spark.sql.connector.catalog.{Identifier, TableCatalog}
import org.lance.cleanup.CleanupPolicy
import org.lance.spark.LanceDataset
import org.lance.spark.utils.Utils

import scala.collection.JavaConverters._

case class VacuumExec(
    catalog: TableCatalog,
    ident: Identifier,
    args: Seq[LanceNamedArgument]) extends LeafV2CommandExec {

  override def output: Seq[Attribute] = VacuumOutputType.SCHEMA

  private def buildPolicy(): CleanupPolicy = {
    val duplicateArgs = args.groupBy(_.name).collect {
      case (name, values) if values.size > 1 => name
    }.toSeq.sorted
    if (duplicateArgs.nonEmpty) {
      throw new IllegalArgumentException(
        s"Duplicate VACUUM options: ${duplicateArgs.mkString(", ")}")
    }

    val argsMap = args.map(t => (t.name, t)).toMap
    val supported = Set(
      "before_version",
      "before_timestamp_millis",
      "delete_unverified",
      "error_if_tagged_old_versions")
    val unsupported = argsMap.keySet.diff(supported).toSeq.sorted
    if (unsupported.nonEmpty) {
      throw new IllegalArgumentException(
        s"Unsupported VACUUM options: ${unsupported.mkString(", ")}")
    }

    val builder = CleanupPolicy.builder()
    argsMap.get("before_version").map(t => builder.withBeforeVersion(t.value.asInstanceOf[Long]))
    argsMap
      .get("before_timestamp_millis")
      .map(t => builder.withBeforeTimestampMillis(t.value.asInstanceOf[Long]))
    argsMap.get("delete_unverified").map(t =>
      builder.withDeleteUnverified(t.value.asInstanceOf[Boolean]))
    argsMap
      .get("error_if_tagged_old_versions")
      .map(t => builder.withErrorIfTaggedOldVersions(t.value.asInstanceOf[Boolean]))

    builder.build()
  }

  override protected def run(): Seq[InternalRow] = {
    val lanceDataset = LanceDataset.requireWritable(catalog.loadTable(ident), "Vacuum")

    val policy = buildPolicy()
    val readOptions = lanceDataset.readOptions()

    val stats = {
      val dataset = Utils.openDatasetBuilder(readOptions).build()
      try {
        dataset.cleanupWithPolicy(policy)
      } finally {
        dataset.close()
      }
    }

    Seq(new GenericInternalRow(Array[Any](
      stats.getBytesRemoved,
      stats.getOldVersions,
      stats.getDataFilesRemoved,
      stats.getTransactionFilesRemoved,
      stats.getIndexFilesRemoved,
      stats.getDeletionFilesRemoved,
      stats.getFailedDeletes)))
  }
}
