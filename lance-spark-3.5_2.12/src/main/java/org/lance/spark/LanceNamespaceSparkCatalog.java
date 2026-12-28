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
package org.lance.spark;

import org.lance.spark.clustering.ClusteringDefinition;
import org.lance.spark.write.StagedCommit;

import org.apache.spark.sql.types.StructType;

import java.util.Map;

public class LanceNamespaceSparkCatalog extends BaseLanceNamespaceSparkCatalog {

  @Override
  public LanceDataset createDataset(
      LanceSparkReadOptions readOptions,
      StructType sparkSchema,
      Map<String, String> initialStorageOptions,
      String namespaceImpl,
      Map<String, String> namespaceProperties,
      boolean managedVersioning,
      String fileFormatVersion,
      Map<String, String> tableProperties,
      ClusteringDefinition clusteringDefinition,
      boolean hasStableRowIds) {
    return new LancePositionDeltaDataset(
        readOptions,
        sparkSchema,
        initialStorageOptions,
        namespaceImpl,
        namespaceProperties,
        managedVersioning,
        fileFormatVersion,
        tableProperties,
        clusteringDefinition,
        hasStableRowIds);
  }

  @Override
  public LanceDataset createStagedDataset(
      LanceSparkReadOptions readOptions,
      StructType sparkSchema,
      Map<String, String> initialStorageOptions,
      String namespaceImpl,
      Map<String, String> namespaceProperties,
      boolean managedVersioning,
      StagedCommit stagedCommit,
      String fileFormatVersion,
      Map<String, String> tableProperties,
      ClusteringDefinition clusteringDefinition) {
    return new LancePositionDeltaDataset(
        readOptions,
        sparkSchema,
        initialStorageOptions,
        namespaceImpl,
        namespaceProperties,
        managedVersioning,
        stagedCommit,
        fileFormatVersion,
        tableProperties,
        clusteringDefinition);
  }
}
