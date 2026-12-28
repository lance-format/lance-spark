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
package org.lance.spark.clustering;

import org.lance.CommitBuilder;
import org.lance.Dataset;
import org.lance.Transaction;
import org.lance.operation.Operation;
import org.lance.operation.UpdateConfig;
import org.lance.spark.LanceRef;
import org.lance.spark.LanceRuntime;
import org.lance.spark.LanceSparkReadOptions;
import org.lance.spark.LanceSparkWriteOptions;

import java.io.Serializable;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * A serializable handle to a table that providers open and commit through, on the driver or on
 * executors, with the table's storage options and namespace.
 */
public final class TableContext implements Serializable {
  private static final long serialVersionUID = 1L;

  private final LanceSparkReadOptions readOptions;
  private final Map<String, String> initialStorageOptions;
  private final String namespaceImpl;
  private final Map<String, String> namespaceProperties;
  private final boolean managedVersioning;

  /**
   * A version pinned in {@code readOptions} is dropped: the context is the table, not a version.
   */
  public TableContext(
      LanceSparkReadOptions readOptions,
      Map<String, String> initialStorageOptions,
      String namespaceImpl,
      Map<String, String> namespaceProperties,
      boolean managedVersioning) {
    LanceRef ref = readOptions.getRef();
    if (ref != null && ref.getVersionNumber().isPresent()) {
      readOptions =
          readOptions.withRef(ref.isBranch() ? LanceRef.ofBranch(ref.getBranchName().get()) : null);
    }
    this.readOptions = readOptions;
    // Copied: the maps a catalog hands out are not all serializable.
    this.initialStorageOptions =
        initialStorageOptions == null ? null : new HashMap<>(initialStorageOptions);
    this.namespaceImpl = namespaceImpl;
    this.namespaceProperties =
        namespaceProperties == null ? null : new HashMap<>(namespaceProperties);
    this.managedVersioning = managedVersioning;
  }

  /** The context of the table a write goes to. */
  public static TableContext forWrite(
      LanceSparkWriteOptions writeOptions,
      Map<String, String> initialStorageOptions,
      String namespaceImpl,
      Map<String, String> namespaceProperties,
      boolean managedVersioning) {
    return new TableContext(
        writeOptions.toReadOptions(),
        initialStorageOptions,
        namespaceImpl,
        namespaceProperties,
        managedVersioning);
  }

  /**
   * Commits {@code operation} on top of {@code base}, through the namespace when it manages the
   * table's versions. The caller closes the returned dataset.
   */
  public Dataset commit(Dataset base, Operation operation) {
    return execute(base, operation, null);
  }

  /**
   * Like {@link #commit(Dataset, Operation)}, and in the same commit makes {@code definitions} the
   * complete list of the table's clustering definitions; an empty list removes them all.
   */
  public Dataset commit(
      Dataset base, UpdateConfig operation, List<org.lance.ClusteringDefinition> definitions) {
    return execute(base, operation, definitions);
  }

  private Dataset execute(
      Dataset base, Operation operation, List<org.lance.ClusteringDefinition> definitions) {
    CommitBuilder builder =
        new CommitBuilder(base)
            .clusteringDefinitions(definitions)
            .writeParams(
                LanceRuntime.mergeStorageOptions(
                    readOptions.getStorageOptions(), initialStorageOptions));
    if (managedVersioning) {
      builder
          .namespaceClient(LanceRuntime.getOrCreateNamespace(namespaceImpl, namespaceProperties))
          .tableId(readOptions.getTableId())
          .namespaceClientManagedVersioning(true);
    }
    try (Transaction transaction =
        new Transaction.Builder().readVersion(base.version()).operation(operation).build()) {
      return builder.execute(transaction);
    }
  }
}
