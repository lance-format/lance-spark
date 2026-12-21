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

import org.lance.Dataset;

import org.apache.spark.sql.connector.expressions.Transform;
import org.apache.spark.sql.types.StructType;

import java.util.Map;
import java.util.Optional;

/**
 * A way of organizing the data of Lance tables by their keys. Providers other than the built-in one
 * are found through {@link java.util.ServiceLoader} and selected by {@link #name()}.
 *
 * <p>What a provider keeps on a table to recognize it belongs in the table metadata, under keys
 * that start with its name and a dot: replacing the table removes those keys. A provider must be
 * installed in every session that writes to or replaces its tables: a session without it takes them
 * for plain tables and leaves those keys on a table it replaces.
 */
public interface ClusteringSchemeProvider {

  /** Unique name a statement, catalog or session selects this provider by. */
  String name();

  /**
   * Returns the definition of a new table with keys. Throws if the keys are not supported; no other
   * provider is tried, and nothing has been created yet.
   */
  ClusteringDefinition define(
      StructType schema, Transform[] partitioning, Map<String, String> properties);

  /**
   * Returns the scheme of an existing table, or empty when this provider does not organize it. It
   * is asked whenever lance-spark opens a table, so it should be cheap. The snapshot is borrowed
   * and stays open.
   */
  Optional<ClusteringScheme> load(TableContext table, Dataset snapshot);
}
