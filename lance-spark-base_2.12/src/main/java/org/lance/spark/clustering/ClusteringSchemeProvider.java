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
 * <p>An existing table belongs to the provider named by the newest {@link
 * org.lance.ClusteringDefinition} it holds. What else a provider keeps on a table belongs in the
 * table metadata, under keys that start with its name and a dot. Replacing the table removes both.
 * A provider must be installed in every session that writes to its tables: a session without it
 * takes them for plain tables, and gives a table replacing one of them keys only when the statement
 * names a provider.
 */
public interface ClusteringSchemeProvider {

  /**
   * Unique name a statement, catalog or session selects this provider by, and the provider name of
   * the clustering definitions it registers.
   */
  String name();

  /**
   * Returns the definition of a new table with keys. Throws if the keys are not supported; no other
   * provider is tried, and nothing has been created yet.
   */
  ClusteringDefinition define(
      StructType schema, Transform[] partitioning, Map<String, String> properties);

  /**
   * Returns the scheme of an existing table of this provider, or empty when it cannot tell how the
   * table is organized. It is asked whenever lance-spark opens such a table, so it should be cheap.
   * The snapshot is borrowed and stays open.
   */
  Optional<ClusteringScheme> load(TableContext table, Dataset snapshot);
}
