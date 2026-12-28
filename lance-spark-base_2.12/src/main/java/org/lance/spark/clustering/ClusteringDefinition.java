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

import org.apache.spark.sql.types.StructType;

import java.util.Map;

/** The organization a create or replace statement gives a table. */
public interface ClusteringDefinition {

  /** Layout of the rows a CTAS or RTAS writes, or null when they need none. */
  WriteLayout layoutForWrite(StructType writeSchema, Map<String, String> writeOptions);

  /**
   * Applies the organization to the table once the statement has committed {@code current}, which
   * holds no clustering definition. A provider other than the built-in one registers one under its
   * name, see {@link TableContext#commit(Dataset, org.lance.operation.UpdateConfig,
   * java.util.List)}, since that is what the table is recognized by. Returns the dataset at the
   * version it leaves the table at; the caller closes it when it is not {@code current}.
   */
  Dataset register(TableContext table, Dataset current);
}
