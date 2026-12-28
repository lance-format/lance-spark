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

import java.util.Collections;
import java.util.Map;

/** How the data of one table is organized. Returned by {@link ClusteringSchemeProvider#load}. */
public interface ClusteringScheme {

  /** Scheme of a plain table: no partitions and no write layout. */
  ClusteringScheme NONE =
      new ClusteringScheme() {
        @Override
        public Transform[] partitionKeys() {
          return new Transform[0];
        }

        @Override
        public WriteLayout layoutForWrite(
            StructType writeSchema, WriteKind kind, Map<String, String> writeOptions) {
          return null;
        }

        @Override
        public FragmentPartitions fragmentPartitions(Dataset snapshot) {
          return new FragmentPartitions(Collections.emptyList());
        }
      };

  /** Partition keys in the form {@link ClusteringSchemeProvider#define} takes; empty when none. */
  Transform[] partitionKeys();

  /** Layout of the rows a write adds, or null when they need none. */
  WriteLayout layoutForWrite(
      StructType writeSchema, WriteKind kind, Map<String, String> writeOptions);

  /** Partition values per fragment of {@code snapshot}, which is borrowed and stays open. */
  FragmentPartitions fragmentPartitions(Dataset snapshot);
}
