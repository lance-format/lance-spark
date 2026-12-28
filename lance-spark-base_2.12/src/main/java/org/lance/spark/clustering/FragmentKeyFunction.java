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

import org.lance.spark.LanceSparkWriteOptions;

import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.types.StructType;

import java.io.IOException;
import java.io.Serializable;
import java.util.Map;

/**
 * Gives each row a key; a write task starts a new fragment where the key changes. It is shipped to
 * the executors.
 */
public interface FragmentKeyFunction extends Serializable {

  /** Called once per write task, on the executor. */
  Evaluator open(
      StructType writeSchema,
      LanceSparkWriteOptions writeOptions,
      Map<String, String> initialStorageOptions);

  /** May hold rows back to compute keys in batches, but must emit every row, in input order. */
  interface Evaluator extends AutoCloseable {

    /** Takes the next row; {@code row} is reused after the call, so copy it to hold it back. */
    void write(InternalRow row, RowConsumer consumer) throws IOException;

    /** Hands over the rows held back. Called once the task has no more rows. */
    void flush(RowConsumer consumer) throws IOException;

    @Override
    void close();
  }

  /** Receives a row together with its key. */
  interface RowConsumer {
    void accept(InternalRow row, Object key) throws IOException;
  }
}
