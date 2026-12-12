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
package org.lance.spark.read;

import org.lance.Dataset;
import org.lance.spark.LanceConstant;
import org.lance.spark.LanceSparkReadOptions;
import org.lance.spark.vectorized.LanceArrowColumnVector;

import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.ArrowReader;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/** Resolves an exact sample once so executor batches do not repeat offset-to-address mapping. */
public final class LanceSamplePlanner {
  private LanceSamplePlanner() {}

  public static long[] selectPositions(LanceSparkReadOptions options, long population) {
    return ExactKSampler$.MODULE$.sample(
        population, options.getSampleSize().longValue(), options.getSampleSeed());
  }

  /**
   * Resolves logical positions to row IDs on the pinned driver snapshot.
   *
   * <p>{@code takeRows} resolves stable row IDs through Lance's row-ID index. Without stable row
   * IDs it treats the input as physical row addresses, so the planner resolves {@code _rowaddr}
   * instead. Executor reads can then avoid walking fragment metadata for every batch.
   */
  public static long[] resolveRowIds(Dataset dataset, long[] positions) {
    if (positions.length == 0) {
      return new long[0];
    }

    List<Long> indices = new ArrayList<>(positions.length);
    for (long position : positions) {
      indices.add(position);
    }

    long[] rowIds = new long[positions.length];
    int offset = 0;
    boolean stableRowIds = dataset.hasStableRowIds();
    String lookupColumn = stableRowIds ? LanceConstant.ROW_ID : LanceConstant.ROW_ADDRESS;
    try (ArrowReader reader = dataset.take(indices, Collections.singletonList(lookupColumn))) {
      while (reader.loadNextBatch()) {
        VectorSchemaRoot root = reader.getVectorSchemaRoot();
        LanceArrowColumnVector ids =
            new LanceArrowColumnVector(root.getVector(lookupColumn), false);
        if (offset + root.getRowCount() > rowIds.length) {
          throw new IllegalStateException("Lance returned more row IDs than requested");
        }
        for (int row = 0; row < root.getRowCount(); row++) {
          rowIds[offset++] = ids.getLong(row);
        }
      }
    } catch (IOException e) {
      throw new UncheckedIOException("Failed to resolve exact-sample row IDs", e);
    }
    if (offset != rowIds.length) {
      throw new IllegalStateException(
          "Lance returned " + offset + " row IDs; expected " + rowIds.length);
    }
    return rowIds;
  }
}
