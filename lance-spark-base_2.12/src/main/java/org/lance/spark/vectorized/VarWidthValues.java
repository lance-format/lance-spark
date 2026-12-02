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
package org.lance.spark.vectorized;

import org.apache.arrow.memory.ArrowBuf;
import org.apache.arrow.vector.BaseLargeVariableWidthVector;
import org.apache.arrow.vector.BaseVariableWidthVector;
import org.apache.spark.unsafe.Platform;

/**
 * Copies var-width values through the data buffer address rather than {@code ArrowBuf.getBytes}.
 *
 * <p>Arrow Java before 18.3.0 imports a sliced var-width array over the C Data interface with a
 * data buffer sized {@code end - start}, while the offsets still index from the original buffer
 * start. The bytes are valid, but the bounds-checked read throws once the first offset is not zero,
 * which happens when Lance applies a pushed filter or offset. See lance-spark#689.
 */
final class VarWidthValues {
  private VarWidthValues() {}

  static byte[] get(BaseVariableWidthVector vector, int rowId) {
    ArrowBuf offsets = vector.getOffsetBuffer();
    long width = BaseVariableWidthVector.OFFSET_WIDTH;
    return copy(
        vector.getDataBuffer(), offsets.getInt(rowId * width), offsets.getInt((rowId + 1) * width));
  }

  static byte[] get(BaseLargeVariableWidthVector vector, int rowId) {
    ArrowBuf offsets = vector.getOffsetBuffer();
    long width = BaseLargeVariableWidthVector.OFFSET_WIDTH;
    return copy(
        vector.getDataBuffer(),
        offsets.getLong(rowId * width),
        offsets.getLong((rowId + 1) * width));
  }

  private static byte[] copy(ArrowBuf data, long start, long end) {
    int length = Math.toIntExact(end - start);
    byte[] bytes = new byte[length];
    Platform.copyMemory(
        null, data.memoryAddress() + start, bytes, Platform.BYTE_ARRAY_OFFSET, length);
    return bytes;
  }
}
