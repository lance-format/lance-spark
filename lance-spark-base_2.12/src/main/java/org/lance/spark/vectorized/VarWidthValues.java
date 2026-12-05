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
 * Reads var-width values, working around sliced arrays imported by Arrow Java before 18.3.0.
 *
 * <p>That importer sizes the data buffer of a sliced var-width array as {@code last - first} (the
 * first and last offsets) while the offsets still index from the start of the producer's buffer.
 * The bytes are valid, but the bounds-checked read throws once the first offset is not zero, which
 * happens when Lance applies a pushed offset. See lance-spark#689.
 *
 * <p>Values are read through {@code ArrowBuf}'s bounds-checked {@code getBytes}. Only a vector with
 * exactly that importer's buffer shape is read through the raw address, and then only after
 * checking that the value lies inside the slice.
 */
final class VarWidthValues {
  private VarWidthValues() {}

  static byte[] get(BaseVariableWidthVector vector, int rowId) {
    ArrowBuf offsets = vector.getOffsetBuffer();
    long width = BaseVariableWidthVector.OFFSET_WIDTH;
    return read(
        vector.getDataBuffer(),
        offsets.getInt(0),
        offsets.getInt(vector.getValueCount() * width),
        offsets.getInt(rowId * width),
        offsets.getInt((rowId + 1) * width));
  }

  static byte[] get(BaseLargeVariableWidthVector vector, int rowId) {
    ArrowBuf offsets = vector.getOffsetBuffer();
    long width = BaseLargeVariableWidthVector.OFFSET_WIDTH;
    return read(
        vector.getDataBuffer(),
        offsets.getLong(0),
        offsets.getLong(vector.getValueCount() * width),
        offsets.getLong(rowId * width),
        offsets.getLong((rowId + 1) * width));
  }

  private static byte[] read(ArrowBuf data, long first, long last, long start, long end) {
    if (end < start) {
      throw malformed(start, end, first, last);
    }
    byte[] bytes = new byte[Math.toIntExact(end - start)];
    long capacity = data.capacity();
    if (first > 0 && capacity < last && capacity == last - first) {
      // The importer took the producer's buffer address as is, so [first, last) is readable.
      if (start < first || end > last) {
        throw malformed(start, end, first, last);
      }
      Platform.copyMemory(
          null, data.memoryAddress() + start, bytes, Platform.BYTE_ARRAY_OFFSET, bytes.length);
    } else {
      data.getBytes(start, bytes, 0, bytes.length);
    }
    return bytes;
  }

  private static IllegalStateException malformed(long start, long end, long first, long last) {
    return new IllegalStateException(
        String.format(
            "Malformed var-width offsets: value [%d, %d) in a slice of [%d, %d)",
            start, end, first, last));
  }
}
