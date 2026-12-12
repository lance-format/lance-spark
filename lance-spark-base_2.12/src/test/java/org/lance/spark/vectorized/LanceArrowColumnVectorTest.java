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

import org.apache.arrow.c.ArrowArray;
import org.apache.arrow.c.ArrowSchema;
import org.apache.arrow.c.Data;
import org.apache.arrow.memory.ArrowBuf;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.DecimalVector;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.LargeVarCharVector;
import org.apache.arrow.vector.UInt8Vector;
import org.apache.arrow.vector.VarBinaryVector;
import org.apache.arrow.vector.complex.StructVector;
import org.apache.arrow.vector.ipc.message.ArrowFieldNode;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class LanceArrowColumnVectorTest {

  @Test
  public void uint64ValuesAboveLongMaxValueWrapInsteadOfThrowing() {
    Field field = Field.nullable("id", new ArrowType.Int(64, false));
    try (BufferAllocator allocator = new RootAllocator();
        UInt8Vector vector = (UInt8Vector) field.createVector(allocator)) {
      vector.allocateNew(3);
      vector.setSafe(0, Long.MIN_VALUE);
      vector.setSafe(1, -1L);
      vector.setNull(2);
      vector.setValueCount(3);

      LanceArrowColumnVector columnVector = new LanceArrowColumnVector(vector, false);

      assertEquals(Long.MIN_VALUE, columnVector.getLong(0));
      assertEquals(-1L, columnVector.getLong(1));
      assertTrue(columnVector.isNullAt(2));
      // getLongs is Spark's default loop over getLong, so it has to survive the null slot too.
      assertArrayEquals(new long[] {Long.MIN_VALUE, -1L, 0L}, columnVector.getLongs(0, 3));

      columnVector.close();
    }
  }

  @Test
  public void nonOwningCloseKeepsArrowReaderOwnedStructVectorsReusable() {
    Field structField =
        new Field(
            "metadata",
            FieldType.nullable(new ArrowType.Struct()),
            Arrays.asList(
                Field.nullable("field0", new ArrowType.Int(32, true)),
                Field.nullable("field1", new ArrowType.Int(32, true)),
                Field.nullable("field2", new ArrowType.Int(32, true)),
                Field.nullable("field3", new ArrowType.Int(32, true)),
                Field.nullable("field4", new ArrowType.Int(32, true)),
                Field.nullable("field5", new ArrowType.Int(32, true))));

    try (BufferAllocator allocator = new RootAllocator();
        StructVector vector = (StructVector) structField.createVector(allocator)) {
      LanceArrowColumnVector columnVector = new LanceArrowColumnVector(vector, false);

      columnVector.close();

      assertEquals(6, vector.getChildrenFromFields().size());
    }
  }

  @Test
  public void decimalPrecision18FastPathReadsValuesAndNulls() {
    int precision = 18;
    int scale = 2;
    BigDecimal positive = new BigDecimal("9999999999999999.99");
    BigDecimal negative = new BigDecimal("-1234567890123456.78");

    try (BufferAllocator allocator = new RootAllocator();
        DecimalVector vector = new DecimalVector("decimal", allocator, precision, scale)) {
      vector.allocateNew();
      vector.setSafe(0, positive);
      vector.setSafe(1, negative);
      vector.setNull(2);
      vector.setValueCount(3);

      LanceArrowColumnVector columnVector = new LanceArrowColumnVector(vector, false);

      assertTrue(columnVector.hasNull());
      assertEquals(1, columnVector.numNulls());
      assertFalse(columnVector.isNullAt(0));
      assertTrue(columnVector.isNullAt(2));
      assertEquals(positive, columnVector.getDecimal(0, precision, scale).toJavaBigDecimal());
      assertEquals(negative, columnVector.getDecimal(1, precision, scale).toJavaBigDecimal());
      assertNull(columnVector.getDecimal(2, precision, scale));
    }
  }

  @Test
  public void decimalOwningCloseReleasesUnderlyingVector() {
    int precision = 18;
    int scale = 2;
    try (BufferAllocator allocator = new RootAllocator()) {
      // closeVectorOnClose=true: the column vector owns the decimal vector and must release it on
      // close(). Regression guard — the decimal accessor was initially missing from close(), so an
      // owned decimal vector would leak. Not wrapped in try-with-resources here so that
      // columnVector.close() is the sole owner of the underlying buffer.
      DecimalVector vector = new DecimalVector("decimal", allocator, precision, scale);
      vector.allocateNew();
      vector.setSafe(0, new BigDecimal("1.23"));
      vector.setValueCount(1);

      LanceArrowColumnVector columnVector = new LanceArrowColumnVector(vector, true);
      assertTrue(allocator.getAllocatedMemory() > 0);

      columnVector.close();

      assertEquals(
          0,
          allocator.getAllocatedMemory(),
          "close() must release the owned decimal vector's buffers");
    }
  }

  @Test
  public void decimalPrecision1FastPathRoundTrips() {
    int precision = 1;
    int scale = 0;
    try (BufferAllocator allocator = new RootAllocator();
        DecimalVector vector = new DecimalVector("decimal", allocator, precision, scale)) {
      vector.allocateNew();
      vector.setSafe(0, new BigDecimal("7"));
      vector.setSafe(1, new BigDecimal("-9"));
      vector.setValueCount(2);

      LanceArrowColumnVector columnVector = new LanceArrowColumnVector(vector, false);

      assertEquals(
          new BigDecimal("7"), columnVector.getDecimal(0, precision, scale).toJavaBigDecimal());
      assertEquals(
          new BigDecimal("-9"), columnVector.getDecimal(1, precision, scale).toJavaBigDecimal());
    }
  }

  @Test
  public void decimalPrecisionGreaterThan18FallsBackToArrowObjectPath() {
    int precision = 19;
    int scale = 2;
    BigDecimal value = new BigDecimal("99999999999999999.99");

    try (BufferAllocator allocator = new RootAllocator();
        DecimalVector vector = new DecimalVector("decimal", allocator, precision, scale)) {
      vector.allocateNew();
      vector.setSafe(0, value);
      vector.setValueCount(1);

      LanceArrowColumnVector columnVector = new LanceArrowColumnVector(vector, false);

      assertFalse(columnVector.hasNull());
      assertEquals(0, columnVector.numNulls());
      assertEquals(value, columnVector.getDecimal(0, precision, scale).toJavaBigDecimal());
    }
  }

  // "SKIP" stands for bytes before the slice, so the slice's offsets start at 4.
  private static final byte[] SLICED_DATA = "SKIPhelloworld".getBytes(StandardCharsets.UTF_8);
  private static final byte[] HELLO = "hello".getBytes(StandardCharsets.UTF_8);
  private static final byte[] WORLD = "world".getBytes(StandardCharsets.UTF_8);

  @Test
  public void slicedVarWidthValuesImportedOverCDataReadCorrectly() {
    // Arrow Java before 18.3.0 imports this slice with an undersized data buffer (#689).
    try (BufferAllocator allocator = new RootAllocator();
        FieldVector binary =
            exportAndImport(allocator, load(new VarBinaryVector("v", allocator), 4, 14, 4, 9, 14));
        FieldVector largeString =
            exportAndImport(
                allocator, load(new LargeVarCharVector("v", allocator), 8, 14, 4, 9, 14))) {
      LanceArrowColumnVector binaryColumn = new LanceArrowColumnVector(binary, false);
      assertArrayEquals(HELLO, binaryColumn.getBinary(0));
      assertArrayEquals(WORLD, binaryColumn.getBinary(1));

      LanceArrowColumnVector stringColumn = new LanceArrowColumnVector(largeString, false);
      assertEquals("hello", stringColumn.getUTF8String(0).toString());
      assertEquals("world", stringColumn.getUTF8String(1).toString());
    }
  }

  @Test
  public void oldArrowSliceShapeReadsValuesAndRejectsOffsetsOutsideTheSlice() {
    // Data buffer sized last - first = 10 at the producer's address, like the pre-18.3 importer.
    try (BufferAllocator allocator = new RootAllocator();
        VarBinaryVector valid = load(new VarBinaryVector("v", allocator), 4, 10, 4, 9, 14);
        VarBinaryVector pastEnd = load(new VarBinaryVector("v", allocator), 4, 10, 4, 15, 14);
        VarBinaryVector beforeStart = load(new VarBinaryVector("v", allocator), 4, 10, 4, 2, 14)) {
      LanceArrowColumnVector validColumn = new LanceArrowColumnVector(valid, false);
      assertArrayEquals(HELLO, validColumn.getBinary(0));
      assertArrayEquals(WORLD, validColumn.getBinary(1));

      LanceArrowColumnVector pastEndColumn = new LanceArrowColumnVector(pastEnd, false);
      assertThrows(IllegalStateException.class, () -> pastEndColumn.getBinary(0));
      assertThrows(IllegalStateException.class, () -> pastEndColumn.getBinary(1));

      LanceArrowColumnVector beforeStartColumn = new LanceArrowColumnVector(beforeStart, false);
      assertThrows(IllegalStateException.class, () -> beforeStartColumn.getBinary(0));
      assertThrows(IllegalStateException.class, () -> beforeStartColumn.getBinary(1));
    }
  }

  @Test
  public void otherBufferShapesKeepArrowBoundsChecks() {
    try (BufferAllocator allocator = new RootAllocator();
        // Unsliced, with the last offset past the 14-byte buffer.
        VarBinaryVector unsliced = load(new VarBinaryVector("v", allocator), 4, 14, 0, 9, 20);
        // Sliced, but the buffer is neither the full size nor the pre-18.3 importer's size.
        VarBinaryVector shortSlice = load(new VarBinaryVector("v", allocator), 4, 12, 4, 9, 14)) {
      LanceArrowColumnVector unslicedColumn = new LanceArrowColumnVector(unsliced, false);
      assertThrows(IndexOutOfBoundsException.class, () -> unslicedColumn.getBinary(1));

      LanceArrowColumnVector shortSliceColumn = new LanceArrowColumnVector(shortSlice, false);
      assertArrayEquals(HELLO, shortSliceColumn.getBinary(0));
      assertThrows(IndexOutOfBoundsException.class, () -> shortSliceColumn.getBinary(1));
    }
  }

  /** Loads {@code vector} over the first {@code capacity} bytes of {@link #SLICED_DATA}. */
  private static <V extends FieldVector> V load(
      V vector, int offsetWidth, int capacity, long... offsets) {
    BufferAllocator allocator = vector.getAllocator();
    try (ArrowBuf data = allocator.buffer(SLICED_DATA.length);
        ArrowBuf offsetBuffer = allocator.buffer((long) offsets.length * offsetWidth)) {
      data.setBytes(0, SLICED_DATA);
      for (int i = 0; i < offsets.length; i++) {
        if (offsetWidth == 4) {
          offsetBuffer.setInt((long) i * offsetWidth, (int) offsets[i]);
        } else {
          offsetBuffer.setLong((long) i * offsetWidth, offsets[i]);
        }
      }
      vector.loadFieldBuffers(
          new ArrowFieldNode(offsets.length - 1, 0),
          Arrays.asList(allocator.getEmpty(), offsetBuffer, data.slice(0, capacity)));
    }
    return vector;
  }

  private static FieldVector exportAndImport(BufferAllocator allocator, FieldVector vector) {
    try (FieldVector source = vector;
        ArrowArray array = ArrowArray.allocateNew(allocator);
        ArrowSchema schema = ArrowSchema.allocateNew(allocator)) {
      Data.exportVector(allocator, source, null, array, schema);
      return Data.importVector(allocator, array, schema, null);
    }
  }
}
