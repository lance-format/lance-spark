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

import org.lance.spark.utils.BlobUtils;

import org.apache.arrow.memory.ArrowBuf;
import org.apache.arrow.vector.DateMilliVector;
import org.apache.arrow.vector.DecimalVector;
import org.apache.arrow.vector.FixedSizeBinaryVector;
import org.apache.arrow.vector.LargeVarBinaryVector;
import org.apache.arrow.vector.LargeVarCharVector;
import org.apache.arrow.vector.TimeMicroVector;
import org.apache.arrow.vector.TimeMilliVector;
import org.apache.arrow.vector.TimeNanoVector;
import org.apache.arrow.vector.TimeSecVector;
import org.apache.arrow.vector.TimeStampMilliTZVector;
import org.apache.arrow.vector.TimeStampMilliVector;
import org.apache.arrow.vector.TimeStampNanoTZVector;
import org.apache.arrow.vector.TimeStampNanoVector;
import org.apache.arrow.vector.TimeStampSecTZVector;
import org.apache.arrow.vector.TimeStampSecVector;
import org.apache.arrow.vector.UInt1Vector;
import org.apache.arrow.vector.UInt2Vector;
import org.apache.arrow.vector.UInt4Vector;
import org.apache.arrow.vector.UInt8Vector;
import org.apache.arrow.vector.ValueVector;
import org.apache.arrow.vector.VarBinaryVector;
import org.apache.arrow.vector.complex.FixedSizeListVector;
import org.apache.arrow.vector.complex.LargeListVector;
import org.apache.arrow.vector.complex.ListVector;
import org.apache.arrow.vector.complex.MapVector;
import org.apache.arrow.vector.complex.StructVector;
import org.apache.spark.sql.types.ArrayType;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.Decimal;
import org.apache.spark.sql.types.MapType;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.util.LanceArrowUtils;
import org.apache.spark.sql.vectorized.ArrowColumnVector;
import org.apache.spark.sql.vectorized.ColumnVector;
import org.apache.spark.sql.vectorized.ColumnarArray;
import org.apache.spark.sql.vectorized.ColumnarMap;
import org.apache.spark.unsafe.types.UTF8String;

public class LanceArrowColumnVector extends ColumnVector {
  private UInt1Accessor uInt1Accessor;
  private UInt2Accessor uInt2Accessor;
  private UInt4Accessor uInt4Accessor;
  private UInt8Accessor uInt8Accessor;
  private FixedSizeBinaryAccessor fixedSizeBinaryAccessor;
  private FixedSizeListAccessor fixedSizeListAccessor;
  private BlobStructAccessor blobStructAccessor;
  private LanceArrayAccessor arrayAccessor;
  private LanceMapAccessor mapAccessor;
  private LanceLargeArrayAccessor largeArrayAccessor;
  private LargeVarCharAccessor largeVarCharAccessor;
  private LargeVarBinaryAccessor largeVarBinaryAccessor;
  private VarBinaryAccessor varBinaryAccessor;
  private Float2Accessor float2Accessor;
  private DateMilliAccessor dateMilliAccessor;
  private TimestampUnitAccessor timestampUnitAccessor;
  private TimeUnitAccessor timeUnitAccessor;
  private LanceStructAccessor structAccessor;
  private LanceDecimalAccessor decimalAccessor;
  private ArrowColumnVector arrowColumnVector;
  private final boolean closeVectorOnClose;

  public LanceArrowColumnVector(ValueVector vector) {
    this(vector, true, null);
  }

  public LanceArrowColumnVector(ValueVector vector, boolean closeVectorOnClose) {
    this(vector, closeVectorOnClose, null);
  }

  public LanceArrowColumnVector(
      ValueVector vector, boolean closeVectorOnClose, StructField sparkField) {
    super(reportedSparkType(vector, sparkField));
    this.closeVectorOnClose = closeVectorOnClose;
    // Schema-aware nested projection (#499). Lance's native scan does not push down nested struct
    // projection, so a StructVector always carries its on-disk children in physical order. When the
    // Spark field is a plain (non-blob) struct, list or map, bind it through the Spark type so a
    // pruned or reordered struct reads correctly at any depth. Blob v2 descriptor columns keep the
    // by-ordinal binding handled in initFromVector.
    if (sparkField != null
        && !BlobUtils.isBlobV2SparkField(sparkField)
        && initFromSparkType(vector, sparkField.dataType())) {
      return;
    }
    initFromVector(vector, sparkField);
  }

  public LanceArrowColumnVector(ValueVector vector, DataType sparkType) {
    this(vector, sparkType, true);
  }

  /**
   * Schema-aware constructor. When {@code sparkType} describes a struct, list or map vector (other
   * than a blob struct), struct children are bound by name in {@code sparkType}'s field order, and
   * list elements and map keys and values through the Spark element, key and value types, at any
   * depth, rather than by physical Arrow ordinal. This lets the same Arrow vector serve a pruned or
   * reordered Spark schema correctly (see GitHub issue #499).
   *
   * <p>For all other vector / type combinations the dispatch is identical to the single-argument
   * constructor; {@code sparkType} only changes the reported {@link #dataType()}.
   *
   * <p>{@code closeVectorOnClose} controls whether {@link #close()} releases the underlying Arrow
   * vector; pass {@code false} when the vector is reused across batches (see GitHub issue #545).
   */
  public LanceArrowColumnVector(
      ValueVector vector, DataType sparkType, boolean closeVectorOnClose) {
    super(sparkType);
    this.closeVectorOnClose = closeVectorOnClose;
    if (!initFromSparkType(vector, sparkType)) {
      initFromVector(vector, null);
    }
  }

  /**
   * Binds a plain struct, list or map vector through {@code sparkType}: struct children by name in
   * the Spark field order, and list elements and map keys and values through the Spark element, key
   * and value types, so the binding follows the Spark type to any depth (#499). Returns false,
   * binding nothing, when {@code vector} is not a container that {@code sparkType} describes.
   */
  private boolean initFromSparkType(ValueVector vector, DataType sparkType) {
    if (!bindsThroughSparkType(vector, sparkType)) {
      return false;
    }
    if (sparkType instanceof StructType) {
      structAccessor = new LanceStructAccessor((StructVector) vector, (StructType) sparkType);
    } else if (sparkType instanceof MapType) {
      MapType mapType = (MapType) sparkType;
      mapAccessor =
          new LanceMapAccessor((MapVector) vector, mapType.keyType(), mapType.valueType());
    } else {
      DataType elementType = ((ArrayType) sparkType).elementType();
      if (vector instanceof ListVector) {
        arrayAccessor = new LanceArrayAccessor((ListVector) vector, elementType);
      } else if (vector instanceof LargeListVector) {
        largeArrayAccessor = new LanceLargeArrayAccessor((LargeListVector) vector, elementType);
      } else {
        fixedSizeListAccessor =
            new FixedSizeListAccessor((FixedSizeListVector) vector, elementType);
      }
    }
    return true;
  }

  /** True when {@code vector} is a plain struct, list or map that {@code sparkType} describes. */
  private static boolean bindsThroughSparkType(ValueVector vector, DataType sparkType) {
    if (sparkType instanceof StructType) {
      return vector instanceof StructVector && !BlobUtils.isBlobArrowField(vector.getField());
    }
    if (sparkType instanceof MapType) {
      return vector instanceof MapVector;
    }
    if (sparkType instanceof ArrayType) {
      // MapVector extends ListVector; a map never binds as an array.
      return (vector instanceof ListVector && !(vector instanceof MapVector))
          || vector instanceof LargeListVector
          || vector instanceof FixedSizeListVector;
    }
    return false;
  }

  private void initFromVector(ValueVector vector, StructField sparkField) {
    if (vector instanceof UInt1Vector) {
      uInt1Accessor = new UInt1Accessor((UInt1Vector) vector);
    } else if (vector instanceof UInt2Vector) {
      uInt2Accessor = new UInt2Accessor((UInt2Vector) vector);
    } else if (vector instanceof UInt4Vector) {
      uInt4Accessor = new UInt4Accessor((UInt4Vector) vector);
    } else if (vector instanceof UInt8Vector) {
      uInt8Accessor = new UInt8Accessor((UInt8Vector) vector);
    } else if (vector instanceof FixedSizeBinaryVector) {
      fixedSizeBinaryAccessor = new FixedSizeBinaryAccessor((FixedSizeBinaryVector) vector);
    } else if (vector instanceof FixedSizeListVector) {
      fixedSizeListAccessor = new FixedSizeListAccessor((FixedSizeListVector) vector);
    } else if (vector instanceof StructVector && BlobUtils.isBlobV2SparkField(sparkField)) {
      structAccessor = new LanceStructAccessor((StructVector) vector);
    } else if (vector instanceof StructVector && BlobUtils.isBlobArrowField(vector.getField())) {
      blobStructAccessor = new BlobStructAccessor((StructVector) vector);
    } else if (vector instanceof StructVector) {
      structAccessor = new LanceStructAccessor((StructVector) vector);
    } else if (vector instanceof MapVector) {
      mapAccessor = new LanceMapAccessor((MapVector) vector);
    } else if (vector instanceof ListVector) {
      arrayAccessor = new LanceArrayAccessor((ListVector) vector);
    } else if (vector instanceof LargeListVector) {
      largeArrayAccessor = new LanceLargeArrayAccessor((LargeListVector) vector);
    } else if (vector instanceof LargeVarCharVector) {
      largeVarCharAccessor = new LargeVarCharAccessor((LargeVarCharVector) vector);
    } else if (vector instanceof LargeVarBinaryVector) {
      largeVarBinaryAccessor = new LargeVarBinaryAccessor((LargeVarBinaryVector) vector);
    } else if (vector instanceof VarBinaryVector) {
      varBinaryAccessor = new VarBinaryAccessor((VarBinaryVector) vector);
    } else if (vector instanceof TimeStampSecVector) {
      timestampUnitAccessor =
          new TimestampUnitAccessor((TimeStampSecVector) vector, 1_000_000L, 1L);
    } else if (vector instanceof TimeStampSecTZVector) {
      timestampUnitAccessor =
          new TimestampUnitAccessor((TimeStampSecTZVector) vector, 1_000_000L, 1L);
    } else if (vector instanceof TimeStampMilliVector) {
      timestampUnitAccessor = new TimestampUnitAccessor((TimeStampMilliVector) vector, 1_000L, 1L);
    } else if (vector instanceof TimeStampMilliTZVector) {
      timestampUnitAccessor =
          new TimestampUnitAccessor((TimeStampMilliTZVector) vector, 1_000L, 1L);
    } else if (vector instanceof TimeStampNanoVector) {
      timestampUnitAccessor = new TimestampUnitAccessor((TimeStampNanoVector) vector, 1L, 1_000L);
    } else if (vector instanceof TimeStampNanoTZVector) {
      timestampUnitAccessor = new TimestampUnitAccessor((TimeStampNanoTZVector) vector, 1L, 1_000L);
    } else if (vector instanceof TimeNanoVector) {
      // Spark 4.1 TimeType stores nanos internally; Arrow TimeNano also nanos
      timeUnitAccessor = new TimeUnitAccessor((TimeNanoVector) vector, 1L, 1L);
    } else if (vector instanceof TimeMicroVector) {
      // Arrow TimeMicro stores micros; Spark expects nanos → multiply by 1_000
      timeUnitAccessor = new TimeUnitAccessor((TimeMicroVector) vector, 1_000L, 1L);
    } else if (vector instanceof TimeMilliVector) {
      // Arrow TimeMilli stores millis; Spark expects nanos → multiply by 1_000_000
      timeUnitAccessor = new TimeUnitAccessor((TimeMilliVector) vector, 1_000_000L, 1L);
    } else if (vector instanceof TimeSecVector) {
      // Arrow TimeSec stores seconds; Spark expects nanos → multiply by 1_000_000_000
      timeUnitAccessor = new TimeUnitAccessor((TimeSecVector) vector, 1_000_000_000L, 1L);
    } else if (vector instanceof DateMilliVector) {
      dateMilliAccessor = new DateMilliAccessor((DateMilliVector) vector);
    } else if (vector instanceof DecimalVector) {
      decimalAccessor = new LanceDecimalAccessor((DecimalVector) vector);
    } else if (vector.getClass().getName().equals("org.apache.arrow.vector.Float2Vector")) {
      // Float2Vector is only available in Arrow 18+ (Spark 4.0+).
      // Use class name check to avoid compile-time dependency.
      float2Accessor = new Float2Accessor(vector);
    } else {
      arrowColumnVector = new ArrowColumnVector(vector);
    }
  }

  @Override
  public void close() {
    if (!closeVectorOnClose) {
      return;
    }
    if (uInt1Accessor != null) {
      uInt1Accessor.close();
    }
    if (uInt2Accessor != null) {
      uInt2Accessor.close();
    }
    if (uInt4Accessor != null) {
      uInt4Accessor.close();
    }
    if (uInt8Accessor != null) {
      uInt8Accessor.close();
    }
    if (fixedSizeBinaryAccessor != null) {
      fixedSizeBinaryAccessor.close();
    }
    if (fixedSizeListAccessor != null) {
      fixedSizeListAccessor.close();
    }
    if (blobStructAccessor != null) {
      blobStructAccessor.close();
    }
    if (arrayAccessor != null) {
      arrayAccessor.close();
    }
    if (mapAccessor != null) {
      mapAccessor.close();
    }
    if (largeArrayAccessor != null) {
      largeArrayAccessor.close();
    }
    if (largeVarBinaryAccessor != null) {
      largeVarBinaryAccessor.close();
    }
    if (varBinaryAccessor != null) {
      varBinaryAccessor.close();
    }
    if (largeVarCharAccessor != null) {
      largeVarCharAccessor.close();
    }
    if (float2Accessor != null) {
      float2Accessor.close();
    }
    if (dateMilliAccessor != null) {
      dateMilliAccessor.close();
    }
    if (timestampUnitAccessor != null) {
      timestampUnitAccessor.close();
    }
    if (timeUnitAccessor != null) {
      timeUnitAccessor.close();
    }
    if (structAccessor != null) {
      structAccessor.close();
    }
    if (decimalAccessor != null) {
      decimalAccessor.close();
    }
    if (arrowColumnVector != null) {
      arrowColumnVector.close();
    }
  }

  @Override
  public boolean hasNull() {
    if (uInt1Accessor != null) {
      return uInt1Accessor.getNullCount() > 0;
    }
    if (uInt2Accessor != null) {
      return uInt2Accessor.getNullCount() > 0;
    }
    if (uInt4Accessor != null) {
      return uInt4Accessor.getNullCount() > 0;
    }
    if (uInt8Accessor != null) {
      return uInt8Accessor.getNullCount() > 0;
    }
    if (fixedSizeBinaryAccessor != null) {
      return fixedSizeBinaryAccessor.getNullCount() > 0;
    }
    if (fixedSizeListAccessor != null) {
      return fixedSizeListAccessor.getNullCount() > 0;
    }
    if (blobStructAccessor != null) {
      return blobStructAccessor.getNullCount() > 0;
    }
    if (arrayAccessor != null) {
      return arrayAccessor.getNullCount() > 0;
    }
    if (mapAccessor != null) {
      return mapAccessor.getNullCount() > 0;
    }
    if (largeArrayAccessor != null) {
      return largeArrayAccessor.getNullCount() > 0;
    }
    if (largeVarBinaryAccessor != null) {
      return largeVarBinaryAccessor.getNullCount() > 0;
    }
    if (varBinaryAccessor != null) {
      return varBinaryAccessor.getNullCount() > 0;
    }
    if (largeVarCharAccessor != null) {
      return largeVarCharAccessor.getNullCount() > 0;
    }
    if (float2Accessor != null) {
      return float2Accessor.getNullCount() > 0;
    }
    if (dateMilliAccessor != null) {
      return dateMilliAccessor.getNullCount() > 0;
    }
    if (timestampUnitAccessor != null) {
      return timestampUnitAccessor.getNullCount() > 0;
    }
    if (timeUnitAccessor != null) {
      return timeUnitAccessor.getNullCount() > 0;
    }
    if (structAccessor != null) {
      return structAccessor.getNullCount() > 0;
    }
    if (decimalAccessor != null) {
      return decimalAccessor.getNullCount() > 0;
    }
    if (arrowColumnVector != null) {
      return arrowColumnVector.hasNull();
    }
    return false;
  }

  @Override
  public int numNulls() {
    if (uInt1Accessor != null) {
      return uInt1Accessor.getNullCount();
    }
    if (uInt2Accessor != null) {
      return uInt2Accessor.getNullCount();
    }
    if (uInt4Accessor != null) {
      return uInt4Accessor.getNullCount();
    }
    if (uInt8Accessor != null) {
      return uInt8Accessor.getNullCount();
    }
    if (fixedSizeBinaryAccessor != null) {
      return fixedSizeBinaryAccessor.getNullCount();
    }
    if (fixedSizeListAccessor != null) {
      return fixedSizeListAccessor.getNullCount();
    }
    if (blobStructAccessor != null) {
      return blobStructAccessor.getNullCount();
    }
    if (arrayAccessor != null) {
      return arrayAccessor.getNullCount();
    }
    if (mapAccessor != null) {
      return mapAccessor.getNullCount();
    }
    if (largeArrayAccessor != null) {
      return largeArrayAccessor.getNullCount();
    }
    if (largeVarBinaryAccessor != null) {
      return largeVarBinaryAccessor.getNullCount();
    }
    if (varBinaryAccessor != null) {
      return varBinaryAccessor.getNullCount();
    }
    if (largeVarCharAccessor != null) {
      return largeVarCharAccessor.getNullCount();
    }
    if (float2Accessor != null) {
      return float2Accessor.getNullCount();
    }
    if (dateMilliAccessor != null) {
      return dateMilliAccessor.getNullCount();
    }
    if (timestampUnitAccessor != null) {
      return timestampUnitAccessor.getNullCount();
    }
    if (timeUnitAccessor != null) {
      return timeUnitAccessor.getNullCount();
    }
    if (structAccessor != null) {
      return structAccessor.getNullCount();
    }
    if (decimalAccessor != null) {
      return decimalAccessor.getNullCount();
    }
    if (arrowColumnVector != null) {
      return arrowColumnVector.numNulls();
    }
    return 0;
  }

  @Override
  public boolean isNullAt(int rowId) {
    if (uInt1Accessor != null) {
      return uInt1Accessor.isNullAt(rowId);
    }
    if (uInt2Accessor != null) {
      return uInt2Accessor.isNullAt(rowId);
    }
    if (uInt4Accessor != null) {
      return uInt4Accessor.isNullAt(rowId);
    }
    if (uInt8Accessor != null) {
      return uInt8Accessor.isNullAt(rowId);
    }
    if (fixedSizeBinaryAccessor != null) {
      return fixedSizeBinaryAccessor.isNullAt(rowId);
    }
    if (fixedSizeListAccessor != null) {
      return fixedSizeListAccessor.isNullAt(rowId);
    }
    if (blobStructAccessor != null) {
      return blobStructAccessor.isNullAt(rowId);
    }
    if (arrayAccessor != null) {
      return arrayAccessor.isNullAt(rowId);
    }
    if (mapAccessor != null) {
      return mapAccessor.isNullAt(rowId);
    }
    if (largeArrayAccessor != null) {
      return largeArrayAccessor.isNullAt(rowId);
    }
    if (largeVarBinaryAccessor != null) {
      return largeVarBinaryAccessor.isNullAt(rowId);
    }
    if (varBinaryAccessor != null) {
      return varBinaryAccessor.isNullAt(rowId);
    }
    if (largeVarCharAccessor != null) {
      return largeVarCharAccessor.isNullAt(rowId);
    }
    if (float2Accessor != null) {
      return float2Accessor.isNullAt(rowId);
    }
    if (dateMilliAccessor != null) {
      return dateMilliAccessor.isNullAt(rowId);
    }
    if (timestampUnitAccessor != null) {
      return timestampUnitAccessor.isNullAt(rowId);
    }
    if (timeUnitAccessor != null) {
      return timeUnitAccessor.isNullAt(rowId);
    }
    if (structAccessor != null) {
      return structAccessor.isNullAt(rowId);
    }
    if (decimalAccessor != null) {
      return decimalAccessor.isNullAt(rowId);
    }
    if (arrowColumnVector != null) {
      return arrowColumnVector.isNullAt(rowId);
    }
    return false;
  }

  @Override
  public boolean getBoolean(int rowId) {
    if (arrowColumnVector != null) {
      return arrowColumnVector.getBoolean(rowId);
    }
    return false;
  }

  @Override
  public byte getByte(int rowId) {
    if (arrowColumnVector != null) {
      return arrowColumnVector.getByte(rowId);
    }
    return 0;
  }

  @Override
  public short getShort(int rowId) {
    if (uInt1Accessor != null) {
      return uInt1Accessor.getShort(rowId);
    }
    if (arrowColumnVector != null) {
      return arrowColumnVector.getShort(rowId);
    }
    return 0;
  }

  @Override
  public int getInt(int rowId) {
    if (uInt2Accessor != null) {
      return uInt2Accessor.getInt(rowId);
    }
    if (dateMilliAccessor != null) {
      return dateMilliAccessor.getInt(rowId);
    }
    if (arrowColumnVector != null) {
      return arrowColumnVector.getInt(rowId);
    }
    return 0;
  }

  @Override
  public long getLong(int rowId) {
    if (uInt4Accessor != null) {
      return uInt4Accessor.getLong(rowId);
    }
    if (uInt8Accessor != null) {
      return uInt8Accessor.getLong(rowId);
    }
    if (timestampUnitAccessor != null) {
      return timestampUnitAccessor.getLong(rowId);
    }
    if (timeUnitAccessor != null) {
      return timeUnitAccessor.getLong(rowId);
    }
    if (arrowColumnVector != null) {
      return arrowColumnVector.getLong(rowId);
    }
    return 0L;
  }

  @Override
  public float getFloat(int rowId) {
    if (float2Accessor != null) {
      return float2Accessor.getFloat(rowId);
    }
    if (arrowColumnVector != null) {
      return arrowColumnVector.getFloat(rowId);
    }
    return 0;
  }

  @Override
  public double getDouble(int rowId) {
    if (arrowColumnVector != null) {
      return arrowColumnVector.getDouble(rowId);
    }
    return 0;
  }

  @Override
  public ColumnarArray getArray(int rowId) {
    if (fixedSizeListAccessor != null) {
      return fixedSizeListAccessor.getArray(rowId);
    }
    if (arrayAccessor != null) {
      return arrayAccessor.getArray(rowId);
    }
    if (largeArrayAccessor != null) {
      return largeArrayAccessor.getArray(rowId);
    }
    if (arrowColumnVector != null) {
      return arrowColumnVector.getArray(rowId);
    }
    return null;
  }

  @Override
  public ColumnarMap getMap(int ordinal) {
    if (mapAccessor != null) {
      return mapAccessor.getMap(ordinal);
    }
    if (arrowColumnVector != null) {
      return arrowColumnVector.getMap(ordinal);
    }
    return null;
  }

  @Override
  public Decimal getDecimal(int rowId, int precision, int scale) {
    if (decimalAccessor != null) {
      return decimalAccessor.getDecimal(rowId, precision, scale);
    }
    if (arrowColumnVector != null) {
      return arrowColumnVector.getDecimal(rowId, precision, scale);
    }
    return null;
  }

  @Override
  public UTF8String getUTF8String(int rowId) {
    if (largeVarCharAccessor != null) {
      return largeVarCharAccessor.getUTF8String(rowId);
    }
    if (arrowColumnVector != null) {
      return arrowColumnVector.getUTF8String(rowId);
    }
    return null;
  }

  @Override
  public byte[] getBinary(int rowId) {
    if (fixedSizeBinaryAccessor != null) {
      return fixedSizeBinaryAccessor.getBinary(rowId);
    }
    if (largeVarBinaryAccessor != null) {
      return largeVarBinaryAccessor.getBinary(rowId);
    }
    if (varBinaryAccessor != null) {
      return varBinaryAccessor.getBinary(rowId);
    }
    if (blobStructAccessor != null) {
      return blobStructAccessor.getBlobReference(rowId);
    }
    if (arrowColumnVector != null) {
      return arrowColumnVector.getBinary(rowId);
    }
    return new byte[0];
  }

  @Override
  public ColumnVector getChild(int ordinal) {
    if (structAccessor != null) {
      return structAccessor.getChild(ordinal);
    }
    if (arrowColumnVector != null) {
      return arrowColumnVector.getChild(ordinal);
    }
    return null;
  }

  /**
   * Returns the blob struct accessor if this column is a blob column.
   *
   * @return BlobStructAccessor or null if not a blob column
   */
  public BlobStructAccessor getBlobStructAccessor() {
    return blobStructAccessor;
  }

  private static DataType computeDataType(ValueVector vector) {
    return LanceArrowUtils.fromArrowField(vector.getField());
  }

  /**
   * Computes the Spark type this column reports. Blob v2 descriptor fields report the descriptor
   * struct; a plain (non-blob) struct, list or map field reports its Spark type so a pruned or
   * reordered nested projection is described correctly (#499); everything else derives the type
   * from the Arrow field.
   */
  private static DataType reportedSparkType(ValueVector vector, StructField sparkField) {
    if (BlobUtils.isBlobV2SparkField(sparkField)) {
      return BlobUtils.BLOB_DESCRIPTOR_STRUCT;
    }
    if (sparkField != null && bindsThroughSparkType(vector, sparkField.dataType())) {
      return sparkField.dataType();
    }
    return computeDataType(vector);
  }

  private static class LanceDecimalAccessor {
    private static final int DECIMAL128_BYTE_WIDTH = 16;
    private final DecimalVector vector;
    private final ArrowBuf dataBuffer;
    private final boolean useFastPath;

    LanceDecimalAccessor(DecimalVector vector) {
      this.vector = vector;
      this.dataBuffer = vector.getDataBuffer();
      this.useFastPath = vector.getPrecision() <= 18;
    }

    boolean isNullAt(int rowId) {
      return vector.isNull(rowId);
    }

    int getNullCount() {
      return vector.getNullCount();
    }

    void close() {
      vector.close();
    }

    Decimal getDecimal(int rowId, int precision, int scale) {
      if (vector.isNull(rowId)) {
        return null;
      }
      if (useFastPath) {
        // precision <= 18 mathematically guarantees the unscaled value fits in
        // [-10^18+1, 10^18-1] ⊂ [-2^63, 2^63), so the i128 high 8 bytes are
        // always sign-extension of the i64 low 8 bytes. Skip the high read +
        // overflow branch — saves ~30% per-call cost on the decimal hot path.
        // Use Decimal.createUnsafe to skip precision/scale validation (same
        // path Spark's Parquet vectorized reader takes); schema already
        // guarantees the value is within the declared (precision, scale).
        long offset = (long) rowId * DECIMAL128_BYTE_WIDTH;
        return Decimal.createUnsafe(dataBuffer.getLong(offset), precision, scale);
      }
      return Decimal.apply(vector.getObject(rowId), precision, scale);
    }
  }
}
