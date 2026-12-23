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
package org.lance.spark.arrow

import org.apache.arrow.memory.RootAllocator
import org.apache.arrow.vector._
import org.apache.arrow.vector.complex._
import org.apache.arrow.vector.types.TimeUnit
import org.apache.arrow.vector.types.pojo.ArrowType
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.SpecializedGetters
import org.apache.spark.sql.types._
import org.apache.spark.sql.util.LanceArrowUtils
import org.lance.spark.utils.{BlobReferenceResolver, BlobUtils, Float16Utils}

import scala.collection.JavaConverters._

/**
 * Custom ArrowWriter implementation that supports converting Spark DataFrame
 * Array<Float/Double> columns to Arrow FixedSizeList for vector embeddings.
 *
 * This class is copied and modified from Apache Spark's ArrowWriter
 * (https://github.com/apache/spark/blob/master/sql/catalyst/src/main/scala/org/apache/spark/sql/execution/arrow/ArrowWriter.scala)
 * to enable writing vector columns (embeddings) as FixedSizeList, which is required for
 * Lance's vector indexing and similarity search capabilities.
 *
 * Key modifications from Spark's ArrowWriter:
 * - Detects when an Arrow field is FixedSizeListVector (created by LanceArrowUtils)
 * - Uses custom FixedSizeListWriter to write data directly to FixedSizeListVector
 * - Validates vector dimensions during write
 */
object LanceArrowWriter {
  // Timestamps and day-time intervals both use signed microseconds in Spark.
  private[arrow] def fromMicros(micros: Long, unit: TimeUnit): Long = unit match {
    case TimeUnit.SECOND => floorToUnit(micros, 1000000L)
    case TimeUnit.MILLISECOND => floorToUnit(micros, 1000L)
    case TimeUnit.MICROSECOND => micros
    case TimeUnit.NANOSECOND => Math.multiplyExact(micros, 1000L)
  }

  private def floorToUnit(micros: Long, scale: Long): Long = {
    val units = Math.floorDiv(micros, scale)
    // Rounding a negative value down can put it outside Spark's range on the next read.
    if (units < Long.MinValue / scale) throw new ArithmeticException("microsecond overflow")
    units
  }

  def create(
      schema: StructType,
      timeZoneId: String,
      errorOnDuplicatedFieldNames: Boolean = true): LanceArrowWriter = {
    val arrowSchema = LanceArrowUtils.toArrowSchema(
      schema,
      timeZoneId,
      errorOnDuplicatedFieldNames)
    val root = VectorSchemaRoot.create(arrowSchema, new RootAllocator(Long.MaxValue))
    create(root, schema)
  }

  def create(root: VectorSchemaRoot, sparkSchema: StructType): LanceArrowWriter =
    create(root, sparkSchema, null)

  /**
   * Creates a writer, injecting a shared {@link BlobReferenceResolver} used by binary writers to
   * resolve blob references that flow through a shuffle. The resolver is owned by the caller (one per
   * write task) and reused across batches; pass {@code null} when blob resolution is not needed.
   */
  def create(
      root: VectorSchemaRoot,
      sparkSchema: StructType,
      resolver: BlobReferenceResolver): LanceArrowWriter = {
    val children = root.getFieldVectors().asScala.zipWithIndex.map { case (vector, index) =>
      vector.allocateNew()
      val sparkField = sparkSchema.fields(index)
      createFieldWriter(vector, sparkField.dataType, sparkField.metadata, resolver)
    }
    new LanceArrowWriter(root, children.toArray)
  }

  private[arrow] def createFieldWriter(
      vector: ValueVector,
      sparkType: DataType,
      metadata: org.apache.spark.sql.types.Metadata = null,
      resolver: BlobReferenceResolver = null): LanceArrowFieldWriter = {
    (sparkType, vector) match {
      case (ArrayType(elementType: NumericType, _), vector: FixedSizeListVector) =>
        val elementWriter = createFieldWriter(
          vector.getDataVector(),
          elementType,
          arrayElementMetadata(metadata),
          resolver)
        new FixedSizeListWriter(vector, elementWriter)

      case (ArrayType(elementType, _), vector: ListVector) =>
        val elementWriter = createFieldWriter(
          vector.getDataVector(),
          elementType,
          arrayElementMetadata(metadata),
          resolver)
        new ArrayWriter(vector, elementWriter)

      case (BooleanType, vector: BitVector) => new BooleanWriter(vector)
      case (ByteType, vector: TinyIntVector) => new ByteWriter(vector)
      case (ShortType, vector: SmallIntVector) => new ShortWriter(vector)
      case (IntegerType, vector: IntVector) => new IntegerWriter(vector)
      case (LongType, vector: BigIntVector) => new LongWriter(vector)
      case (LongType, vector: UInt8Vector) => new UnsignedLongWriter(vector)
      case (ShortType, vector: UInt1Vector) => new UnsignedByteWriter(vector)
      case (IntegerType, vector: UInt2Vector) => new UnsignedShortWriter(vector)
      case (LongType, vector: UInt4Vector) => new UnsignedIntWriter(vector)
      case (FloatType, vector)
          if vector.getClass.getName == "org.apache.arrow.vector.Float2Vector" =>
        new Float2Writer(vector)
      case (FloatType, vector: Float4Vector) => new FloatWriter(vector)
      case (DoubleType, vector: Float8Vector) => new DoubleWriter(vector)
      case (dt: DecimalType, vector: DecimalVector) =>
        new DecimalWriter(vector, dt.precision, dt.scale)
      case (StringType, vector: VarCharVector) => new StringWriter(vector)
      case (StringType, vector: LargeVarCharVector) => new LargeStringWriter(vector)
      // The (StringType, ...) matches above compare the value against the StringType case
      // object via equals(). CharType/VarcharType never match: on Spark 3.4/3.5 they extend
      // AtomicType (different hierarchy); on 4.0+ they extend StringType but carry a different
      // constraint (FixedLength/MaxLength vs NoConstraint). Handle explicitly.
      case (_: CharType | _: VarcharType, vector: VarCharVector) => new StringWriter(vector)
      case (_: CharType | _: VarcharType, vector: LargeVarCharVector) =>
        new LargeStringWriter(vector)
      case (BinaryType, vector: VarBinaryVector) => new BinaryWriter(vector)
      case (BinaryType, vector: LargeVarBinaryVector) => new LargeBinaryWriter(vector, resolver)
      case (BinaryType, vector: FixedSizeBinaryVector) => new FixedSizeBinaryWriter(vector)
      case (DateType, vector: DateDayVector) => new DateWriter(vector)
      case (DateType, vector: DateMilliVector) => new DateMilliWriter(vector)
      case (TimestampType | TimestampNTZType, vector: TimeStampVector) =>
        new TimestampWriter(vector)
      case (MapType(_, _, _), vector: MapVector) =>
        val structVector = vector.getDataVector.asInstanceOf[StructVector]
        val keyWriter = createFieldWriter(
          structVector.getChild(MapVector.KEY_NAME),
          sparkType.asInstanceOf[MapType].keyType,
          null,
          resolver)
        val valueWriter = createFieldWriter(
          structVector.getChild(MapVector.VALUE_NAME),
          sparkType.asInstanceOf[MapType].valueType,
          null,
          resolver)
        new MapWriter(vector, structVector, keyWriter, valueWriter)
      case (BinaryType, vector: StructVector) if BlobUtils.isBlobV2SparkMetadata(metadata) =>
        new BlobV2StructWriter(
          vector,
          createFieldWriter(vector.getChild("data"), BinaryType, null, resolver))
      case (StructType(fields), vector: StructVector) =>
        val children = fields.zipWithIndex.map { case (field, ordinal) =>
          createFieldWriter(
            vector.getChildByOrdinal(ordinal),
            field.dataType,
            field.metadata,
            resolver)
        }
        new StructWriter(vector, children.toArray)
      case (NullType, vector: NullVector) => new NullWriter(vector)
      case (_: YearMonthIntervalType, vector: IntervalYearVector) => new IntervalYearWriter(vector)
      case (_: DayTimeIntervalType, vector: DurationVector) => new DurationWriter(vector)
      case (CalendarIntervalType, vector: IntervalMonthDayNanoVector) =>
        new IntervalMonthDayNanoWriter(vector)
      // TimeType is Spark 4.1+ only. Use class name check for cross-version compatibility.
      case (dt, vector: TimeNanoVector)
          if dt.getClass.getName == "org.apache.spark.sql.types.TimeType" =>
        new TimeNanoWriter(vector)
      case (udt: UserDefinedType[_], _) =>
        createFieldWriter(vector, udt.sqlType, metadata, resolver)
      case (dt, _) =>
        throw new UnsupportedOperationException(s"Unsupported data type: $dt")
    }
  }

  private def arrayElementMetadata(metadata: Metadata): Metadata = {
    if (metadata == null || !metadata.contains(LanceArrowUtils.LANCE_ELEMENT_METADATA_KEY)) {
      Metadata.empty
    } else {
      Metadata.fromJson(metadata.getString(LanceArrowUtils.LANCE_ELEMENT_METADATA_KEY))
    }
  }
}

/**
 * Writer that converts Spark InternalRow data to Arrow format.
 * Copied from Spark's ArrowWriter to support custom field writers for FixedSizeList.
 */
class LanceArrowWriter(root: VectorSchemaRoot, fields: Array[LanceArrowFieldWriter]) {
  def write(row: InternalRow): Unit = {
    var i = 0
    while (i < fields.length) {
      fields(i).write(row, i)
      i += 1
    }
  }

  def finish(): Unit = {
    fields.foreach(_.finish())
    root.setRowCount(fields(0).count)
  }

  def reset(): Unit = {
    fields.foreach(_.reset())
    root.setRowCount(0)
  }

  /**
   * Bytes buffered outside the Arrow vectors that will materialize on [[finish]] (resolved blob
   * references; see [[LargeBinaryWriter]]). Write buffers add this to the allocator's measured size
   * so the per-batch byte guard accounts for blob bytes that are still cheap references.
   */
  def estimatedBufferedBytes: Long = {
    var sum = 0L
    var i = 0
    while (i < fields.length) {
      sum += fields(i).estimatedBufferedBytes
      i += 1
    }
    sum
  }

  def field(index: Int): LanceArrowFieldWriter = fields(index)
}

/**
 * Custom writer for FixedSizeList vectors (used for ML embeddings/vectors).
 * This is a new class not present in Spark's ArrowWriter.
 * It handles writing Spark ArrayType data to Arrow FixedSizeListVector for vector columns.
 */
private[arrow] class FixedSizeListWriter(
    val valueVector: FixedSizeListVector,
    val elementWriter: LanceArrowFieldWriter) extends LanceArrowFieldWriter {

  override def setNull(): Unit = {
    val end = elementWriter.count + valueVector.getListSize()
    if (!elementWriter.nullable) {
      // Keep masked child slots valid when the encoder extracts the parent's validity bitmap.
      val childVector = elementWriter.valueVector.asInstanceOf[BaseFixedWidthVector]
      while (elementWriter.count < end) {
        childVector.setIndexDefined(elementWriter.count)
        elementWriter.count += 1
      }
    } else {
      elementWriter.count = end
    }
    valueVector.setNull(count)
  }

  override def setValue(input: SpecializedGetters, ordinal: Int): Unit = {
    val array = input.getArray(ordinal)
    val listSize = valueVector.getListSize()

    if (array.numElements() != listSize) {
      throw new IllegalArgumentException(
        s"Array size ${array.numElements()} does not match FixedSizeList size $listSize")
    }

    valueVector.setNotNull(count)
    var i = 0
    while (i < array.numElements()) {
      if (!elementWriter.nullable && array.isNullAt(i)) {
        throw new IllegalArgumentException(
          s"Fixed-size list '$name' has a null element at index $i")
      }
      elementWriter.write(array, i)
      i += 1
    }
  }

  override def finish(): Unit = {
    super.finish()
    elementWriter.finish()
  }

  override def estimatedBufferedBytes: Long = elementWriter.estimatedBufferedBytes

  override def reset(): Unit = {
    super.reset()
    elementWriter.reset()
  }
}

// ================================================================================
// The following writer classes are copied from Spark's ArrowWriter with no modifications.
// They handle conversion from Spark's InternalRow format to Arrow vectors for basic types.
// ================================================================================

private[arrow] class BooleanWriter(val valueVector: BitVector) extends LanceArrowFieldWriter {
  override def setNull(): Unit = {}
  override def setValue(input: SpecializedGetters, ordinal: Int): Unit = {
    valueVector.setSafe(count, if (input.getBoolean(ordinal)) 1 else 0)
  }
}

private[arrow] class ByteWriter(val valueVector: TinyIntVector) extends LanceArrowFieldWriter {
  override def setNull(): Unit = {}
  override def setValue(input: SpecializedGetters, ordinal: Int): Unit = {
    valueVector.setSafe(count, input.getByte(ordinal))
  }
}

private[arrow] class ShortWriter(val valueVector: SmallIntVector) extends LanceArrowFieldWriter {
  override def setNull(): Unit = {}
  override def setValue(input: SpecializedGetters, ordinal: Int): Unit = {
    valueVector.setSafe(count, input.getShort(ordinal))
  }
}

private[arrow] class IntegerWriter(val valueVector: IntVector) extends LanceArrowFieldWriter {
  override def setNull(): Unit = {}
  override def setValue(input: SpecializedGetters, ordinal: Int): Unit = {
    valueVector.setSafe(count, input.getInt(ordinal))
  }
}

private[arrow] class LongWriter(val valueVector: BigIntVector) extends LanceArrowFieldWriter {
  override def setNull(): Unit = {}
  override def setValue(input: SpecializedGetters, ordinal: Int): Unit = {
    valueVector.setSafe(count, input.getLong(ordinal))
  }
}

private[arrow] class UnsignedLongWriter(val valueVector: UInt8Vector)
  extends LanceArrowFieldWriter {
  override def setNull(): Unit = {}
  override def setValue(input: SpecializedGetters, ordinal: Int): Unit = {
    valueVector.setSafe(count, input.getLong(ordinal))
  }
}

// Reject out of range values before Arrow silently truncates them.
private[arrow] class UnsignedByteWriter(val valueVector: UInt1Vector)
  extends LanceArrowFieldWriter {
  override def setNull(): Unit = {}
  override def setValue(input: SpecializedGetters, ordinal: Int): Unit = {
    val value = input.getShort(ordinal)
    if (value < 0 || value > 255) {
      throw new IllegalArgumentException(
        s"uint8 column '$name' requires values in [0, 255], got $value")
    }
    valueVector.setSafe(count, value)
  }
}

private[arrow] class UnsignedShortWriter(val valueVector: UInt2Vector)
  extends LanceArrowFieldWriter {
  override def setNull(): Unit = {}
  override def setValue(input: SpecializedGetters, ordinal: Int): Unit = {
    val value = input.getInt(ordinal)
    if (value < 0 || value > 65535) {
      throw new IllegalArgumentException(
        s"uint16 column '$name' requires values in [0, 65535], got $value")
    }
    valueVector.setSafe(count, value)
  }
}

private[arrow] class UnsignedIntWriter(val valueVector: UInt4Vector)
  extends LanceArrowFieldWriter {
  override def setNull(): Unit = {}
  override def setValue(input: SpecializedGetters, ordinal: Int): Unit = {
    val value = input.getLong(ordinal)
    if (value < 0 || value > 4294967295L) {
      throw new IllegalArgumentException(
        s"uint32 column '$name' requires values in [0, 4294967295], got $value")
    }
    valueVector.setSafe(count, value.toInt)
  }
}

private[arrow] class FloatWriter(val valueVector: Float4Vector) extends LanceArrowFieldWriter {
  override def setNull(): Unit = {}
  override def setValue(input: SpecializedGetters, ordinal: Int): Unit = {
    valueVector.setSafe(count, input.getFloat(ordinal))
  }
}

/**
 * Writer for float16 (half-precision) vectors. Narrows float32 from Spark to float16 in Arrow.
 * Uses cached reflection to call Float2Vector.setSafe(int, short) since Float2Vector
 * is only available in Arrow 18+ (Spark 4.0+) and cannot be referenced at compile time.
 */
private[arrow] class Float2Writer(val valueVector: ValueVector) extends LanceArrowFieldWriter {
  // Cache the setSafe(int, short) method once to avoid repeated reflection lookups.
  private val setSafeMethod: java.lang.reflect.Method =
    valueVector.getClass.getMethod("setSafe", classOf[Int], classOf[Short])

  override def setNull(): Unit = {}
  override def setValue(input: SpecializedGetters, ordinal: Int): Unit = {
    val floatValue = input.getFloat(ordinal)
    val halfBits = Float16Utils.floatToHalf(floatValue)
    setSafeMethod.invoke(
      valueVector,
      count: java.lang.Integer,
      halfBits: java.lang.Short)
  }
}

private[arrow] class DoubleWriter(val valueVector: Float8Vector) extends LanceArrowFieldWriter {
  override def setNull(): Unit = {}
  override def setValue(input: SpecializedGetters, ordinal: Int): Unit = {
    valueVector.setSafe(count, input.getDouble(ordinal))
  }
}

private[arrow] class DecimalWriter(
    val valueVector: DecimalVector,
    precision: Int,
    scale: Int) extends LanceArrowFieldWriter {
  override def setNull(): Unit = {}
  override def setValue(input: SpecializedGetters, ordinal: Int): Unit = {
    val decimal = input.getDecimal(ordinal, precision, scale)
    if (decimal == null) {
      valueVector.setNull(count)
    } else {
      valueVector.setSafe(count, decimal.toJavaBigDecimal)
    }
  }
}

private[arrow] class StringWriter(val valueVector: VarCharVector) extends LanceArrowFieldWriter {
  override def setNull(): Unit = {}
  override def setValue(input: SpecializedGetters, ordinal: Int): Unit = {
    val utf8 = input.getUTF8String(ordinal)
    valueVector.setSafe(count, utf8.getBytes)
  }
}

private[arrow] class LargeStringWriter(val valueVector: LargeVarCharVector)
  extends LanceArrowFieldWriter {
  override def setNull(): Unit = {}
  override def setValue(input: SpecializedGetters, ordinal: Int): Unit = {
    val utf8 = input.getUTF8String(ordinal)
    valueVector.setSafe(count, utf8.getBytes)
  }
}

private[arrow] class BinaryWriter(val valueVector: VarBinaryVector) extends LanceArrowFieldWriter {
  override def setNull(): Unit = {}
  override def setValue(input: SpecializedGetters, ordinal: Int): Unit = {
    val bytes = input.getBinary(ordinal)
    valueVector.setSafe(count, bytes)
  }
}

// LargeBinaryWriter (BinaryType -> LargeVarBinaryVector) is a custom, non-trivial writer that also
// resolves blob references flowing through a shuffle; it lives in its own file LargeBinaryWriter.scala.

private[arrow] class FixedSizeBinaryWriter(val valueVector: FixedSizeBinaryVector)
  extends LanceArrowFieldWriter {
  private val byteWidth: Int = valueVector.getByteWidth
  override def setNull(): Unit = {
    valueVector.setNull(count)
  }
  override def setValue(input: SpecializedGetters, ordinal: Int): Unit = {
    val bytes = input.getBinary(ordinal)
    // FixedSizeBinaryVector.setSafe silently truncates/corrupts when the input length does not
    // match byteWidth; validate up-front so the user gets a clear, column-aware error instead.
    if (bytes.length != byteWidth) {
      throw new IllegalArgumentException(
        s"FixedSizeBinary column '$name' expects $byteWidth bytes per row, got ${bytes.length}")
    }
    valueVector.setSafe(count, bytes)
  }
}

private[arrow] class DateWriter(val valueVector: DateDayVector) extends LanceArrowFieldWriter {
  override def setNull(): Unit = {}
  override def setValue(input: SpecializedGetters, ordinal: Int): Unit = {
    valueVector.setSafe(count, input.getInt(ordinal))
  }
}

private[arrow] class DateMilliWriter(val valueVector: DateMilliVector)
  extends LanceArrowFieldWriter {
  private val MILLIS_PER_DAY = 86400000L
  override def setNull(): Unit = {}
  override def setValue(input: SpecializedGetters, ordinal: Int): Unit = {
    valueVector.setSafe(count, input.getInt(ordinal).toLong * MILLIS_PER_DAY)
  }
}

private[arrow] class TimestampWriter(val valueVector: TimeStampVector)
  extends LanceArrowFieldWriter {
  private val unit = valueVector.getField.getType.asInstanceOf[ArrowType.Timestamp].getUnit

  override def setNull(): Unit = valueVector.setNull(count)
  override def setValue(input: SpecializedGetters, ordinal: Int): Unit = {
    valueVector.setSafe(count, LanceArrowWriter.fromMicros(input.getLong(ordinal), unit))
  }
}

private[arrow] class ArrayWriter(
    val valueVector: ListVector,
    val elementWriter: LanceArrowFieldWriter) extends LanceArrowFieldWriter {
  override def setNull(): Unit = {}
  override def setValue(input: SpecializedGetters, ordinal: Int): Unit = {
    val array = input.getArray(ordinal)
    var i = 0
    valueVector.startNewValue(count)
    while (i < array.numElements()) {
      elementWriter.write(array, i)
      i += 1
    }
    valueVector.endValue(count, array.numElements())
  }
  override def finish(): Unit = {
    super.finish()
    elementWriter.finish()
  }
  override def estimatedBufferedBytes: Long = elementWriter.estimatedBufferedBytes
  override def reset(): Unit = {
    super.reset()
    elementWriter.reset()
  }
}

private[arrow] class MapWriter(
    val valueVector: MapVector,
    val structVector: StructVector,
    val keyWriter: LanceArrowFieldWriter,
    val valueWriter: LanceArrowFieldWriter) extends LanceArrowFieldWriter {
  override def setNull(): Unit = {
    valueVector.setNull(count)
  }
  override def setValue(input: SpecializedGetters, ordinal: Int): Unit = {
    val map = input.getMap(ordinal)
    val keys = map.keyArray()
    val values = map.valueArray()
    var i = 0
    valueVector.startNewValue(count)
    while (i < map.numElements()) {
      // Mark each entry in the entries struct as non-null.
      // Arrow Map spec requires entries to be non-nullable; without this,
      // the validity buffer defaults to unset and Lance rejects the batch.
      structVector.setIndexDefined(keyWriter.count)
      keyWriter.write(keys, i)
      valueWriter.write(values, i)
      i += 1
    }
    valueVector.endValue(count, map.numElements())
  }
  override def finish(): Unit = {
    super.finish()
    structVector.setValueCount(keyWriter.count)
    keyWriter.finish()
    valueWriter.finish()
  }
  override def estimatedBufferedBytes: Long =
    keyWriter.estimatedBufferedBytes + valueWriter.estimatedBufferedBytes
  override def reset(): Unit = {
    super.reset()
    structVector.reset()
    keyWriter.reset()
    valueWriter.reset()
  }
}

private[arrow] class BlobV2StructWriter(
    val valueVector: StructVector,
    val dataWriter: LanceArrowFieldWriter) extends LanceArrowFieldWriter {

  override def write(input: SpecializedGetters, ordinal: Int): Unit = {
    if (input.isNullAt(ordinal)) {
      dataWriter.write(input, ordinal)
      valueVector.setNull(count)
    } else {
      valueVector.setIndexDefined(count)
      dataWriter.write(input, ordinal)
    }
    count += 1
  }

  // Rows are written through write(). setNull and setValue are no-ops so child counts stay
  // owned by dataWriter.write().
  override def setNull(): Unit = ()

  override def setValue(input: SpecializedGetters, ordinal: Int): Unit = ()

  // The data child buffers unresolved blob references, which resolve to far larger bytes on finish.
  // Without delegating, the per-batch byte budget in the write buffer sees 0 for a blob v2 column
  // and the batch grows until resolution materializes everything at once.
  override def estimatedBufferedBytes: Long = dataWriter.estimatedBufferedBytes

  override def finish(): Unit = {
    super.finish()
    dataWriter.finish()
    // The sibling descriptor fields (uri, position, size) are never populated on write —
    // Lance synthesises them on read. Skip per-row null setting: setValueCount allocates the
    // validity buffer and a fresh buffer's bits are all zero, which is "null". Saves
    // O(rows * 3) Arrow validity writes per batch.
    var i = 0
    while (i < nullChildren.length) {
      nullChildren(i).setValueCount(count)
      i += 1
    }
  }

  override def reset(): Unit = {
    super.reset()
    dataWriter.reset()
    var i = 0
    while (i < nullChildren.length) {
      nullChildren(i).reset()
      i += 1
    }
  }

  private val nullChildren: Array[FieldVector] =
    Array("uri", "position", "size").map(valueVector.getChild).toArray
}

private[arrow] class StructWriter(
    val valueVector: StructVector,
    val children: Array[LanceArrowFieldWriter]) extends LanceArrowFieldWriter {
  override def setNull(): Unit = {
    // When the parent struct is null, we must still write null placeholders to all
    // child vectors and advance their counts. Arrow requires child vectors to have
    // the same length as the parent StructVector; skipping children would cause
    // index misalignment for all subsequent rows.
    var i = 0
    while (i < children.length) {
      children(i).setNull()
      children(i).count += 1
      i += 1
    }
    valueVector.setNull(count)
  }
  override def setValue(input: SpecializedGetters, ordinal: Int): Unit = {
    // Must mark the parent struct as valid BEFORE writing children.
    // Lance v2.1+ structural encoders check parent validity before encoding children;
    // if this is called after, the encoder sees an unset bit and treats the struct as NULL.
    valueVector.setIndexDefined(count)
    val struct = input.getStruct(ordinal, children.length)
    var i = 0
    while (i < children.length) {
      children(i).write(struct, i)
      i += 1
    }
  }
  override def finish(): Unit = {
    super.finish()
    children.foreach(_.finish())
  }
  override def estimatedBufferedBytes: Long = {
    var sum = 0L
    var i = 0
    while (i < children.length) {
      sum += children(i).estimatedBufferedBytes
      i += 1
    }
    sum
  }
  override def reset(): Unit = {
    super.reset()
    children.foreach(_.reset())
  }
}

private[arrow] class NullWriter(val valueVector: NullVector) extends LanceArrowFieldWriter {
  override def setNull(): Unit = {}
  override def setValue(input: SpecializedGetters, ordinal: Int): Unit = {}
}

private[arrow] class IntervalYearWriter(val valueVector: IntervalYearVector)
  extends LanceArrowFieldWriter {
  override def setNull(): Unit = {}
  override def setValue(input: SpecializedGetters, ordinal: Int): Unit = {
    valueVector.setSafe(count, input.getInt(ordinal))
  }
}

private[arrow] class DurationWriter(val valueVector: DurationVector) extends LanceArrowFieldWriter {
  private val unit = valueVector.getUnit

  override def setNull(): Unit = {}
  override def setValue(input: SpecializedGetters, ordinal: Int): Unit = {
    valueVector.setSafe(count, LanceArrowWriter.fromMicros(input.getLong(ordinal), unit))
  }
}

private[arrow] class IntervalMonthDayNanoWriter(val valueVector: IntervalMonthDayNanoVector)
  extends LanceArrowFieldWriter {
  override def setNull(): Unit = {}
  override def setValue(input: SpecializedGetters, ordinal: Int): Unit = {
    val interval = input.getInterval(ordinal)
    valueVector.setSafe(count, interval.months, interval.days, interval.microseconds * 1000L)
  }
}

/**
 * Writer for Spark TimeType values to Arrow TimeNanoVector.
 * Spark 4.1 stores time-of-day internally as nanoseconds since midnight
 * (via {@code LocalTime.getLong(NANO_OF_DAY)}). Arrow Time(NANOSECOND, 64) also
 * expects nanoseconds, so the value is written directly without conversion.
 */
private[arrow] class TimeNanoWriter(val valueVector: TimeNanoVector)
  extends LanceArrowFieldWriter {
  override def setNull(): Unit = {}
  override def setValue(input: SpecializedGetters, ordinal: Int): Unit = {
    val nanos = input.getLong(ordinal)
    valueVector.setSafe(count, nanos)
  }
}
