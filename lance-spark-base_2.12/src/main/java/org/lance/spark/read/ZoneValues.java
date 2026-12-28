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

import org.lance.index.scalar.ZoneStats;

import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.unsafe.types.UTF8String;

/**
 * Converts values between Spark's internal representation and the form of {@link ZoneStats} bounds,
 * which Lance's JNI boxes as {@code Long} for every integer width, {@code Double} for every
 * floating-point width and {@code String} for strings.
 */
public final class ZoneValues {
  private ZoneValues() {}

  /**
   * A Spark value in the form of zone bounds, so that the two compare: an Integer literal against a
   * Long bound would otherwise throw {@code ClassCastException} from {@code Comparable.compareTo}.
   */
  public static Object fromSpark(Object value) {
    if (value instanceof UTF8String) {
      return value.toString();
    }
    if (value instanceof Byte || value instanceof Short || value instanceof Integer) {
      return ((Number) value).longValue();
    }
    if (value instanceof Float) {
      return ((Float) value).doubleValue();
    }
    return value;
  }

  /** A value in the form of zone bounds as Spark holds a value of {@code dataType}. */
  public static Object toSpark(Object value, DataType dataType) {
    Object sparkValue = value;
    if (value instanceof Number) {
      Number number = (Number) value;
      if (dataType == DataTypes.ByteType) {
        sparkValue = number.byteValue();
      } else if (dataType == DataTypes.ShortType) {
        sparkValue = number.shortValue();
      } else if (dataType == DataTypes.IntegerType || dataType == DataTypes.DateType) {
        sparkValue = number.intValue();
      } else if (dataType == DataTypes.LongType || dataType == DataTypes.TimestampType) {
        sparkValue = number.longValue();
      } else if (dataType == DataTypes.FloatType) {
        sparkValue = number.floatValue();
      } else if (dataType == DataTypes.DoubleType) {
        sparkValue = number.doubleValue();
      }
    } else if (value instanceof String && dataType == DataTypes.StringType) {
      sparkValue = UTF8String.fromString((String) value);
    }
    return sparkValue;
  }
}
