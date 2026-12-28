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

import org.lance.spark.read.ZoneValues;

import org.apache.spark.sql.connector.expressions.Expression;

import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/** The partition values of the fragments of one version of a table. */
public class FragmentPartitions {
  private final List<Field> fields;

  /** {@code fields} in the order of the partitioning. */
  public FragmentPartitions(List<Field> fields) {
    this.fields = Collections.unmodifiableList(fields);
  }

  public List<Field> fields() {
    return fields;
  }

  /** One partition field and the value each fragment holds in it. */
  public static final class Field {
    private final String column;
    private final Expression expression;
    private final Map<Integer, Object> values;

    /**
     * @param column the dotted name of the field's column
     * @param expression the column, or a bucket transform of it; null when no fragment has a value
     * @param values the value of each fragment whose rows all hold one value in the column, as
     *     Spark holds it or in the form of zonemap bounds; for a bucket field, the column value
     */
    public Field(String column, Expression expression, Map<Integer, Object> values) {
      this.column = column;
      this.expression = expression;
      // Scans compare the values in the form of zonemap bounds, in which every integer is a Long.
      this.values = new HashMap<>();
      values.forEach((id, value) -> this.values.put(id, ZoneValues.fromSpark(value)));
    }

    public String column() {
      return column;
    }

    public Expression expression() {
      return expression;
    }

    /**
     * The value every row of the fragment holds, in the form of zonemap bounds (see {@link
     * ZoneValues}), or empty when that cannot be told.
     */
    public Optional<Object> value(int fragmentId) {
      return Optional.ofNullable(values.get(fragmentId));
    }
  }
}
