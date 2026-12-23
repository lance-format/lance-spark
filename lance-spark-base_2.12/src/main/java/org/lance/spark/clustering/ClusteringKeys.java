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

import org.apache.spark.sql.connector.expressions.Expression;
import org.apache.spark.sql.connector.expressions.Expressions;
import org.apache.spark.sql.connector.expressions.Literal;
import org.apache.spark.sql.connector.expressions.NamedReference;
import org.apache.spark.sql.connector.expressions.Transform;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** The table property standing in for PARTITIONED BY; not kept on the table. */
public final class ClusteringKeys {
  /** The partition keys, written as in PARTITIONED BY: {@code dt, bucket(16, id), years(ts)}. */
  public static final String PARTITION_BY = "partition_by";

  private static final Pattern BUCKET =
      Pattern.compile(
          "bucket\\s*\\(\\s*(\\d+)\\s*,(.+)\\)", Pattern.CASE_INSENSITIVE | Pattern.DOTALL);
  private static final Pattern CALL = Pattern.compile("(\\w+)\\s*\\((.*)\\)", Pattern.DOTALL);
  private static final Pattern INTEGER = Pattern.compile("-?\\d+");
  private static final Pattern PLAIN_NAME = Pattern.compile("[A-Za-z_][A-Za-z0-9_]*");

  private ClusteringKeys() {}

  /** Parses a {@code partition_by} value as Spark parses PARTITIONED BY; IAE when invalid. */
  public static Transform[] partitionBy(String value, StructType schema, boolean caseSensitive) {
    List<Transform> keys = new ArrayList<>();
    for (String key : split(value)) {
      try {
        keys.add(key(key, schema, caseSensitive));
      } catch (IllegalArgumentException e) {
        throw new IllegalArgumentException(
            "Cannot read the key '"
                + key
                + "' of "
                + PARTITION_BY
                + " '"
                + value
                + "': "
                + e.getMessage()
                + ".",
            e);
      }
    }
    if (new HashSet<>(keys).size() < keys.size()) {
      throw new IllegalArgumentException(PARTITION_BY + " '" + value + "' gives a key twice.");
    }
    return keys.toArray(new Transform[0]);
  }

  /** The {@link #PARTITION_BY} value that {@link #partitionBy} reads back as {@code keys}. */
  public static String render(Transform[] keys) {
    List<String> rendered = new ArrayList<>();
    for (Transform key : keys) {
      List<String> arguments = new ArrayList<>();
      for (Expression argument : key.arguments()) {
        if (argument instanceof NamedReference) {
          arguments.add(quote(((NamedReference) argument).fieldNames()));
        } else if (argument instanceof Literal) {
          arguments.add(String.valueOf(((Literal<?>) argument).value()));
        } else {
          arguments.add(argument.toString());
        }
      }
      rendered.add(
          "identity".equals(key.name())
              ? String.join(", ", arguments)
              : key.name() + "(" + String.join(", ", arguments) + ")");
    }
    return String.join(", ", rendered);
  }

  /** Whether two lists of keys name the same keys in the same order. */
  public static boolean same(Transform[] left, Transform[] right, boolean caseSensitive) {
    String leftKeys = render(left);
    String rightKeys = render(right);
    return caseSensitive ? leftKeys.equals(rightKeys) : leftKeys.equalsIgnoreCase(rightKeys);
  }

  private static String quote(String[] fieldNames) {
    List<String> parts = new ArrayList<>();
    for (String part : fieldNames) {
      parts.add(PLAIN_NAME.matcher(part).matches() ? part : '`' + part.replace("`", "``") + '`');
    }
    return String.join(".", parts);
  }

  private static Transform key(String key, StructType schema, boolean caseSensitive) {
    Matcher bucket = BUCKET.matcher(key);
    if (bucket.matches()) {
      return Expressions.bucket(
          Integer.parseInt(bucket.group(1)),
          split(bucket.group(2)).stream()
              .map(name -> column(name, schema, caseSensitive))
              .toArray(String[]::new));
    }
    // Any other transform, such as years(ts), is for the provider to accept or reject.
    Matcher call = CALL.matcher(key);
    if (call.matches()) {
      List<Expression> arguments = new ArrayList<>();
      for (String argument : split(call.group(2))) {
        arguments.add(
            INTEGER.matcher(argument).matches()
                ? integer(argument)
                : Expressions.column(column(argument, schema, caseSensitive)));
      }
      return Expressions.apply(call.group(1), arguments.toArray(new Expression[0]));
    }
    if (key.isEmpty()) {
      throw new IllegalArgumentException("a key is empty");
    }
    return Expressions.identity(column(key, schema, caseSensitive));
  }

  /** An integer as Spark reads one: an INT when it fits, else a BIGINT. */
  private static Expression integer(String argument) {
    long value = Long.parseLong(argument);
    return value == (int) value ? Expressions.literal((int) value) : Expressions.literal(value);
  }

  private static String column(String name, StructType schema, boolean caseSensitive) {
    String[] parts;
    try {
      parts = Expressions.column(name.trim()).fieldNames();
    } catch (Exception e) {
      throw new IllegalArgumentException("'" + name.trim() + "' is not a column name", e);
    }
    StringBuilder quoted = new StringBuilder();
    DataType type = schema;
    for (String part : parts) {
      StructField field = null;
      if (type instanceof StructType) {
        for (StructField candidate : ((StructType) type).fields()) {
          if (caseSensitive
              ? candidate.name().equals(part)
              : candidate.name().equalsIgnoreCase(part)) {
            field = candidate;
            break;
          }
        }
      }
      if (field == null) {
        throw new IllegalArgumentException(
            "the table has no column '" + String.join(".", parts) + "'");
      }
      quoted.append(quoted.length() == 0 ? "" : ".");
      quoted.append('`').append(field.name().replace("`", "``")).append('`');
      type = field.dataType();
    }
    return quoted.toString();
  }

  /** Splits at the commas that are inside neither parentheses nor a quoted name. */
  private static List<String> split(String value) {
    List<String> keys = new ArrayList<>();
    int depth = 0;
    boolean quoted = false;
    int start = 0;
    for (int i = 0; i < value.length(); i++) {
      char c = value.charAt(i);
      if (c == '`') {
        quoted = !quoted;
      } else if (quoted) {
        continue;
      } else if (c == '(') {
        depth++;
      } else if (c == ')') {
        depth--;
      } else if (c == ',' && depth == 0) {
        keys.add(value.substring(start, i).trim());
        start = i + 1;
      }
    }
    keys.add(value.substring(start).trim());
    return keys;
  }
}
