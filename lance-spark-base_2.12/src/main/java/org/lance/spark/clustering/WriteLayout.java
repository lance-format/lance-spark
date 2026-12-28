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

import org.lance.spark.LanceConstant;
import org.lance.spark.function.LanceFragmentIdWithDefaultFunction;

import org.apache.spark.sql.connector.distributions.Distribution;
import org.apache.spark.sql.connector.distributions.Distributions;
import org.apache.spark.sql.connector.expressions.Expression;
import org.apache.spark.sql.connector.expressions.Expressions;
import org.apache.spark.sql.connector.expressions.NullOrdering;
import org.apache.spark.sql.connector.expressions.SortDirection;
import org.apache.spark.sql.connector.expressions.SortOrder;
import org.apache.spark.sql.connector.expressions.SortValue;

/** How a write's rows go to tasks, are sorted within a task, and split into fragments. */
public final class WriteLayout {
  private static final WriteLayout AS_SPARK_HAS_THEM =
      new WriteLayout(new Expression[0], new SortOrder[0], true, 0L, null);

  private static final WriteLayout BY_ROW_ADDRESS =
      new WriteLayout(
          new Expression[] {
            // Avoid skew by spreading null segment_id rows across tasks.
            Expressions.apply(
                LanceFragmentIdWithDefaultFunction.NAME,
                Expressions.column(LanceConstant.FRAGMENT_ID))
          },
          new SortOrder[] {
            new SortValue(
                Expressions.column(LanceConstant.ROW_ADDRESS),
                SortDirection.ASCENDING,
                NullOrdering.NULLS_FIRST)
          },
          true,
          0L,
          null);

  private final Expression[] clustering;
  private final SortOrder[] ordering;
  private final boolean distributionStrictlyRequired;
  private final long advisoryPartitionSizeInBytes;
  private final FragmentKeyFunction keyFunction;

  /** Empty {@code clustering} leaves tasks to Spark; null {@code keyFunction} never splits. */
  public WriteLayout(
      Expression[] clustering,
      SortOrder[] ordering,
      boolean distributionStrictlyRequired,
      long advisoryPartitionSizeInBytes,
      FragmentKeyFunction keyFunction) {
    this.clustering = clustering;
    this.ordering = ordering;
    this.distributionStrictlyRequired = distributionStrictlyRequired;
    this.advisoryPartitionSizeInBytes = advisoryPartitionSizeInBytes;
    this.keyFunction = keyFunction;
  }

  /** Layout when the table asks nothing: appends as Spark has them, row-level writes by address. */
  public static WriteLayout defaultFor(WriteKind kind) {
    return kind == WriteKind.INSERT ? AS_SPARK_HAS_THEM : BY_ROW_ADDRESS;
  }

  /** The distribution of the rows over the tasks that Spark is asked for. */
  public Distribution distribution() {
    return clustering.length == 0
        ? Distributions.unspecified()
        : Distributions.clustered(clustering);
  }

  public SortOrder[] ordering() {
    return ordering;
  }

  public boolean distributionStrictlyRequired() {
    return distributionStrictlyRequired;
  }

  public long advisoryPartitionSizeInBytes() {
    return advisoryPartitionSizeInBytes;
  }

  public FragmentKeyFunction keyFunction() {
    return keyFunction;
  }
}
