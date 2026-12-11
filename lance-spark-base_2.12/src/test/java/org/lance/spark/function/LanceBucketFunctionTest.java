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
package org.lance.spark.function;

import org.apache.spark.sql.connector.catalog.functions.BoundFunction;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

public class LanceBucketFunctionTest {

  @Test
  public void testCanonicalNameIsNotIcebergs() {
    BoundFunction bound =
        new LanceBucketFunction()
            .bind(
                new StructType()
                    .add("numBuckets", DataTypes.IntegerType)
                    .add("value", DataTypes.IntegerType));

    // Spark joins two tables' buckets without a shuffle only when their bucket functions share a
    // canonical name, and Lance hashes values differently from Iceberg's bucket transform.
    assertEquals("lance.bucket(int)", bound.canonicalName());
  }
}
