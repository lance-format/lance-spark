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
package org.lance.spark.utils;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** Tests for {@link RowAddressUtils}. */
public class RowAddressUtilsTest {

  @Test
  public void testExtractFragmentId() {
    // Fragment ID 0, Row Index 0
    long rowAddr1 = 0L;
    assertEquals(0, RowAddressUtils.extractFragmentId(rowAddr1));
    assertEquals(0, RowAddressUtils.extractRowIndex(rowAddr1));

    // Fragment ID 1, Row Index 100
    long rowAddr2 = (1L << 32) | 100L;
    assertEquals(1, RowAddressUtils.extractFragmentId(rowAddr2));
    assertEquals(100, RowAddressUtils.extractRowIndex(rowAddr2));

    // Fragment ID 5, Row Index 999
    long rowAddr3 = (5L << 32) | 999L;
    assertEquals(5, RowAddressUtils.extractFragmentId(rowAddr3));
    assertEquals(999, RowAddressUtils.extractRowIndex(rowAddr3));

    // Large fragment ID and row index
    long rowAddr4 = (1000L << 32) | 0xFFFFFFFFL;
    assertEquals(1000, RowAddressUtils.extractFragmentId(rowAddr4));
    assertEquals(0xFFFFFFFF, RowAddressUtils.extractRowIndex(rowAddr4));
  }
}
