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
package org.lance.spark.join;

import java.io.Serializable;

/**
 * Utilities for decoding Lance row addresses.
 *
 * <p>Lance stores data in fragments, and row addresses encode the fragment ID in the upper 32 bits:
 * {@code row_address = (fragment_id << 32) | row_index}
 */
public class FragmentAwareJoinUtils implements Serializable {
  private static final long serialVersionUID = 1L;

  /**
   * Extract fragment ID from a row address. Fragment ID is stored in the upper 32 bits of the row
   * address.
   *
   * @param rowAddress the row address value
   * @return the fragment ID
   */
  public static int extractFragmentId(long rowAddress) {
    return (int) (rowAddress >>> 32);
  }

  /**
   * Extract row index from a row address. Row index is stored in the lower 32 bits of the row
   * address.
   *
   * @param rowAddress the row address value
   * @return the row index within the fragment
   */
  public static int extractRowIndex(long rowAddress) {
    return (int) (rowAddress & 0xFFFFFFFFL);
  }
}
