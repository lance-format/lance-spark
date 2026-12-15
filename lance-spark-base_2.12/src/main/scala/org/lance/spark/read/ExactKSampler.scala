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
package org.lance.spark.read

import org.lance.spark.LanceSparkReadOptions

import java.lang.Long.numberOfLeadingZeros
import java.util.{Arrays, Random}

import scala.collection.mutable

/** Samples logical positions; the PRNG and bounded draws are part of the replay contract. */
object ExactKSampler {
  val Version = "floyd-v3"

  def sample(population: Long, size: Long, seed: Long): Array[Long] = {
    val random = new SplitMix64(seed)
    select(population, size, bound => nextLong(random, bound))
  }

  private[read] def select(
      population: Long,
      size: Long,
      draw: Long => Long): Array[Long] = {
    require(population >= 0, "Sample population must be nonnegative")
    require(size >= 0 && size <= population, "sample_size must be between 0 and the live row count")
    require(
      size <= LanceSparkReadOptions.MAX_SAMPLE_SIZE,
      "sample_size exceeds driver planning limit")
    // Primitive keys avoid retaining a boxed Long for every selected position.
    val selected = new mutable.LongMap[Unit](math.max(16, size.toInt * 2))
    var j = population - size
    while (j < population) {
      val candidate = draw(j + 1)
      selected.update(if (selected.contains(candidate)) j else candidate, ())
      j += 1
    }
    // The final size is known; avoid iterator.toArray's growing temporary buffers.
    val positions = new Array[Long](size.toInt)
    var index = 0
    selected.foreachKey { position =>
      positions(index) = position
      index += 1
    }
    Arrays.sort(positions)
    positions
  }

  // Rejection avoids modulo bias; >>> avoids abs(Long.MinValue) and retains 63 random bits.
  private[read] def nextLong(random: Random, bound: Long): Long = {
    nextLong(() => random.nextLong(), bound)
  }

  private[read] def nextLong(random: SplitMix64, bound: Long): Long = {
    nextLong(() => random.nextLong(), bound)
  }

  private def nextLong(next: () => Long, bound: Long): Long = {
    require(bound > 0, "Random bound must be positive")
    val mask = bound - 1
    var bits = next() >>> 1
    if ((bound & mask) == 0) {
      // Prefer high bits because low bits of the mixing function are weakest.
      bits >>> numberOfLeadingZeros(bound)
    } else {
      var value = bits % bound
      while (bits - value + mask < 0) {
        bits = next() >>> 1
        value = bits % bound
      }
      value
    }
  }

  /** SplitMix64 keeps adjacent seeds independent while preserving an explicit replay stream. */
  final private[read] class SplitMix64(initialState: Long) {
    private var state = initialState

    def nextLong(): Long = {
      state += SplitMix64.Gamma
      SplitMix64.mix(state)
    }
  }

  private[read] object SplitMix64 {
    private val Gamma = 0x9E3779B97F4A7C15L
    private val Mix1 = -4658895280553007687L
    private val Mix2 = -7723592293110705685L

    def mix(value: Long): Long = {
      var mixed = value
      mixed = (mixed ^ (mixed >>> 30)) * Mix1
      mixed = (mixed ^ (mixed >>> 27)) * Mix2
      mixed ^ (mixed >>> 31)
    }
  }
}
