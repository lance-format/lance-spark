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

import org.lance.Dataset;
import org.lance.index.scalar.ZoneStats;

import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Loads zonemap stats in the units Spark compares values in, for pruning and for the partition
 * values a clustering scheme derives from them.
 */
public final class ZoneStatsLoader {
  private static final Logger LOG = LoggerFactory.getLogger(ZoneStatsLoader.class);

  private ZoneStatsLoader() {}

  private static final ThreadLocal<Memo> MEMO = new ThreadLocal<>();

  /**
   * Until the returned memo is closed, loads from {@code dataset} on this thread are kept and
   * reused, so that planning one scan reads the zonemap of each column once.
   */
  public static Memo memoize(Dataset dataset) {
    Memo memo = new Memo(dataset);
    MEMO.set(memo);
    return memo;
  }

  /** Zone stats loaded while it is open, by column; an empty list for a column without any. */
  public static final class Memo implements AutoCloseable {
    private final Dataset dataset;
    private final Map<String, List<ZoneStats>> stats = new HashMap<>();

    private Memo(Dataset dataset) {
      this.dataset = dataset;
    }

    @Override
    public void close() {
      MEMO.remove();
    }
  }

  /** Loads zone stats for every requested column, without consulting index coverage. */
  public static Map<String, List<ZoneStats>> load(Dataset dataset, Set<String> columns) {
    Memo memo = MEMO.get();
    Map<String, List<ZoneStats>> loaded =
        memo != null && memo.dataset == dataset ? memo.stats : new HashMap<>();
    Map<String, List<ZoneStats>> result = new HashMap<>();
    Schema schema = null;
    for (String col : columns) {
      List<ZoneStats> stats = loaded.get(col);
      if (stats == null) {
        if (schema == null) {
          schema = dataset.getSchema();
        }
        stats = loadColumn(dataset, schema, col);
        loaded.put(col, stats);
      }
      if (!stats.isEmpty()) {
        result.put(col, stats);
      }
    }
    return result;
  }

  private static List<ZoneStats> loadColumn(Dataset dataset, Schema schema, String col) {
    try {
      List<ZoneStats> stats = dataset.getZonemapStats(col);
      if (stats.isEmpty()) {
        return Collections.emptyList();
      }
      Field field = LanceScanBuilder.findField(schema.getFields(), col);
      if (field == null) {
        LOG.debug("Cannot resolve the type of column '{}'; skipping its zonemap stats", col);
        return Collections.emptyList();
      }
      List<ZoneStats> sparkStats = ZonemapFragmentPruner.toSparkUnits(stats, field.getType());
      if (sparkStats == null) {
        LOG.debug("Zonemap bounds for '{}' do not fit Spark's unit; skipping them", col);
        return Collections.emptyList();
      }
      return sparkStats;
    } catch (Exception e) {
      LOG.debug("Failed to load zonemap stats for column '{}': {}", col, e.getMessage());
      return Collections.emptyList();
    }
  }
}
