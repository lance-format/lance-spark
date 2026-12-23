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
package org.lance.spark.sharding;

import org.lance.Dataset;
import org.lance.memwal.MemWalIndexDetails;
import org.lance.memwal.ShardingField;
import org.lance.memwal.ShardingSpec;
import org.lance.spark.LanceRuntime;
import org.lance.spark.LanceSparkWriteOptions;
import org.lance.spark.clustering.FragmentKeyFunction;
import org.lance.spark.utils.Utils;

import org.apache.spark.sql.types.StructType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/** Keys rows by a MemWAL sharding spec, which Lance evaluates natively in batches. */
final class ShardingFragmentKeyFunction implements FragmentKeyFunction {
  private static final long serialVersionUID = 1L;
  private static final Logger LOG = LoggerFactory.getLogger(ShardingFragmentKeyFunction.class);

  private final ShardingSpecSnapshot shardingSpec;

  ShardingFragmentKeyFunction(ShardingSpec shardingSpec) {
    this.shardingSpec = ShardingSpecSnapshot.from(shardingSpec);
  }

  @Override
  public Evaluator open(
      StructType writeSchema,
      LanceSparkWriteOptions writeOptions,
      Map<String, String> initialStorageOptions) {
    return new ShardingBatchKeyEvaluator(
        writeSchema, writeOptions, shardingBinding(writeOptions, initialStorageOptions));
  }

  private ShardingBatchKeyEvaluator.ShardingBinding shardingBinding(
      LanceSparkWriteOptions writeOptions, Map<String, String> initialStorageOptions) {
    // A write that is not pinned to a version creates or replaces the table (see
    // LanceBatchWrite), and a spec without source ids is the statement's own. A table already at
    // the location is the one being replaced, so its spec is not the one to shard the rows by.
    if (writeOptions.getRef() == null && !shardingSpec.hasSourceIds()) {
      return new ShardingBatchKeyEvaluator.ShardingBinding(shardingSpec.toShardingSpec(), null);
    }
    try (Dataset dataset =
        Utils.openDatasetBuilder(
                writeOptions.toBuilder()
                    .storageOptions(
                        LanceRuntime.mergeStorageOptions(
                            writeOptions.getStorageOptions(), initialStorageOptions))
                    .build())
            .build()) {
      Optional<MemWalIndexDetails> details = dataset.memWalIndexDetails();
      if (details.isPresent() && !details.get().shardingSpecs().isEmpty()) {
        return new ShardingBatchKeyEvaluator.ShardingBinding(
            details.get().shardingSpecs().get(0), dataset.getLanceSchema());
      }
    } catch (RuntimeException e) {
      if (shardingSpec.hasSourceIds()) {
        throw e;
      }
      // The spec is the statement's own, which needs no table metadata to be evaluated.
      LOG.warn("Falling back to in-memory sharding metadata for sharded write", e);
    }
    return new ShardingBatchKeyEvaluator.ShardingBinding(shardingSpec.toShardingSpec(), null);
  }

  private static final class ShardingSpecSnapshot implements Serializable {
    private static final long serialVersionUID = 1L;

    private final int specId;
    private final List<ShardingFieldSnapshot> fields;

    private ShardingSpecSnapshot(int specId, List<ShardingFieldSnapshot> fields) {
      this.specId = specId;
      this.fields = fields;
    }

    private static ShardingSpecSnapshot from(ShardingSpec spec) {
      List<ShardingFieldSnapshot> fields = new ArrayList<>();
      for (ShardingField field : spec.fields()) {
        fields.add(ShardingFieldSnapshot.from(field));
      }
      return new ShardingSpecSnapshot(spec.specId(), fields);
    }

    private ShardingSpec toShardingSpec() {
      List<ShardingField> restored = new ArrayList<>();
      for (ShardingFieldSnapshot field : fields) {
        restored.add(field.toShardingField());
      }
      return new ShardingSpec(specId, restored);
    }

    private boolean hasSourceIds() {
      for (ShardingFieldSnapshot field : fields) {
        if (!field.sourceIds.isEmpty()) {
          return true;
        }
      }
      return false;
    }
  }

  private static final class ShardingFieldSnapshot implements Serializable {
    private static final long serialVersionUID = 1L;

    private final String fieldId;
    private final List<Integer> sourceIds;
    private final String transform;
    private final String expression;
    private final String resultType;
    private final Map<String, String> parameters;

    private ShardingFieldSnapshot(
        String fieldId,
        List<Integer> sourceIds,
        String transform,
        String expression,
        String resultType,
        Map<String, String> parameters) {
      this.fieldId = fieldId;
      this.sourceIds = sourceIds;
      this.transform = transform;
      this.expression = expression;
      this.resultType = resultType;
      this.parameters = parameters;
    }

    private static ShardingFieldSnapshot from(ShardingField field) {
      return new ShardingFieldSnapshot(
          field.fieldId(),
          new ArrayList<>(field.sourceIds()),
          field.transform().orElse(null),
          field.expression().orElse(null),
          field.resultType(),
          new HashMap<>(field.parameters()));
    }

    private ShardingField toShardingField() {
      return new ShardingField(fieldId, sourceIds, transform, expression, resultType, parameters);
    }
  }
}
