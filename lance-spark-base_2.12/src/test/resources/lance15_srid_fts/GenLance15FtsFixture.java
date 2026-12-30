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

import org.apache.arrow.c.ArrowArrayStream;
import org.apache.arrow.c.Data;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.ArrowReader;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.lance.Dataset;
import org.lance.WriteParams;
import org.lance.index.IndexParams;
import org.lance.index.IndexType;
import org.lance.index.scalar.InvertedIndexParams;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;
import java.util.Optional;

/**
 * Generates {@code merge_fts.lance} using lance-core 15.0.0 so the fixture retains a Lance 15
 * row-ID-based FTS index (formatVersion 3) on a stable-row-ID table.
 */
public class GenLance15FtsFixture {
  public static void main(String[] args) throws Exception {
    if (args.length != 1) {
      throw new IllegalArgumentException("Usage: GenLance15FtsFixture <output-dataset-uri>");
    }
    String uri = args[0];
    Schema schema =
        new Schema(
            Arrays.asList(
                new Field("id", FieldType.notNullable(new ArrowType.Int(32, true)), null),
                new Field("body", FieldType.nullable(new ArrowType.Utf8()), null)));
    try (BufferAllocator allocator = new RootAllocator();
        ArrowReader reader =
            new ArrowReader(allocator) {
              private boolean emitted = false;

              @Override
              public boolean loadNextBatch() throws IOException {
                if (emitted) {
                  return false;
                }
                emitted = true;
                VectorSchemaRoot root = getVectorSchemaRoot();
                IntVector idVec = (IntVector) root.getVector("id");
                VarCharVector bodyVec = (VarCharVector) root.getVector("body");
                idVec.allocateNew(3);
                bodyVec.allocateNew(3);
                idVec.set(0, 1);
                bodyVec.set(0, "red".getBytes(StandardCharsets.UTF_8));
                idVec.set(1, 2);
                bodyVec.set(1, "blue".getBytes(StandardCharsets.UTF_8));
                idVec.set(2, 3);
                bodyVec.set(2, "green".getBytes(StandardCharsets.UTF_8));
                root.setRowCount(3);
                return true;
              }

              @Override
              public long bytesRead() {
                return 0;
              }

              @Override
              protected void closeReadSource() {}

              @Override
              protected Schema readSchema() {
                return schema;
              }
            };
        ArrowArrayStream stream = ArrowArrayStream.allocateNew(allocator)) {
      Data.exportArrayStream(allocator, reader, stream);
      WriteParams params = new WriteParams.Builder().withEnableStableRowIds(true).build();
      try (Dataset ds = Dataset.create(allocator, stream, uri, params)) {
        ds.createIndex(
            Collections.singletonList("body"),
            IndexType.INVERTED,
            Optional.of("body_idx"),
            IndexParams.builder()
                .setScalarIndexParams(InvertedIndexParams.builder().formatVersion(3).build())
                .build(),
            true);
      }
    }
  }
}
