# CREATE TABLE

Create new Lance tables with SQL DDL statements or DataFrames.

## Basic Table Creation

=== "SQL"
    ```sql
    CREATE TABLE users (
        id BIGINT NOT NULL,
        name STRING,
        email STRING,
        created_at TIMESTAMP
    );
    ```

=== "Python"
    ```python
    # Create DataFrame
    data = [
    (1, "Alice", "alice@example.com"),
    (2, "Bob", "bob@example.com"),
    (3, "Charlie", "charlie@example.com")
    ]
    df = spark.createDataFrame(data, ["id", "name", "email"])

    # Write as new table using catalog
    df.writeTo("users").create()
    ```

=== "Scala"
    ```scala
    import spark.implicits._

    // Create DataFrame
    val data = Seq(
        (1, "Alice", "alice@example.com"),
        (2, "Bob", "bob@example.com"),
        (3, "Charlie", "charlie@example.com")
    )
    val df = data.toDF("id", "name", "email")

    // Write as new table using catalog
    df.writeTo("users").create()
    ```

=== "Java"
    ```java
    import org.apache.spark.sql.types.*;
    import org.apache.spark.sql.Row;
    import org.apache.spark.sql.RowFactory;

    // Create DataFrame
    List<Row> data = Arrays.asList(
        RowFactory.create(1L, "Alice", "alice@example.com"),
        RowFactory.create(2L, "Bob", "bob@example.com"),
        RowFactory.create(3L, "Charlie", "charlie@example.com")
    );

    StructType schema = new StructType(new StructField[]{
        new StructField("id", DataTypes.LongType, false, Metadata.empty()),
        new StructField("name", DataTypes.StringType, true, Metadata.empty()),
        new StructField("email", DataTypes.StringType, true, Metadata.empty())
    });

    Dataset<Row> df = spark.createDataFrame(data, schema);

    // Write as new table using catalog
    df.writeTo("users").create();
    ```

## Table Properties

SQL `OPTIONS` and `TBLPROPERTIES` persist configuration with the table, including in CTAS.
Spark's `option.` aliases are stored under the unprefixed key, preserving its case;
the prefixed value takes precedence if both forms are supplied.
Supported settings can be reused across sessions and engines:

```sql
CREATE TABLE documents (id BIGINT, content BINARY) USING lance
OPTIONS ('lance.compaction.batch_size' = '64')
TBLPROPERTIES ('lance.compaction.max_bytes_per_file' = '536870912');
```

Use `SHOW TBLPROPERTIES` to inspect saved properties and [ALTER TABLE](alter-table.md)
to update or remove them. See [OPTIMIZE](optimize.md) for the compaction settings above.

`REPLACE TABLE` and `CREATE OR REPLACE TABLE` update supplied properties and retain
unspecified ones. `enable_stable_row_ids` is stored in the Lance manifest rather than table
config: replacing an existing table preserves its manifest state and rejects a contradicting
`enable_stable_row_ids` property. Registering an existing dataset with `LOCATION` leaves its
config unchanged and also rejects a contradicting `enable_stable_row_ids` property.

CREATE, REPLACE, and ALTER SET do not persist `storage.*`, `transaction_properties`, or
`transaction_properties.*`, including their `option.*` aliases.

With DataFrame V2, `.tableProperty(...)` persists configuration;
`.option(...)` applies only to the current operation.

## Stable Row IDs

Enable stable row IDs so `_rowid` remains unchanged across `UPDATE`, `MERGE INTO`, and
`OPTIMIZE` (and to enable the `_row_created_at_version` and `_row_last_updated_at_version`
metadata columns):

=== "SQL"
    ```sql
    CREATE TABLE users (
        id BIGINT NOT NULL,
        name STRING
    ) USING lance
    TBLPROPERTIES ('enable_stable_row_ids' = 'true');
    ```

=== "Python"
    ```python
    df.writeTo("users") \
        .tableProperty("enable_stable_row_ids", "true") \
        .create()
    ```

=== "Scala"
    ```scala
    df.writeTo("users")
        .tableProperty("enable_stable_row_ids", "true")
        .create()
    ```

=== "Java"
    ```java
    df.writeTo("users")
        .tableProperty("enable_stable_row_ids", "true")
        .create();
    ```

To enable stable row IDs by default for all new tables in a catalog, set
`spark.sql.catalog.<name>.enable_stable_row_ids=true` (see [Configuration](../../config.md#basic-setup)).
To enable stable row IDs on an existing table, see [ALTER TABLE](alter-table.md#enable-stable-row-ids).

## Complex Data Types

=== "SQL"
    ```sql
    CREATE TABLE events (
        event_id BIGINT NOT NULL,
        user_id BIGINT,
        event_type STRING,
        tags ARRAY<STRING>,
        metadata STRUCT<
            source: STRING,
            version: INT,
            processed_at: TIMESTAMP
        >,
        occurred_at TIMESTAMP
    );
    ```

## Vector Columns

Lance supports vector (embedding) columns for AI workloads. These columns are stored internally as Arrow `FixedSizeList[n]` where `n` is the vector dimension. Since Spark SQL doesn't have a native fixed-size array type, you must use `ARRAY<FLOAT>` or `ARRAY<DOUBLE>` with table properties to specify the fixed dimension. The Lance-Spark connector will automatically convert these to the appropriate Arrow FixedSizeList format during write operations.

### Supported Types

- **Element Types**: `FLOAT` (float32), `DOUBLE` (float64), `FLOAT` with float16 flag (half-precision)
- **Requirements**:
    - All vectors in a column must have the same dimension
    - Dimension is specified via table properties

### Creating Vector Columns

To create a table with vector columns, use the table property pattern `<column_name>.arrow.fixed-size-list.size` with the dimension as the value:

=== "SQL"
    ```sql
    CREATE TABLE embeddings_table (
        id INT NOT NULL,
        text STRING,
        embeddings ARRAY<FLOAT> NOT NULL
    ) USING lance
    TBLPROPERTIES (
        'embeddings.arrow.fixed-size-list.size' = '128'
    );
    ```

=== "Python"
    ```python
    import numpy as np

    # Create DataFrame with vector data
    data = [(i, np.random.rand(128).astype(np.float32).tolist()) for i in range(100)]
    df = spark.createDataFrame(data, ["id", "embeddings"])

    # Write to Lance table with tableProperty
    df.writeTo("embeddings_table") \
        .tableProperty("embeddings.arrow.fixed-size-list.size", "128") \
        .createOrReplace()
    ```

=== "Scala"
    ```scala
    import scala.util.Random

    // Create DataFrame with vector data
    val data = (0 until 100).map { i =>
      (i, Array.fill(128)(Random.nextFloat()))
    }
    val df = data.toDF("id", "embeddings")

    // Write to Lance table with tableProperty
    df.writeTo("embeddings_table")
      .tableProperty("embeddings.arrow.fixed-size-list.size", "128")
      .createOrReplace()
    ```

=== "Java"
    ```java
    // Create DataFrame with vector data
    List<Row> rows = new ArrayList<>();
    Random random = new Random();
    for (int i = 0; i < 100; i++) {
        float[] vector = new float[128];
        for (int j = 0; j < 128; j++) {
            vector[j] = random.nextFloat();
        }
        rows.add(RowFactory.create(i, vector));
    }

    StructType schema = new StructType(new StructField[] {
        DataTypes.createStructField("id", DataTypes.IntegerType, false),
        DataTypes.createStructField("embeddings",
            DataTypes.createArrayType(DataTypes.FloatType, false), false)
    });

    Dataset<Row> df = spark.createDataFrame(rows, schema);

    // Write to Lance table with tableProperty
    df.writeTo("embeddings_table")
        .tableProperty("embeddings.arrow.fixed-size-list.size", "128")
        .createOrReplace();
    ```

### Float16 (Half-Precision) Vector Columns

For memory-efficient vector storage, Lance supports float16 (half-precision) vectors. Float16 vectors use 2 bytes per element instead of 4 bytes (float32), cutting storage in half. This is useful for large-scale similarity search where the precision loss is acceptable.

Since Spark has no native float16 type, float16 vectors are declared as `ARRAY<FLOAT>` with an additional table property `<column_name>.arrow.float16 = 'true'`. The connector automatically narrows float32 values to float16 during writes and widens back to float32 during reads.

!!! note
    Float16 requires Arrow 18+ (Spark 4.0+). The `arrow.fixed-size-list.size` property must also be set on the same column.

=== "SQL"
    ```sql
    CREATE TABLE embeddings_f16 (
        id INT NOT NULL,
        text STRING,
        embeddings ARRAY<FLOAT> NOT NULL
    ) USING lance
    TBLPROPERTIES (
        'embeddings.arrow.fixed-size-list.size' = '128',
        'embeddings.arrow.float16' = 'true'
    );
    ```

=== "Python"
    ```python
    import numpy as np

    # Create DataFrame with vector data (float32 values will be narrowed to float16)
    data = [(i, np.random.rand(128).astype(np.float32).tolist()) for i in range(100)]
    df = spark.createDataFrame(data, ["id", "embeddings"])

    # Write to Lance table with float16 encoding
    df.writeTo("embeddings_f16") \
        .tableProperty("embeddings.arrow.fixed-size-list.size", "128") \
        .tableProperty("embeddings.arrow.float16", "true") \
        .createOrReplace()
    ```

=== "Scala"
    ```scala
    import scala.util.Random

    // Create DataFrame with vector data
    val data = (0 until 100).map { i =>
      (i, Array.fill(128)(Random.nextFloat()))
    }
    val df = data.toDF("id", "embeddings")

    // Write to Lance table with float16 encoding
    df.writeTo("embeddings_f16")
      .tableProperty("embeddings.arrow.fixed-size-list.size", "128")
      .tableProperty("embeddings.arrow.float16", "true")
      .createOrReplace()
    ```

=== "Java"
    ```java
    // Create DataFrame with vector data
    List<Row> rows = new ArrayList<>();
    Random random = new Random();
    for (int i = 0; i < 100; i++) {
        float[] vector = new float[128];
        for (int j = 0; j < 128; j++) {
            vector[j] = random.nextFloat();
        }
        rows.add(RowFactory.create(i, vector));
    }

    StructType schema = new StructType(new StructField[] {
        DataTypes.createStructField("id", DataTypes.IntegerType, false),
        DataTypes.createStructField("embeddings",
            DataTypes.createArrayType(DataTypes.FloatType, false), false)
    });

    Dataset<Row> df = spark.createDataFrame(rows, schema);

    // Write to Lance table with float16 encoding
    df.writeTo("embeddings_f16")
        .tableProperty("embeddings.arrow.fixed-size-list.size", "128")
        .tableProperty("embeddings.arrow.float16", "true")
        .createOrReplace();
    ```

## Blob Columns

Lance supports blob encoding for large binary data. Blob columns store large binary values (typically > 64KB) out-of-line in a separate blob file, which improves query performance when not accessing the blob data directly.

### Supported Types

- **Column Type**: `BINARY`
- **Requirements**:
    - Column must be nullable (blob data is not materialized when read, so nullability is required)
    - Blob encoding is specified via table properties

### Creating Blob Columns

To create a table with blob columns, use the table property pattern `<column_name>.lance.encoding` with the value `'blob'`.

When neither the table nor the catalog sets `file_format_version`, the table follows Lance's default version
(`2.2`) and the blob columns are written as blob v2, so reads expose them as descriptor structs
([Blob v2 Writes](../../config.md#blob-v2-writes)).
Set `file_format_version = '2.1'` (or `'2.0'`) for the legacy v1 encoding, which reads back as `BINARY`.
Creating a table from a schema taken from an existing v1 blob table keeps v1 automatically:

=== "SQL"
    ```sql
    CREATE TABLE documents (
        id INT NOT NULL,
        title STRING,
        content BINARY
    ) USING lance
    TBLPROPERTIES (
        'content.lance.encoding' = 'blob'
    );
    ```

=== "Python"
    ```python
    # Create DataFrame with binary data
    data = [
        (1, "Document 1", bytearray(b"Large binary content..." * 10000)),
        (2, "Document 2", bytearray(b"Another large file..." * 10000))
    ]
    df = spark.createDataFrame(data, ["id", "title", "content"])

    # Write to Lance table with blob encoding
    df.writeTo("documents") \
        .tableProperty("content.lance.encoding", "blob") \
        .createOrReplace()
    ```

=== "Scala"
    ```scala
    // Create DataFrame with binary data
    val data = Seq(
      (1, "Document 1", Array.fill[Byte](1000000)(0x42)),
      (2, "Document 2", Array.fill[Byte](1000000)(0x43))
    )
    val df = data.toDF("id", "title", "content")

    // Write to Lance table with blob encoding
    df.writeTo("documents")
      .tableProperty("content.lance.encoding", "blob")
      .createOrReplace()
    ```

=== "Java"
    ```java
    // Create DataFrame with binary data
    byte[] largeData1 = new byte[1000000];
    byte[] largeData2 = new byte[1000000];
    Arrays.fill(largeData1, (byte) 0x42);
    Arrays.fill(largeData2, (byte) 0x43);

    List<Row> data = Arrays.asList(
        RowFactory.create(1, "Document 1", largeData1),
        RowFactory.create(2, "Document 2", largeData2)
    );

    StructType schema = new StructType(new StructField[]{
        DataTypes.createStructField("id", DataTypes.IntegerType, false),
        DataTypes.createStructField("title", DataTypes.StringType, true),
        DataTypes.createStructField("content", DataTypes.BinaryType, true)
    });

    Dataset<Row> df = spark.createDataFrame(data, schema);

    // Write to Lance table with blob encoding
    df.writeTo("documents")
        .tableProperty("content.lance.encoding", "blob")
        .createOrReplace();
    ```

### Blob v2 Columns

To create blob v2 columns, set the blob encoding property and use `file_format_version = '2.2'` or higher,
or leave `file_format_version` unset and let Lance apply its default (`2.2`).

Spark writes blob v2 columns as `BINARY` and reads expose descriptor structs ([Blob v2 Reads](../../config.md#blob-v2-reads)).

=== "SQL"
    ```sql
    CREATE TABLE documents (
        id INT NOT NULL,
        content BINARY
    ) USING lance
    TBLPROPERTIES (
        'content.lance.encoding' = 'blob',
        'file_format_version' = '2.2'
    );
    ```

=== "Python"
    ```python
    df.writeTo("documents") \
        .tableProperty("content.lance.encoding", "blob") \
        .tableProperty("file_format_version", "2.2") \
        .createOrReplace()
    ```


#### CTAS from a blob v2 source

```sql
CREATE TABLE documents_copy USING lance
AS SELECT id, content FROM documents;
```

The new table picks up `file_format_version = '2.2'` when the query includes blob v2 columns. A lower explicit version is rejected.

Same rules as [INSERT INTO](../dml/insert-into.md#copying-blob-v2-columns).

## Large String Columns

Lance supports large string columns for storing very large text data. By default, Arrow uses `Utf8` (VarChar) type with 32-bit offsets, which limits total string data to 2GB per batch. For columns containing very large strings (e.g., document content, base64-encoded data), you can use `LargeUtf8` (LargeVarChar) with 64-bit offsets.

### When to Use Large Strings

Use large string columns when:

- Individual string values may exceed several MB
- Total string data per batch may exceed 2GB
- You encounter `OversizedAllocationException` errors during writes

### Creating Large String Columns

To create a table with large string columns, use the table property pattern `<column_name>.arrow.large_var_char` with the value `'true'`:

=== "SQL"
    ```sql
    CREATE TABLE articles (
        id INT NOT NULL,
        title STRING,
        content STRING
    ) USING lance
    TBLPROPERTIES (
        'content.arrow.large_var_char' = 'true'
    );
    ```

=== "Python"
    ```python
    # Create DataFrame with large string content
    data = [
        (1, "Article 1", "Very long content..." * 100000),
        (2, "Article 2", "Another long article..." * 100000)
    ]
    df = spark.createDataFrame(data, ["id", "title", "content"])

    # Write to Lance table with large string support
    df.writeTo("articles") \
        .tableProperty("content.arrow.large_var_char", "true") \
        .createOrReplace()
    ```

=== "Scala"
    ```scala
    // Create DataFrame with large string content
    val data = Seq(
      (1, "Article 1", "Very long content..." * 100000),
      (2, "Article 2", "Another long article..." * 100000)
    )
    val df = data.toDF("id", "title", "content")

    // Write to Lance table with large string support
    df.writeTo("articles")
      .tableProperty("content.arrow.large_var_char", "true")
      .createOrReplace()
    ```

=== "Java"
    ```java
    // Create DataFrame with large string content
    String largeContent1 = String.join("", Collections.nCopies(100000, "Very long content..."));
    String largeContent2 = String.join("", Collections.nCopies(100000, "Another long article..."));

    List<Row> data = Arrays.asList(
        RowFactory.create(1, "Article 1", largeContent1),
        RowFactory.create(2, "Article 2", largeContent2)
    );

    StructType schema = new StructType(new StructField[]{
        DataTypes.createStructField("id", DataTypes.IntegerType, false),
        DataTypes.createStructField("title", DataTypes.StringType, true),
        DataTypes.createStructField("content", DataTypes.StringType, true)
    });

    Dataset<Row> df = spark.createDataFrame(data, schema);

    // Write to Lance table with large string support
    df.writeTo("articles")
        .tableProperty("content.arrow.large_var_char", "true")
        .createOrReplace();
    ```

## Column Compression

Lance supports per-column compression and encoding tuning via table properties. These properties
map `<column>.lance.<key>` TBLPROPERTIES to `lance-encoding:<key>` Arrow field metadata, which the
Lance Rust encoder reads at write time.

### Supported keys (Spark connector)

These five `<column>.lance.*` properties are mapped to Arrow field metadata by the connector. Other
`lance.*` keys are ignored until implemented.

| TBLPROPERTIES key | Arrow field metadata key | Valid values |
|---|---|---|
| `<col>.lance.compression` | `lance-encoding:compression` | `zstd`, `lz4`, `fsst`, `none` |
| `<col>.lance.compression-level` | `lance-encoding:compression-level` | integer string (codec-specific) |
| `<col>.lance.structural-encoding` | `lance-encoding:structural-encoding` | `miniblock`, `fullzip` |
| `<col>.lance.rle-threshold` | `lance-encoding:rle-threshold` | float string in `(0.0, 1.0]` |
| `<col>.lance.bss` | `lance-encoding:bss` | `off`, `on`, `auto` |

Invalid values produce a clear `IllegalArgumentException` at table creation time.

**Scope**: only top-level columns are supported. Nested field addressing is deferred.

### Deferred keys (not wired in Spark yet)

The following keys are recognized by lance-core but are not mapped from Spark TBLPROPERTIES yet.
They are silently ignored if present:

- `<col>.lance.dict-divisor`
- `<col>.lance.dict-size-ratio`
- `<col>.lance.dict-values-compression`
- `<col>.lance.dict-values-compression-level`
- `<col>.lance.minichunk-size`

### ALTER TABLE Limitation

See [ALTER TABLE limitations](alter-table.md#limitations) for rules on changing schema and
encoding properties.

### Example

=== "SQL"
    ```sql
    CREATE TABLE events (
        id BIGINT,
        payload STRING,
        ts BIGINT
    ) USING lance
    TBLPROPERTIES (
        'payload.lance.compression'       = 'zstd',
        'payload.lance.compression-level' = '3',
        'ts.lance.compression'            = 'none'
    );
    ```

=== "Python"
    ```python
    from pyspark.sql.types import StructType, StructField, LongType, StringType

    schema = StructType([
        StructField("id",      LongType(),   False),
        StructField("payload", StringType(), True),
        StructField("ts",      LongType(),   True),
    ])
    data = [(1, "hello", 1000), (2, "world", 2000)]
    df = spark.createDataFrame(data, schema)

    df.writeTo("events") \
        .tableProperty("payload.lance.compression", "zstd") \
        .tableProperty("payload.lance.compression-level", "3") \
        .tableProperty("ts.lance.compression", "none") \
        .createOrReplace()
    ```

=== "Scala"
    ```scala
    val schema = StructType(Seq(
      StructField("id",      LongType,   nullable = false),
      StructField("payload", StringType, nullable = true),
      StructField("ts",      LongType,   nullable = true),
    ))
    val data = Seq((1L, "hello", 1000L), (2L, "world", 2000L))
    val df = data.toDF("id", "payload", "ts")

    df.writeTo("events")
      .tableProperty("payload.lance.compression", "zstd")
      .tableProperty("payload.lance.compression-level", "3")
      .tableProperty("ts.lance.compression", "none")
      .createOrReplace()
    ```

=== "Java"
    ```java
    import org.apache.spark.sql.types.*;

    StructType schema = new StructType(new StructField[]{
        DataTypes.createStructField("id",      DataTypes.LongType,   false),
        DataTypes.createStructField("payload", DataTypes.StringType, true),
        DataTypes.createStructField("ts",      DataTypes.LongType,   true),
    });

    List<Row> data = Arrays.asList(
        RowFactory.create(1L, "hello", 1000L),
        RowFactory.create(2L, "world", 2000L)
    );

    Dataset<Row> df = spark.createDataFrame(data, schema);

    df.writeTo("events")
        .tableProperty("payload.lance.compression", "zstd")
        .tableProperty("payload.lance.compression-level", "3")
        .tableProperty("ts.lance.compression", "none")
        .createOrReplace();
    ```
