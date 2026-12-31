# INSERT INTO

Add data to existing Lance tables using SQL or DataFrames.

To attach metadata to the same commit, use DataFrame `transaction_properties.<key>`
options, the JSON `transaction_properties` option, or `LanceSpark.executeSql` for
a SQL statement. See
[Per-write Transaction Properties](../../config.md#per-write-transaction-properties)
for examples, validation and operation-isolation guarantees.

Writes to existing timestamp columns preserve their Arrow unit and timezone.
Spark uses microsecond precision: second/millisecond columns round values down,
while nanosecond values lose sub-microsecond precision when read through Spark.
Conversions outside the target unit's range are rejected. New timestamp columns
continue to use microseconds. Arrow `duration` columns read as `INTERVAL DAY TO SECOND`
in any unit, and writes to them keep their unit in the same way. Map keys can contain
only microsecond durations because rounding can make distinct keys equal. `UPDATE` and `MERGE`
rewrite each row they change, so nanosecond timestamps and durations in those rows lose
their sub-microsecond digits even when the command does not set them.

Writes into an existing table, including `INSERT OVERWRITE`, keep its unsigned
integer columns unsigned. Spark reads `uint8`, `uint16`, `uint32` and `uint64` as
`SMALLINT`, `INT`, `BIGINT` and `BIGINT`, and a write rejects a value outside a
`uint8`, `uint16` or `uint32` column's range. `uint64` values keep all 64 bits:
those of 2^63 or more read as negative numbers, and a negative number is written
with the same bits, so `-1` is stored as 2^64 - 1. Creating or replacing a table,
as `CREATE TABLE AS SELECT`, `REPLACE TABLE` and `saveAsTable` in overwrite mode
do, uses the Spark types even when the query reads an unsigned column.

## Basic Insert

=== "SQL"
    ```sql
    INSERT INTO users VALUES
        (4, 'David', 'david@example.com', '2024-01-15 10:30:00'),
        (5, 'Eva', 'eva@example.com', '2024-01-15 11:45:00');
    ```

=== "Python"
    ```python
    # Create new data
    new_data = [
        (8, "Henry", "henry@example.com"),
        (9, "Ivy", "ivy@example.com")
    ]
    new_df = spark.createDataFrame(new_data, ["id", "name", "email"])

    # Append to existing table
    new_df.writeTo("users").append()

    # Alternative: use traditional write API with mode
    new_df.write.mode("append").saveAsTable("users")
    ```

=== "Scala"
    ```scala
    // Create new data
    val newData = Seq(
        (8, "Henry", "henry@example.com"),
        (9, "Ivy", "ivy@example.com")
    )
    val newDF = newData.toDF("id", "name", "email")

    // Append to existing table
    newDF.writeTo("users").append()

    // Alternative: use traditional write API with mode
    newDF.write.mode("append").saveAsTable("users")
    ```

=== "Java"
    ```java
    // Create new data
    List<Row> newData = Arrays.asList(
        RowFactory.create(8L, "Henry", "henry@example.com"),
        RowFactory.create(9L, "Ivy", "ivy@example.com")
    );
    Dataset<Row> newDF = spark.createDataFrame(newData, schema);

    // Append to existing table
    newDF.writeTo("users").append();

    // Alternative: use traditional write API with mode
    newDF.write().mode("append").saveAsTable("users");
    ```

## Insert with Column Specification

=== "SQL"
    ```sql
    INSERT INTO users (id, name, email) VALUES
        (6, 'Frank', 'frank@example.com'),
        (7, 'Grace', 'grace@example.com');
    ```

## Insert from SELECT

=== "SQL"
    ```sql
    INSERT INTO users
    SELECT user_id as id, username as name, email_address as email, signup_date as created_at
    FROM staging.user_signups
    WHERE signup_date >= '2024-01-01';
    ```

## Insert with Complex Data Types

=== "SQL"
    ```sql
    INSERT INTO events VALUES (
        1001,
        123,
        'page_view',
        array('web', 'desktop'),
        struct('web_app', 1, '2024-01-15 12:00:00'),
        '2024-01-15 12:00:00'
    );
    ```

## Writing Vector Data

If you created a table with the `arrow.fixed-size-list.size` property (see [CREATE TABLE](../ddl/create-table.md#vector-columns)), 
subsequent writes will automatically use `FixedSizeList`. No additional configuration is needed:

=== "SQL"
    ```sql
    -- Insert vector data (example with small vectors for clarity)
    INSERT INTO embeddings_table VALUES
        (10, 'new text', array(0.1, 0.2, 0.3, ...)); -- 128 float values
    ```

=== "Python"
    ```python
    # Table was created with: 'embeddings.arrow.fixed-size-list.size' = '128'
    # Subsequent writes automatically use FixedSizeList encoding

    # Plain schema WITHOUT metadata - it just works!
    data = [(i, [float(j) for j in range(128)]) for i in range(10, 20)]
    df = spark.createDataFrame(data, ["id", "embeddings"])

    df.writeTo("embeddings_table").append()
    ```

=== "Scala"
    ```scala
    // Table was created with: 'embeddings.arrow.fixed-size-list.size' = '128'
    // Subsequent writes automatically use FixedSizeList encoding

    val data = (10 until 20).map { i =>
      (i, Array.fill(128)(Random.nextFloat()))
    }
    val df = data.toDF("id", "embeddings")

    df.writeTo("embeddings_table").append()
    ```

=== "Java"
    ```java
    // Table was created with: 'embeddings.arrow.fixed-size-list.size' = '128'
    // Subsequent writes automatically use FixedSizeList encoding

    List<Row> rows = new ArrayList<>();
    for (int i = 10; i < 20; i++) {
        float[] vector = new float[128];
        for (int j = 0; j < 128; j++) {
            vector[j] = random.nextFloat();
        }
        rows.add(RowFactory.create(i, vector));
    }
    Dataset<Row> df = spark.createDataFrame(rows, schema);

    df.writeTo("embeddings_table").append();
    ```

## Writing Blob Data

If you created a table with the `lance.encoding` property (see [CREATE TABLE](../ddl/create-table.md#blob-columns)), 
subsequent writes will automatically use blob encoding. No additional configuration is needed:

=== "SQL"
    ```sql
    -- Insert blob data (example with binary literals)
    INSERT INTO documents VALUES
        (3, 'Document 3', X'48656C6C6F576F726C64');
    ```

=== "Python"
    ```python
    # Table was created with: 'content.lance.encoding' = 'blob'
    # Subsequent writes automatically use blob encoding

    # Plain schema WITHOUT metadata - it just works!
    data = [(i, f"Document {i}", bytearray(b"Large content..." * 10000)) for i in range(10, 20)]
    df = spark.createDataFrame(data, ["id", "title", "content"])

    df.writeTo("documents").append()
    ```

=== "Scala"
    ```scala
    // Table was created with: 'content.lance.encoding' = 'blob'
    // Subsequent writes automatically use blob encoding

    val data = (10 until 20).map { i =>
      (i, s"Document $i", Array.fill[Byte](100000)(0x42))
    }
    val df = data.toDF("id", "title", "content")

    df.writeTo("documents").append()
    ```

=== "Java"
    ```java
    // Table was created with: 'content.lance.encoding' = 'blob'
    // Subsequent writes automatically use blob encoding

    List<Row> data = new ArrayList<>();
    for (int i = 10; i < 20; i++) {
        byte[] content = new byte[100000];
        Arrays.fill(content, (byte) 0x42);
        data.add(RowFactory.create(i, "Document " + i, content));
    }
    Dataset<Row> df = spark.createDataFrame(data, schema);

    df.writeTo("documents").append();
    ```


### Copying blob v2 columns

Blob v2 columns [read as descriptor structs](../../config.md#blob-v2-reads). Copy them with a direct select:

```sql
INSERT INTO documents_copy SELECT id, content FROM documents;
```

Only direct column references (or simple aliases) from a single Lance source table are
copied this way; `ORDER BY` and `LIMIT` on the SELECT are supported. `writeTo().append()`
and `.overwrite()` work the same way. Transformed values (e.g. `content.size`),
`DISTINCT`, `GROUP BY`, `UNION`, ordering by the blob column itself, and joins of multiple
blob sources keep their descriptor semantics and cannot be inserted into a blob column. See
[CREATE TABLE](../ddl/create-table.md#ctas-from-a-blob-v2-source) for creating a new
table from a blob v2 query.

On Spark 3.5+, `MERGE INTO` and `UPDATE` deep-copy blob v2 columns the same way: a blob
assigned from a source column (`SET t.content = s.content`) is copied from the source table,
and blobs the command does not touch are carried forward from the target. Additional
limitations apply:

- Assigning a binary literal to a blob v2 column through `UPDATE` or `MERGE` is rejected at
  analysis; use `INSERT` for direct binary writes.
- Dynamic partition overwrite is not supported.
- On Spark 3.4, `MERGE` and `UPDATE` are not supported for blob v2 tables.

## Writing Large String Data

If you created a table with the `arrow.large_var_char` property (see [CREATE TABLE](../ddl/create-table.md#large-string-columns)), 
subsequent writes will automatically use `LargeVarCharVector`. No additional configuration is needed:

=== "SQL"
    ```sql
    -- Insert large string data
    INSERT INTO articles VALUES
        (3, 'Article 3', 'Very long article content...');
    ```

=== "Python"
    ```python
    # Table was created with: 'content.arrow.large_var_char' = 'true'
    # Subsequent writes automatically use large string encoding

    data = [(i, f"Article {i}", "Long content..." * 100000) for i in range(10, 20)]
    df = spark.createDataFrame(data, ["id", "title", "content"])

    df.writeTo("articles").append()
    ```

=== "Scala"
    ```scala
    // Table was created with: 'content.arrow.large_var_char' = 'true'
    // Subsequent writes automatically use large string encoding

    val data = (10 until 20).map { i =>
      (i, s"Article $i", "Long content..." * 100000)
    }
    val df = data.toDF("id", "title", "content")

    df.writeTo("articles").append()
    ```

=== "Java"
    ```java
    // Table was created with: 'content.arrow.large_var_char' = 'true'
    // Subsequent writes automatically use large string encoding

    String longContent = String.join("", Collections.nCopies(100000, "Long content..."));
    List<Row> data = new ArrayList<>();
    for (int i = 10; i < 20; i++) {
        data.add(RowFactory.create(i, "Article " + i, longContent));
    }
    Dataset<Row> df = spark.createDataFrame(data, schema);

    df.writeTo("articles").append();
    ```

## Write Options

These options control how data is written to Lance datasets. They can be set using the `.option()` method when writing data.

| Option                   | Type    | Default  | Description                                                                          |
|--------------------------|---------|----------|--------------------------------------------------------------------------------------|
| `write_mode`             | String  | `append` | Write mode: `append` to add to existing data, `overwrite` to replace existing data. |
| `max_row_per_file`       | Integer | -        | Maximum number of rows per Lance file.                                               |
| `max_rows_per_group`     | Integer | -        | Maximum number of rows per row group within a file.                                  |
| `max_bytes_per_file`     | Long    | -        | Maximum size in bytes per Lance file.                                                |
| `file_format_version`   | String  | -        | Lance file format version: `LEGACY` or `STABLE`.                                     |
| `batch_size`             | Integer | `8192`   | Number of rows per batch during writing.                                             |
| `max_batch_bytes`        | Long    | `268435456` (256 MiB) | Maximum bytes per write batch. The batch flushes at `batch_size` rows or at this size. |
| `use_queued_write_buffer`| Boolean | `false`  | Use pipelined write buffer for improved throughput.                                  |
| `queue_depth`            | Integer | `8`      | Queue depth for pipelined writes (only used when `use_queued_write_buffer=true`).    |
| `use_large_var_types`    | Boolean | `false`  | Use 64-bit offset vectors for all string/binary columns to avoid 2GB batch limit. See [Large Var Types](#large-var-types).   |
| `blob_pack_file_size_threshold` | Long | `1073741824` (1 GiB) | Maximum size in bytes for blob v2 pack (`.blob`) sidecar files. When a pack file reaches this size, a new one is started. |

!!! note "Stable Row IDs"
    Prefer setting `enable_stable_row_ids` as a table property (`TBLPROPERTIES ('enable_stable_row_ids' = 'true')`, `df.writeTo(...).tableProperty("enable_stable_row_ids", "true").create()`, or catalog default `spark.sql.catalog.<name>.enable_stable_row_ids`). For V1 path writes (`df.write.format("lance").option("enable_stable_row_ids", "true").save(path)`), passing `.option("enable_stable_row_ids", "true")` when creating a new table is also supported. Existing tables always inherit the setting from the Lance manifest and reject contradicting values.

### Example: Controlling File Size

=== "Python"
    ```python
    df.write \
        .format("lance") \
        .option("max_row_per_file", "100000") \
        .option("max_rows_per_group", "10000") \
        .save("/path/to/output.lance")
    ```

=== "Scala"
    ```scala
    df.write
        .format("lance")
        .option("max_row_per_file", "100000")
        .option("max_rows_per_group", "10000")
        .save("/path/to/output.lance")
    ```

=== "Java"
    ```java
    df.write()
        .format("lance")
        .option("max_row_per_file", "100000")
        .option("max_rows_per_group", "10000")
        .save("/path/to/output.lance");
    ```

### Example: Using Stable Storage Format

=== "Python"
    ```python
    df.write \
        .format("lance") \
        .option("file_format_version", "STABLE") \
        .save("/path/to/output.lance")
    ```

=== "Scala"
    ```scala
    df.write
        .format("lance")
        .option("file_format_version", "STABLE")
        .save("/path/to/output.lance")
    ```

### Example: Using Pipelined Writes

=== "Python"
    ```python
    # Enable pipelined writes for improved throughput
    df.write \
        .format("lance") \
        .option("use_queued_write_buffer", "true") \
        .option("queue_depth", "4") \
        .save("/path/to/output.lance")
    ```

=== "Scala"
    ```scala
    // Enable pipelined writes for improved throughput
    df.write
        .format("lance")
        .option("use_queued_write_buffer", "true")
        .option("queue_depth", "4")
        .save("/path/to/output.lance")
    ```

### Large Var Types

By default, Arrow uses 32-bit offset vectors (`VarCharVector` / `VarBinaryVector`) for string and binary columns, which limits the total data buffer to 2GB per batch. When writing rows with very large values (e.g., documents, images, serialized objects), a single batch can exceed this limit and fail with `OversizedAllocationException`.

Setting `use_large_var_types` to `true` switches all string and binary columns to 64-bit offset vectors (`LargeVarCharVector` / `LargeVarBinaryVector`), removing the 2GB-per-batch ceiling. This applies to all string and binary columns in the schema, including those nested inside structs, arrays, and maps.

!!!note
    This differs from the per-column [`arrow.large_var_char` table property](../ddl/create-table.md#large-string-columns), which is set at table creation time and applies only to specific columns. The `use_large_var_types` write option applies to all string/binary columns for a single write operation.

=== "Python"
    ```python
    df.write \
        .format("lance") \
        .option("use_large_var_types", "true") \
        .save("/path/to/output.lance")
    ```

=== "Scala"
    ```scala
    df.write
        .format("lance")
        .option("use_large_var_types", "true")
        .save("/path/to/output.lance")
    ```
