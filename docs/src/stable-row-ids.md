# Stable Row IDs

Stable row IDs assign each row a persistent logical identifier (`_rowid`) that survives row rewrites from `UPDATE`, `MERGE INTO`, and `OPTIMIZE` compaction, and enable row-level version tracking via `_row_created_at_version` and `_row_last_updated_at_version`.

## Overview: `_rowid` vs `_rowaddr`

Lance exposes four hidden row metadata columns (`BIGINT`) that are omitted from `SELECT *` and returned when explicitly selected:

| Column | Type | Nullable | Description |
|--------|------|----------|-------------|
| `_rowid` | `BIGINT` | No | Row identifier. With stable row IDs enabled, a persistent logical ID that survives `UPDATE`, `MERGE INTO`, and `OPTIMIZE`. Without stable row IDs (default), identical to `_rowaddr`. |
| `_rowaddr` | `BIGINT` | No | Physical storage address encoded as `(fragment_id << 32) \| row_offset`. Always reflects the row's current physical location and changes when a row is rewritten or compacted. |
| `_row_created_at_version` | `BIGINT` | Yes | Dataset version in which the row was originally inserted. Requires stable row IDs. |
| `_row_last_updated_at_version` | `BIGINT` | Yes | Dataset version in which the row was last inserted or updated. Requires stable row IDs. |

Without stable row IDs, `_rowid` is an alias for `_rowaddr`, so rewriting a row during `UPDATE`, `MERGE INTO`, or `OPTIMIZE` assigns it a new `_rowid`. With `enable_stable_row_ids = true`, external tables, caches, or downstream pipelines can store `_rowid` as a durable reference to rows in a Lance table.

## Enabling on New Tables

Stable row IDs are disabled by default (`false`). Enable them per table, as a catalog-level default, or on path-based DataFrame writes.

### Table Property

Set `enable_stable_row_ids` in `TBLPROPERTIES` when creating a table:

=== "SQL"
    ```sql
    CREATE TABLE lance.db.users (
        id BIGINT NOT NULL,
        name STRING,
        status STRING
    ) USING lance
    TBLPROPERTIES ('enable_stable_row_ids' = 'true');

    -- Also supported with CTAS
    CREATE TABLE lance.db.users_copy
    USING lance
    TBLPROPERTIES ('enable_stable_row_ids' = 'true')
    AS SELECT id, name, status FROM lance.db.users;
    ```

=== "Python"
    ```python
    df.writeTo("lance.db.users") \
        .tableProperty("enable_stable_row_ids", "true") \
        .create()
    ```

=== "Scala"
    ```scala
    df.writeTo("lance.db.users")
      .tableProperty("enable_stable_row_ids", "true")
      .create()
    ```

### Catalog-Level Default

Set `spark.sql.catalog.<catalog>.enable_stable_row_ids` to `true` to enable stable row IDs for all new tables created in that catalog. A table's `TBLPROPERTIES` overrides the catalog default at creation time.

=== "Python"
    ```python
    spark = SparkSession.builder \
        .appName("lance-stable-row-ids") \
        .config("spark.sql.catalog.lance", "org.lance.spark.LanceNamespaceSparkCatalog") \
        .config("spark.sql.catalog.lance.impl", "dir") \
        .config("spark.sql.catalog.lance.root", "/path/to/lance/database") \
        .config("spark.sql.catalog.lance.enable_stable_row_ids", "true") \
        .getOrCreate()
    ```

=== "Scala"
    ```scala
    val spark = SparkSession.builder()
        .appName("lance-stable-row-ids")
        .config("spark.sql.catalog.lance", "org.lance.spark.LanceNamespaceSparkCatalog")
        .config("spark.sql.catalog.lance.impl", "dir")
        .config("spark.sql.catalog.lance.root", "/path/to/lance/database")
        .config("spark.sql.catalog.lance.enable_stable_row_ids", "true")
        .getOrCreate()
    ```

### DataFrame Write Option

For path-based DataFrame writes, pass `enable_stable_row_ids` as a write option when creating a new dataset:

=== "Python"
    ```python
    df.write \
        .format("lance") \
        .option("enable_stable_row_ids", "true") \
        .save("/path/to/users.lance")
    ```

=== "Scala"
    ```scala
    df.write
      .format("lance")
      .option("enable_stable_row_ids", "true")
      .save("/path/to/users.lance")
    ```

## Enabling on Existing Tables

Enable stable row IDs on an existing table with `ALTER TABLE ... SET TBLPROPERTIES`:

```sql
ALTER TABLE lance.db.users
SET TBLPROPERTIES ('enable_stable_row_ids' = 'true');
```

This runs a metadata-only migration (`migrateToStableRowIds`) in Lance without rewriting existing data files.

!!! warning "Migration Checklist"
    - **Drop secondary indexes before migrating**: Drop all secondary indexes ([DROP INDEX](operations/ddl/drop-index.md)) before running `ALTER TABLE`, then recreate them afterwards ([CREATE INDEX](operations/ddl/create-index.md)).
    - **Quiesce concurrent writers**: Pause concurrent writes to the table during migration to avoid commit conflicts.
    - **`_rowid` values change at the migration commit**: Existing rows receive newly assigned logical row IDs when the migration commits. Refresh any external references to pre-migration `_rowid` values after migrating.
    - **One-way operation**: Migration is irreversible. Once enabled, `enable_stable_row_ids` cannot be set to `false` or unset.

## Checking State and Replacing Tables

Use [`SHOW TBLPROPERTIES`](operations/ddl/show-tblproperties.md) to inspect whether a table has stable row IDs enabled. The reported value reflects the table's Lance manifest state:

```sql
SHOW TBLPROPERTIES lance.db.users ('enable_stable_row_ids');
```

When replacing a table with `CREATE OR REPLACE TABLE` (or `REPLACE TABLE`):

- Omitting `enable_stable_row_ids` preserves the existing table's stable row ID setting.
- Specifying a value that contradicts the existing table's setting (for example, `'enable_stable_row_ids' = 'false'` on a table with stable row IDs enabled) is rejected.

```sql
-- Preserves enable_stable_row_ids = true from the existing table
CREATE OR REPLACE TABLE lance.db.users
USING lance
AS SELECT id, name, status FROM staging_users;
```

## Row Version Metadata Columns

Tables with stable row IDs track two per-row version columns:

- `_row_created_at_version`: the dataset version in which the row was first created.
- `_row_last_updated_at_version`: the dataset version in which the row was last written.

### Behavior Across Operations

| Operation | `_rowid` | `_row_created_at_version` | `_row_last_updated_at_version` |
|-----------|----------|---------------------------|--------------------------------|
| `INSERT` | New ID assigned | Set to commit version | Set to commit version |
| `UPDATE` | Preserved | Preserved | Updated to commit version |
| `MERGE INTO` (matched `UPDATE`) | Preserved | Preserved | Updated to commit version |
| `MERGE INTO` (not-matched `INSERT`) | New ID assigned | Set to commit version | Set to commit version |
| `DELETE` / `MERGE INTO` (matched `DELETE`) | Row removed from current snapshot | — | — |
| `OPTIMIZE` (compaction) | Preserved | Preserved | Preserved |

Deleted rows are no longer returned by current-snapshot queries; inspect historical versions with [Time Travel](operations/dql/select.md#time-travel) (`VERSION AS OF`) to detect deletions between two versions.

### Example: Tracking Changes Across DML

```sql
-- Version 1: create table with stable row IDs
CREATE TABLE lance.db.users (
    id BIGINT,
    name STRING,
    status STRING
) USING lance
TBLPROPERTIES ('enable_stable_row_ids' = 'true');

-- Version 2: insert initial rows
INSERT INTO lance.db.users VALUES
    (1, 'Alice', 'active'),
    (2, 'Bob', 'active');

-- Version 3: update an existing row
UPDATE lance.db.users
SET status = 'inactive'
WHERE id = 2;

-- Version 4: merge an update and a new insert
MERGE INTO lance.db.users AS target
USING (
    SELECT 1 AS id, 'Alice' AS name, 'vip' AS status
    UNION ALL
    SELECT 3 AS id, 'Charlie' AS name, 'active' AS status
) AS src
ON target.id = src.id
WHEN MATCHED THEN UPDATE SET status = src.status
WHEN NOT MATCHED THEN INSERT (id, name, status) VALUES (src.id, src.name, src.status);

-- Inspect row IDs and version lineage
SELECT
    id,
    status,
    _rowid,
    _row_created_at_version,
    _row_last_updated_at_version
FROM lance.db.users
ORDER BY id;
```

In the result:

- Row `1` keeps its original `_rowid` and `_row_created_at_version = 2`, with `_row_last_updated_at_version = 4`.
- Row `2` keeps its original `_rowid` and `_row_created_at_version = 2`, with `_row_last_updated_at_version = 3`.
- Row `3` receives a new `_rowid` with both `_row_created_at_version = 4` and `_row_last_updated_at_version = 4`.

### Example: Incremental / CDC Reads Since a Prior Version

Filter on `_row_last_updated_at_version` to read only rows inserted or modified after a previously processed watermark version, and compare `_row_created_at_version` against the watermark to separate inserts from updates:

=== "SQL"
    ```sql
    -- Read all rows inserted or updated since version 2
    SELECT
        id,
        name,
        status,
        _rowid,
        CASE
            WHEN _row_created_at_version > 2 THEN 'insert'
            ELSE 'update'
        END AS change_type,
        _row_last_updated_at_version AS changed_at_version
    FROM lance.db.users
    WHERE _row_last_updated_at_version > 2
    ORDER BY id;
    ```

=== "Python"
    ```python
    from pyspark.sql import functions as F

    last_processed_version = 2

    changes_df = (
        spark.table("lance.db.users")
        .select(
            "id",
            "name",
            "status",
            "_rowid",
            "_row_created_at_version",
            "_row_last_updated_at_version",
        )
        .filter(F.col("_row_last_updated_at_version") > last_processed_version)
        .withColumn(
            "change_type",
            F.when(F.col("_row_created_at_version") > last_processed_version, "insert")
            .otherwise("update"),
        )
    )
    changes_df.show()
    ```

=== "Scala"
    ```scala
    import org.apache.spark.sql.functions._

    val lastProcessedVersion = 2L

    val changesDF = spark.table("lance.db.users")
      .select(
        "id",
        "name",
        "status",
        "_rowid",
        "_row_created_at_version",
        "_row_last_updated_at_version"
      )
      .filter(col("_row_last_updated_at_version") > lastProcessedVersion)
      .withColumn(
        "change_type",
        when(col("_row_created_at_version") > lastProcessedVersion, "insert")
          .otherwise("update")
      )
    changesDF.show()
    ```

## Query Behavior and Performance

- **`_rowid` fragment pruning**: Equality (`_rowid = ...`), `IN` predicates (`_rowid IN (...)`), and [runtime filter joins](operations/dql/select.md#runtime-join-filtering) on `_rowid` resolve logical row IDs to physical row addresses using Lance's row ID index and prune fragments that do not contain matching rows.
- **`_rowaddr` for physical joins and backfills**: `_rowaddr` always encodes the physical `(fragment_id << 32) | row_offset` address, so it remains usable for physical fragment-aware joins as well as [`ADD COLUMNS`](operations/dml/add-columns.md) and [`UPDATE COLUMNS`](operations/dml/update-columns.md) backfill workflows.

```sql
-- Point lookup and IN lookup prune non-matching fragments
SELECT id, name
FROM lance.db.users
WHERE _rowid IN (0, 42, 108);

-- Broadcast join from an external table storing Lance _rowid values
SELECT /*+ BROADCAST(o) */ u.id, u.name, o.label
FROM lance.db.users u
JOIN external_catalog.db.observations o
  ON u._rowid = o.lance_row_id
WHERE o.batch_date = '2026-05-01';
```

## Limitations

- **Spark 3.4**: `UPDATE` and `MERGE INTO` are not supported on Spark 3.4 (they require Spark 3.5+). Enabling `enable_stable_row_ids` on Spark 3.4 logs a warning.
- **`OPTIMIZE` with `defer_index_remap`**: Running [`OPTIMIZE`](operations/ddl/optimize.md) with `defer_index_remap = true` is not supported on tables with stable row IDs. Run standard `OPTIMIZE` without `defer_index_remap`.
- **One-way enablement**: Once `enable_stable_row_ids` is enabled on a table, it cannot be changed to `false` or unset via `ALTER TABLE`.
