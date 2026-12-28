# OPTIMIZE

Compact table fragments to improve query performance and reduce storage overhead.

!!! warning "Spark Extension Required"
    This feature requires the Lance Spark SQL extension to be enabled. See [Spark SQL Extensions](../../config.md#spark-sql-extensions) for configuration details.

## Overview

Over time, as data is appended to Lance tables, the number of fragments (data files) can grow, which may impact query performance. The `OPTIMIZE` command compacts these fragments into larger, more efficient files.

## Basic Usage

=== "SQL"
    ```sql
    OPTIMIZE lance.db.users;
    ```

## Execution and Storage Credentials

The driver plans compaction and commits the results; Spark executors rewrite the fragments.
For namespace-backed tables, executors reconstruct the namespace client so Lance can obtain
fresh storage credentials during compaction. Executors need the namespace implementation,
any credentials it requires, and access to the backing storage.
Dataset opens retain the catalog's runtime session and configured cache backends.
Namespaces should return `expires_at_millis` with temporary storage credentials so Lance
knows when to refresh them.
Keep the bundled Lance SDK: 15.0.0 includes the registry ownership fix that releases
closed task-owned namespace clients while catalog sessions remain open.

The catalog option `spark.sql.catalog.{name}.executor_credential_refresh` defaults to `true`.
Set it to `false` before initializing the catalog to use only the storage options obtained
by the driver. Temporary credentials must then remain valid for the task's duration unless
the storage backend renews them independently. Namespace implementations that disable worker
connections continue to use driver-supplied storage options.

## Options

Save defaults such as `lance.compaction.batch_size` and `lance.compaction.max_bytes_per_file`
as [table properties](create-table.md#table-properties) to reuse them across runs.
Explicit `WITH (...)` arguments override the corresponding table defaults for that operation.

The `OPTIMIZE` command supports several options to control compaction behavior:

| Option | Type | Description |
|--------|------|-------------|
| `target_rows_per_fragment` | Long | Target number of rows per fragment after compaction |
| `max_rows_per_group` | Long | Maximum rows per row group within a fragment |
| `max_bytes_per_file` | Long | Maximum bytes per data file |
| `materialize_deletions` | Boolean | Whether to materialize soft deletes during compaction |
| `materialize_deletions_threshold` | Float | Threshold ratio for materializing deletions |
| `num_threads` | Long | Number of threads for compaction |
| `batch_size` | Long | Batch size for processing |
| `defer_index_remap` | Boolean | Whether to defer index remapping. Not supported on tables with stable row IDs (`enable_stable_row_ids = true`) |
| `compaction_mode` | String | How data is rewritten: `'reencode'` (default) decodes and re-encodes; `'try_binary_copy'` copies encoded pages of compatible fragments as-is and falls back to `'reencode'` otherwise; `'force_binary_copy'` fails if fragments are not compatible |
| `binary_copy_read_batch_bytes` | Long | Read batch size in bytes used by binary-copy compaction |
| `max_source_fragments` | Long | Maximum number of source fragments to compact in a single run (see [Incremental Compaction](#incremental-compaction)) |
| `max_source_rows` | Long | Maximum number of live source rows to compact in a single run (see [Incremental Compaction](#incremental-compaction)) |
| `max_source_bytes` | Long | Maximum number of source bytes (data and overlay files) to compact in a single run (see [Incremental Compaction](#incremental-compaction)) |
| `excluded_fragment_ids` | String | Comma-separated fragment IDs to leave untouched, e.g. `'1,2,3'`. Excluded fragments act as boundaries: fragments on either side are never merged together |
| `data_storage_version` | String | Data file format version of the rewritten files, e.g. `'stable'`, `'next'` or an exact version. Accepted values and what `'stable'` and `'next'` resolve to are defined by the Lance release in use. The table's default write version is unchanged. Defaults to `lance.compaction.data_storage_version` when configured, otherwise the table's version |

!!! note "Stable Row IDs and `defer_index_remap`"
    `defer_index_remap = true` (including via the `lance.compaction.defer_index_remap` table property) is not supported on tables with stable row IDs (`enable_stable_row_ids = true`). Run `OPTIMIZE` without `defer_index_remap` (or with `defer_index_remap = false`) to remap indexes eagerly during compaction.

### Incremental Compaction

`max_source_fragments`, `max_source_rows` and `max_source_bytes` bound how much data one `OPTIMIZE` run rewrites, so a large table can be compacted incrementally over several runs. Compaction tasks are included oldest first until adding the next task would exceed any configured limit; the remaining fragments are left for a later run. Each limit must be greater than 0 and is unlimited when unset.

### Examples

Optimize with a specific target rows per fragment:

=== "SQL"
    ```sql
    OPTIMIZE lance.db.users WITH (target_rows_per_fragment = 1000000);
    ```

Optimize with multiple options:

=== "SQL"
    ```sql
    OPTIMIZE lance.db.users WITH (
        target_rows_per_fragment = 1000000,
        max_rows_per_group = 10000,
        materialize_deletions = TRUE,
        num_threads = 4
    );
    ```

Compact using binary copy where fragments are compatible, which skips decoding and re-encoding:

=== "SQL"
    ```sql
    OPTIMIZE lance.db.users WITH (compaction_mode = 'try_binary_copy');
    ```

Compact incrementally, rewriting at most about one million rows per run:

=== "SQL"
    ```sql
    OPTIMIZE lance.db.users WITH (max_source_rows = 1000000);
    ```

Compact while leaving specific fragments untouched:

=== "SQL"
    ```sql
    OPTIMIZE lance.db.users WITH (excluded_fragment_ids = '3,7');
    ```

Rewrite compacted fragments with the current stable data file format:

=== "SQL"
    ```sql
    OPTIMIZE lance.db.users WITH (data_storage_version = 'stable');
    ```

## Output

The `OPTIMIZE` command returns statistics about the compaction operation:

| Column | Type | Description |
|--------|------|-------------|
| `fragments_removed` | Long | Number of fragments removed |
| `fragments_added` | Long | Number of new fragments created |
| `files_removed` | Long | Number of data files removed |
| `files_added` | Long | Number of new data files created |

## When to Optimize

Consider running OPTIMIZE when:

- Many small appends have created numerous fragments
- Query performance has degraded over time
- You want to reduce the number of files in storage
- After running many deletes (to materialize soft deletes)

## How It Works

Lance stores data in fragments. Each write operation (INSERT, append) creates new fragments. The OPTIMIZE command:

1. Identifies small fragments that can be combined
2. Merges them into larger, more efficient fragments
3. Updates the table manifest to point to the new fragments
4. Removes the old fragments

This process is safe and does not block concurrent reads.
