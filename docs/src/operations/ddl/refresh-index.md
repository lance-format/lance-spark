# REFRESH INDEX

Index the fragments an existing index does not yet cover, without rebuilding the ones it does.

!!! warning "Spark Extension Required"
    This feature requires the Lance Spark SQL extension to be enabled. See [Spark SQL Extensions](../../config.md#spark-sql-extensions) for configuration details.

## Overview

Appending to a table creates new fragments, and an existing index does not cover them until it is
maintained. `REFRESH INDEX` builds index data only for those uncovered fragments and adds it to the
index, so cost scales with the newly appended data rather than with the table.

For scalar indexes, this is the incremental counterpart to re-running
[CREATE INDEX](./create-index.md), which rebuilds every fragment. Spark can also refresh an
existing IVF vector index created with the Lance SDK. Both paths run across Spark executors.

[OPTIMIZE INDEX](./optimize-index.md) fills the same missing coverage but runs on the Spark driver
rather than distributing the build, and can also merge existing segments. Use `REFRESH INDEX` to
parallelize the build across executors; use `OPTIMIZE INDEX` for driver-side maintenance or to merge
segments after either command.

## Syntax

=== "SQL"
    ```sql
    ALTER TABLE lance.db.users REFRESH INDEX user_id_idx;
    ```

## Options

The following options apply to scalar indexes. For a vector index, omit the `WITH` clause.

| Option         | Type    | Description                                                                                                                                                                                                                        |
|----------------|---------|------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `num_segments` | Integer | Number of parallel build tasks, and so of index segments added (clamped to the number of uncovered fragments when larger). Each task takes a contiguous run of fragments, sized to balance estimated workloads by row count. Defaults to `min(uncovered_fragments, spark.default.parallelism)`. |

Option names are case-insensitive: `WITH (NUM_SEGMENTS = 8)` and `WITH (num_segments = 8)` are the same option.

Index method options — such as `rows_per_zone` for `zonemap` or the tokenizer settings for `fts` —
are accepted as well, and are applied to the segments this command builds. See
[Index Method Options](#index-method-options) for when you need to pass them.

## Examples

### Refresh after appending data

=== "SQL"
    ```sql
    INSERT INTO lance.db.users VALUES (100, 'new row');

    ALTER TABLE lance.db.users REFRESH INDEX user_id_idx;
    ```

### Refresh an existing vector index

Suppose the Lance SDK created an IVF index named `embedding_idx` on a table with four-dimensional
vectors. After an append, refresh it by name.

=== "SQL"
    ```sql
    INSERT INTO lance.db.items VALUES (100, array(1F, 2F, 3F, 4F));
    ALTER TABLE lance.db.items REFRESH INDEX embedding_idx;
    ```

Lance reuses the trained model. Spark uses the uncovered row count and default parallelism to
choose a target segment size. Each task builds a segment from whole fragments. If the average
row budget would require more tasks than the default parallelism, Spark raises the budget to
stay within that target. For example, three equal fragments at parallelism two produce two segments.
The driver publishes all results in one transaction.
If a build fails, the existing index remains visible and you can retry the refresh.

The index must already cover at least one live fragment for Spark to append to it. If it was
created without training or all indexed fragments have been removed, use the Lance SDK to train
or rebuild the index first. Legacy v1 vector indexes and tables with tagged fragment reuse history
cannot use the split build. For those cases, try [OPTIMIZE INDEX](./optimize-index.md) on the driver.

### Refresh after compacting

[OPTIMIZE](./optimize.md) replaces compacted fragments with new ones. A `zonemap` or `bloomfilter`
index loses its coverage of the replaced fragments, and an `rtree` index can too; a refresh restores
it:

=== "SQL"
    ```sql
    OPTIMIZE lance.db.users;

    ALTER TABLE lance.db.users REFRESH INDEX zone_idx;
    ```

Whether an index needs this depends on what it stores; see [Compaction](#notes-and-limitations) below
for which methods keep coverage after a rewrite.

### Control build parallelism

=== "SQL"
    ```sql
    ALTER TABLE lance.db.users REFRESH INDEX user_id_idx WITH (num_segments = 8);
    ```

### Populate a deferred scalar index

An index created with `train = false` covers no fragments, so refreshing it builds it over the whole
table through the normal distributed path:

=== "SQL"
    ```sql
    ALTER TABLE lance.db.users CREATE INDEX idx_id USING zonemap (id) WITH (train = false);

    ALTER TABLE lance.db.users REFRESH INDEX idx_id;
    ```

The deferred index holds no built data to inherit method options from, so pass them to the refresh
that populates it — see [Index Method Options](#index-method-options).

### Check coverage before and after

[SHOW INDEXES](./show-indexes.md) reports how much of the table each index covers:

=== "SQL"
    ```sql
    SHOW INDEXES FROM lance.db.users;
    ```

A `num_unindexed_fragments` above zero means a refresh has work to do.

## Output

| Column              | Type   | Description                                                        |
|---------------------|--------|--------------------------------------------------------------------|
| `fragments_indexed` | Long   | Number of previously uncovered fragments the commit covers.        |
| `segments_added`    | Long   | Number of new physical index segments committed.                    |
| `index_name`        | String | Name of the refreshed index, as stored in the table metadata.      |

A refresh with nothing to do returns zeros and commits no new table version.

`fragments_indexed` counts the live fragments covered by the new segments at commit time.

## How It Works

1.  **Planning** — The driver resolves the named index and finds uncovered fragments. For scalar
    indexes it groups contiguous fragments to balance row counts. For vector indexes Lance groups
    whole fragments using the target segment size.
2.  **Distributed Build** — Each batch becomes a Spark task that builds one uncommitted index
    segment. Uncommitted segments are invisible to readers, so a failed build cannot affect query
    results.
3.  **Transactional Commit** — The driver commits the new segments as part of the same logical index.
    Segments covering already-indexed fragments are retained, so existing coverage is preserved and
    the change is atomic.

Planning and building both run against a single pinned table version, so every task sees the
fragment set the driver planned over.

## Index Method Options

For scalar indexes, `REFRESH INDEX` builds its segments from the options in its own `WITH` clause.
Omitted options use the index type's defaults. Pass the same options to the refresh that you
passed to `CREATE INDEX`.

=== "SQL"
    ```sql
    ALTER TABLE lance.db.users CREATE INDEX idx_id USING zonemap (id) WITH (rows_per_zone = 2048);

    ALTER TABLE lance.db.users REFRESH INDEX idx_id WITH (rows_per_zone = 2048);
    ```

For most methods each segment is queried on its own and records its own configuration, so a mismatch
changes performance characteristics rather than results.

`fts` (or `inverted`) is the exception: a full-text index is read with one configuration for all of
its segments, and a set that disagrees cannot be queried. `REFRESH INDEX` therefore compares what it
built against the segments it would join and **fails without committing** when they differ, leaving
the index exactly as it was.

Re-run with the original options, or rebuild with [CREATE INDEX](./create-index.md), which replaces
every segment and so has nothing to agree with. An `fts` index built by an older Lance version can
also record a configuration the current one does not reproduce even from the same options; a full
rebuild is the fix there.

## Notes and Limitations

- **Index Methods**: supported for the same methods as
  [CREATE INDEX](./create-index.md#index-methods): `zonemap`, `btree`, `bitmap`, `label_list`,
  `ngram`, `bloomfilter`, `rtree`, and `fts` (or `inverted`). Existing IVF vector indexes also
  support refresh when Lance can split the build. Use the Lance SDK for initial vector index
  creation and retraining.
- `REFRESH INDEX` rejects `train`, `build_mode`, and `rows_per_range`. For scalar indexes, use
  `num_segments` to control how many segments to build for the uncovered fragments.
- See [Index Method Options](#index-method-options) for scalar index configuration.
- **Indexes Created Before Coverage Tracking**: a segment that predates fragment coverage tracking
  has no fragment bitmap, so its coverage cannot be determined. `REFRESH INDEX` rejects such an
  index. Rebuild a scalar index with `CREATE INDEX` or a vector index with the Lance SDK.
- **Multi-Field Indexes**: an index keyed on more than one field, or carrying columns beyond its key,
  is rejected — a refreshed segment would declare only the key. Rebuilding it with `CREATE INDEX`
  replaces it with an index on one column that carries no other columns.
- **System Indexes**: Lance-maintained indexes, including fragment-reuse and MemWAL indexes, cannot
  be refreshed.
- **Compaction**: [OPTIMIZE](./optimize.md) replaces the fragments it compacts with new ones. Whether
  that costs the index its coverage depends on what the index stores. `zonemap` and `bloomfilter`
  record physical row addresses, which the rewrite invalidates, so they lose coverage and need a
  refresh afterwards, and `rtree` can too. The other methods keep their coverage, and a refresh
  reports `fragments_indexed = 0`.
- **Upgrading Indexes on Stable-Row-ID Tables**: on tables with `enable_stable_row_ids = true`,
  refreshing a `btree` index built before Lance 14, or a `bitmap`, `label_list`, `ngram` or `rtree`
  index built before Lance 15, fails with `mixes row-ID and row-address segments`. Rebuild it once
  under the same name with [CREATE INDEX](./create-index.md), which scans the entire table.
- **Stale `zonemap` Coverage**: a partially covered `zonemap` index falls back to scanning uncovered
  fragments in full, so query results stay complete but filtered queries do more I/O than a fully
  covered index. Refresh after appending or compacting to restore selective reads.
- **Concurrent vector maintenance** — Lance checks for conflicts against the version used for
  planning. If a concurrent change causes the commit to fail, check the index and retry the
  refresh if needed.
- **Concurrent retirement during scalar refresh** — If another operation retires a fragment during
  the build, that fragment is left out of the commit and named in a warning, and
  `fragments_indexed` counts only what was covered. Re-run the refresh to pick up whatever replaced
  it. A refresh whose fragments were *all* retired commits nothing and fails instead.
- **Concurrent `REFRESH INDEX`**: do not run two refreshes of the same index concurrently. The second
  will either fail with a version conflict or succeed and add duplicate segment coverage over the same
  fragments. `SHOW INDEXES` makes duplicate coverage visible via `num_segments`; merge segments with
  [OPTIMIZE INDEX](./optimize-index.md) or rebuild with [CREATE INDEX](./create-index.md).
- **Concurrent `DROP INDEX`**: do not drop or re-create an index while a refresh of it is in
  flight. If the index is dropped and not re-created, the refresh fails without committing.
- **Segment Growth**: each refresh adds segments to the index, and Lance can only compact fragments
  that are covered by the identical set of index segments. So accumulated refreshes progressively
  narrow what [OPTIMIZE](./optimize.md) can group: run `OPTIMIZE` before `REFRESH INDEX` rather than
  after, and merge segments with [OPTIMIZE INDEX](./optimize-index.md) or rebuild with
  [CREATE INDEX](./create-index.md) when the count grows. [SHOW INDEXES](./show-indexes.md) reports
  `num_segments`.

## See Also

- [CREATE INDEX](./create-index.md)
- [OPTIMIZE INDEX](./optimize-index.md)
- [SHOW INDEXES](./show-indexes.md)
- [DROP INDEX](./drop-index.md)
- [OPTIMIZE](./optimize.md)
