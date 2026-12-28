# Lance 15 Stable Row IDs + FTS Index Fixture

`merge_fts.lance` is an immutable fixture created with **lance-core 15.0.0** for regression testing
`MERGE INTO` with stable row ID preservation against a retained row-ID-based FTS index under
Lance 16+.

## Contents

- Schema: `(id INT NOT NULL, body STRING)`
- `enable_stable_row_ids = true`
- Rows: `(1, 'red')`, `(2, 'blue')`, `(3, 'green')` in a single fragment
- Inverted FTS index `body_idx` on `body` (`InvertedIndexParams.builder().formatVersion(3).build()`)

## Why a Lance 15 Fixture

On Lance 16, newly created FTS indexes use row addresses rather than logical row IDs, so they no
longer exercise the `fieldsForPreservingFragBitmap` invalidation path on `RewriteRows` commits.
Tables upgraded from Lance 15 still retain row-ID-based FTS indexes on disk and require
`SparkPositionDeltaWrite` to pass all field IDs in `fieldsForPreservingFragBitmap` so rewritten
fragments are left uncovered until `REFRESH INDEX`.
