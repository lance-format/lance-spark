# ALTER TABLE

Changes the schema or properties of a table.

## ADD COLUMNS

Add nullable columns without rewriting existing data. Existing rows read the new columns as null:

```sql
ALTER TABLE users ADD COLUMNS (score FLOAT, details STRUCT<label: STRING>);
```

This requires Lance file format version 2.0 or later. Adding nested fields to an existing column,
non-nullable columns, defaults, column positions, and types that cannot be preserved by the
connector are not supported. To add columns and populate them from a source view, use
[ADD COLUMNS FROM](../dml/add-columns.md).

## SET TBLPROPERTIES

Add or update key-value properties on a table:

```sql
ALTER TABLE users SET TBLPROPERTIES ('team' = 'data-eng', 'env' = 'production');
```

If a property already exists, its value is overwritten:

```sql
ALTER TABLE users SET TBLPROPERTIES ('env' = 'staging');
```

SET follows the [same property rules as CREATE](create-table.md#table-properties).

## UNSET TBLPROPERTIES

Remove properties from a table:

```sql
ALTER TABLE users UNSET TBLPROPERTIES ('env');
```

Remove multiple properties at once:

```sql
ALTER TABLE users UNSET TBLPROPERTIES ('team', 'env');
```

Unsetting a property that does not exist is a no-op (no error is raised).

## Limitations

Schema and encoding properties must be configured before the column exists: in `CREATE TABLE`
for initial columns, or with `SET TBLPROPERTIES` before `ADD COLUMNS` for future columns.
Once the column exists, SET rejects these keys, even when setting the current value:

- `<column>.arrow.fixed-size-list.size`, `<column>.arrow.float16`,
  `<column>.arrow.fixed-size-binary.byte-width`, and `<column>.arrow.large_var_char`.
- `<column>.lance.encoding` and the supported `<column>.lance.*` encoding keys:
  `compression`, `compression-level`, `structural-encoding`, `rle-threshold`, and `bss`.

`UNSET TBLPROPERTIES` can remove legacy config without changing the stored schema or encoding.
If a SET names any protected existing column, the entire statement is rejected.
Concurrent column additions can cause a commit conflict. Retry only if the columns named by
the schema or encoding properties still do not exist; otherwise, SET is rejected.

## Enable Stable Row IDs

Enable stable row IDs on an existing table with a metadata-only commit:

```sql
ALTER TABLE users SET TBLPROPERTIES ('enable_stable_row_ids' = 'true');
```

Running this on a table that already has stable row IDs enabled is an idempotent no-op.
Enabling stable row IDs is one-way: setting `'enable_stable_row_ids' = 'false'` and
`UNSET TBLPROPERTIES ('enable_stable_row_ids')` are rejected. `REPLACE TABLE` and
`CREATE OR REPLACE TABLE` preserve the existing table's `enable_stable_row_ids` state from the
Lance manifest and reject a contradicting value. Reading the `_row_created_at_version` and
`_row_last_updated_at_version` metadata columns requires stable row IDs.

Before migrating an existing table:

- **Drop secondary indexes first**: migration is refused if any secondary indexes exist on the
  table. Drop them with `ALTER TABLE users DROP INDEX <name>`, run the migration, and recreate
  them afterwards.
- **Quiesce concurrent writers**: stop concurrent writes while running the migration so commits
  do not conflict with the metadata-only transition.
- **Existing `_rowid` values change**: at the migration commit, rows are assigned stable row IDs
  that differ from their previous row-address-based `_rowid` values. Migration cannot be reversed.

```sql
-- If the table has secondary indexes, drop them before migrating
ALTER TABLE users DROP INDEX idx_id;

-- Enable stable row IDs (metadata-only commit)
ALTER TABLE users SET TBLPROPERTIES ('enable_stable_row_ids' = 'true');

-- Recreate indexes afterwards
ALTER TABLE users CREATE INDEX idx_id USING btree (id);
```

## Rename Table

Rename a table within the same namespace:

```sql
ALTER TABLE users RENAME TO new_users;
```

Rename a table to a different namespace:

```sql
ALTER TABLE ns1.users RENAME TO ns2.new_users;
```

The target name is resolved relative to the catalog, so do not prefix it with
the catalog name.

!!! note
    Rename requires a namespace-based catalog. Directory catalogs support rename
    only in manifest mode, and with the default settings not for root-level
    tables, such as tables of a `single_level_ns` catalog. Path-based tables
    cannot be renamed.

## Error Behavior

| Scenario | Error |
|----------|-------|
| Source table does not exist | `TABLE_OR_VIEW_NOT_FOUND` |
| Target table name already exists | `TABLE_OR_VIEW_ALREADY_EXISTS` |
| Catalog or table does not support rename | `UnsupportedOperationException` |
