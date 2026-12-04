---
"@rowcast/core": patch
---

The storage port is now `SyncStore`, and its Postgres store `PgSyncStore`. The store no longer creates or migrates its tables: add `PgSyncStore.migration()` to your own migrations, or write `PgSyncStore.schemaSql()` into one. The tables are unchanged, so an existing database keeps working; the `sync_migrations` table is no longer used and can be dropped.

- `PgSyncStorage.layer`, `layerPrefixed`, `layerStorage` and `layerMigrations` become `PgSyncStore.layer(options?)`, and `prefix` becomes `tablePrefix`.
- `SyncStorageError` becomes `SyncStoreError`.
- `SyncStore`'s methods are `record`, `changesAfter`, `cursorRange`, `confirmedWrites`, `finishWrite`, `finishedWrites`, `finishedWritesAfter`, `settle` and `prune`. They take a `Feed` (`{ viewName, audienceKey }`), and each method documents what a store must keep, so you can provide your own.
- `SyncMaintenance.layer` options `numberLeftoversEvery` and `deleteOldRecordsEvery` become `settleEvery` and `pruneEvery`.
