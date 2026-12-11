---
"@rowcast/core": patch
---

`PgSyncStorage` keeps its tables in their own schema, `rowcast`, instead of `sync_*` tables in `public`. Two apps can share a database.

- `PgSyncStorage.layer` creates the schema `rowcast` when it is missing, and the tables `rowcast.pending_changes`, `rowcast.row_versions`, `rowcast.migrations` and the rest in it. `drop schema rowcast cascade` removes rowcast.
- `PgSyncStorage.layerPrefixed({ prefix })` becomes `PgSyncStorage.layerOptions({ schema, prefix })`. `layerMigrations` and `layerStorage` take the same options. `schema` defaults to `"rowcast"`, `prefix` to none. The type `PgSyncStorageOptions` becomes `SyncTablePlacementOptions`.
- A role without the `CREATE` right on the database can put the tables in a schema it owns: `layerOptions({ schema: "orders", prefix: "sync" })` gives `orders.sync_pending_changes`. With the defaults, such a role fails with a message that names the missing right.
- `PgSyncReactivity` listens on a channel derived from the same options: `rowcast_invalidation_rowcast` by default, `PgSyncReactivity.layerOptions(options)` otherwise. It was `rowcast_sync_invalidation`, so servers on the old and the new version do not wake each other's streams.
- An existing database is not moved. Without a move the new version creates an empty schema `rowcast` and clients load from scratch. The README gives the SQL that moves the `sync_*` tables into `rowcast`; run it while no old server runs. Or keep them where they are with `layerOptions({ schema: "public", prefix: "sync" })` for both layers.
