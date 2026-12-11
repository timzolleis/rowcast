# @rowcast/core

## 0.0.1-beta.1

### Patch Changes

- ad84c0c: A client's write is now a mutation, everywhere. Update the client and the server together.

  - `CurrentClientWrite` becomes `CurrentMutation`, and `ClientWrite { clientId, writeId }` becomes `ClientMutation { clientId, mutationId }`.
  - `WriteConfirmationMiddleware` becomes `MutationMiddleware` (`MutationMiddleware.Rpc`, `MutationMiddleware.HttpApi`, and the same layers). The header `x-rowcast-write-id` becomes `x-rowcast-mutation-id`.
  - On the wire, `WritesFinished { writes }` becomes `MutationsApplied { mutations }`, a frame's `confirmedWriteIds` becomes `settledMutationIds`, and a request's `unconfirmedWriteIds` becomes `unsettledMutationIds`. A client and a server on different versions do not understand each other's mutations.
  - `SyncStorage`: `recordChanges` becomes `appendChanges`, `recordFinishedWrite` becomes `insertAppliedMutation`, and the reads become `listSettledMutationIds`, `listAppliedMutations`, `getAppliedMutationSequence` and `listAppliedMutationsAfter`.
  - `PgSyncStorage` runs migration `0002_rename_writes_to_mutations`: `*_write_rows` becomes `*_mutation_rows`, `*_finished_writes` becomes `*_applied_mutations`, and `write_id` becomes `mutation_id`. Existing rows are kept. Servers on the old version fail to publish and to confirm mutations once it ran, so stop them before you migrate, or migrate with `layerMigrations` in a deploy step that runs when no old server is left.

- d53a6ea: Open streams are now woken through Effect's `Reactivity` (`effect/reactivity`), under rowcast's own tag `SyncReactivity`. Your app's `Reactivity` is untouched.

  - `SyncWake` becomes `SyncReactivity`, and `SyncWake.layerMemory` becomes `SyncReactivity.layerMemory`.
  - `PgSyncWake.layer` (`@rowcast/core/sql-pg`) becomes `PgSyncReactivity.layer`. It listens on the channel `rowcast_sync_invalidation` instead of `rowcast_sync_wake`, so during a rolling deploy servers on the old and the new version do not wake each other's streams. Those streams show a change with the next change to the same view and audience, or after they reconnect.
  - `PgSyncReactivity` sends `invalidate`, `invalidateUnsafe` and `mutation` to the other servers. Keys that are not strings, numbers, bigints or booleans only invalidate on this server.

- 927e5aa: The server is a service you declare once: `class AppSyncServer extends SyncServer.Service<AppSyncServer>()("app/AppSyncServer", { sync: AppSync }) {}`. Its layer resolves your views, audiences, `SyncStorage` and `SyncReactivity` once, when it is built, so handlers no longer require them per call.

  - `AppSync.publish(event)` becomes `syncServer.handleEvent(event)`, and `AppSync.publish(change)` becomes `syncServer.publishViewChanges([change])`. Both need nothing from the caller's context.
  - `AppSync.stream(request)` becomes `Stream.unwrap(syncServer.getSyncStream(request))` in an RPC handler, and `AppSync.handleEndpoint` becomes `({ payload }) => syncServer.getSyncStream(payload)` in an `HttpApi` handler. `getSyncStream` requires only your audiences' requirements, such as `CurrentUser`.
  - `AppSyncServer.layer` needs every view and audience layer you added to `AppSync`, plus `SyncStorage` and `SyncReactivity`.

- 575fcef: `PgSyncStorage` keeps its tables in their own schema, `rowcast`, instead of `sync_*` tables in `public`. Two apps can share a database.

  - `PgSyncStorage.layer` creates the schema `rowcast` when it is missing, and the tables `rowcast.pending_changes`, `rowcast.row_versions`, `rowcast.migrations` and the rest in it. `drop schema rowcast cascade` removes rowcast.
  - `PgSyncStorage.layerPrefixed({ prefix })` becomes `PgSyncStorage.layerOptions({ schema, prefix })`. `layerMigrations` and `layerStorage` take the same options. `schema` defaults to `"rowcast"`, `prefix` to none. The type `PgSyncStorageOptions` becomes `SyncTablePlacementOptions`.
  - A role without the `CREATE` right on the database can put the tables in a schema it owns: `layerOptions({ schema: "orders", prefix: "sync" })` gives `orders.sync_pending_changes`. With the defaults, such a role fails with a message that names the missing right.
  - `PgSyncReactivity` listens on a channel derived from the same options: `rowcast_invalidation_rowcast` by default, `PgSyncReactivity.layerOptions(options)` otherwise. It was `rowcast_sync_invalidation`, so servers on the old and the new version do not wake each other's streams.
  - An existing database is not moved. Without a move the new version creates an empty schema `rowcast` and clients load from scratch. The README gives the SQL that moves the `sync_*` tables into `rowcast`; run it while no old server runs. Or keep them where they are with `layerOptions({ schema: "public", prefix: "sync" })` for both layers.

## 0.0.1-beta.0

### Patch Changes

- First beta: synced views, audiences, optimistic writes, RPC and HttpApi transports, Postgres storage, IndexedDB row store, and adapters as sub-exports (`@rowcast/core/tanstack-db`, `@rowcast/core/effect-ui`, `@rowcast/core/atom`). Needs Effect 4.2.
