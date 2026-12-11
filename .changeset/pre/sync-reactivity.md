---
"@rowcast/core": patch
---

Open streams are now woken through Effect's `Reactivity` (`effect/reactivity`), under rowcast's own tag `SyncReactivity`. Your app's `Reactivity` is untouched.

- `SyncWake` becomes `SyncReactivity`, and `SyncWake.layerMemory` becomes `SyncReactivity.layerMemory`.
- `PgSyncWake.layer` (`@rowcast/core/sql-pg`) becomes `PgSyncReactivity.layer`. It listens on the channel `rowcast_sync_invalidation` instead of `rowcast_sync_wake`, so during a rolling deploy servers on the old and the new version do not wake each other's streams. Those streams show a change with the next change to the same view and audience, or after they reconnect.
- `PgSyncReactivity` sends `invalidate`, `invalidateUnsafe` and `mutation` to the other servers. Keys that are not strings, numbers, bigints or booleans only invalidate on this server.
