---
"@rowcast/core": patch
---

`MutationMiddleware` is gone, and nothing replaces it: remove it from your groups, your server layers and your clients. After an action's `send` succeeds, the client asks the sync RPC or endpoint for the latest version of the view, and the optimistic row stays until the stream has reached it. Update the client and the server together, and reload open tabs.

- Removed: `MutationMiddleware`, `CurrentMutation`, `syncClient.clientId`, `SyncRowStore.claimClientId`, and the check that every RPC and endpoint has the middleware.
- Your RPCs and endpoints no longer have `SyncStorageError` in their errors by themselves. `handleEvent` and `publishViewChanges` still fail with it: declare it, or use `Effect.orDie`.
- On the wire: a request has `latestVersionsOf` instead of `clientId` and `unsettledMutationIds`, a frame has no `settledMutationIds`, and `MutationsApplied` becomes `LatestVersions`.
- `SyncStorage`: `appendChanges` takes only `changes`, `listLatestVersions` is new, and `listSettledMutationIds`, `insertAppliedMutation`, `listAppliedMutations`, `getAppliedMutationSequence` and `listAppliedMutationsAfter` are gone.
- `PgSyncStorage` runs migration `0003_drop_mutations`: it drops `mutation_rows` and `applied_mutations`, and the columns `client_id` and `mutation_id` of `pending_changes`. Servers on the old version fail to publish once it ran, so stop them before you migrate, or migrate with `layerMigrations` in a deploy step that runs when no old server is left.
