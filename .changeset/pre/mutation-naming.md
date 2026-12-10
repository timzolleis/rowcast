---
"@rowcast/core": patch
---

A client's write is now a mutation, everywhere. Update the client and the server together.

- `CurrentClientWrite` becomes `CurrentMutation`, and `ClientWrite { clientId, writeId }` becomes `ClientMutation { clientId, mutationId }`.
- `WriteConfirmationMiddleware` becomes `MutationMiddleware` (`MutationMiddleware.Rpc`, `MutationMiddleware.HttpApi`, and the same layers). The header `x-rowcast-write-id` becomes `x-rowcast-mutation-id`.
- On the wire, `WritesFinished { writes }` becomes `MutationsApplied { mutations }`, a frame's `confirmedWriteIds` becomes `settledMutationIds`, and a request's `unconfirmedWriteIds` becomes `unsettledMutationIds`. A client and a server on different versions do not understand each other's mutations.
- `SyncStorage`: `recordChanges` becomes `appendChanges`, `recordFinishedWrite` becomes `insertAppliedMutation`, and the reads become `listSettledMutationIds`, `listAppliedMutations`, `getAppliedMutationSequence` and `listAppliedMutationsAfter`.
- `PgSyncStorage` runs migration `0002_rename_writes_to_mutations`: `*_write_rows` becomes `*_mutation_rows`, `*_finished_writes` becomes `*_applied_mutations`, and `write_id` becomes `mutation_id`. Existing rows are kept. Servers on the old version fail to publish and to confirm mutations once it ran, so stop them before you migrate, or migrate with `layerMigrations` in a deploy step that runs when no old server is left.
