import { PgliteClient } from "@effect/sql-pglite"
import { expect, it } from "@effect/vitest"
import { Effect, Layer, Ref } from "effect"
import { SqlClient } from "effect/sql"
import { TestClock } from "effect/testing"
import { migratedPgSyncStore } from "./fixtures/pg-sync-store.ts"
import { SyncMaintenance } from "../src/server/sync-maintenance.ts"
import { SyncStore, SyncStoreError } from "../src/server/sync-store.ts"
import { SyncWake } from "../src/server/sync-wake.ts"
import { SyncVersion } from "../src/sync-version.ts"

const StoreLayer = migratedPgSyncStore().pipe(
  Layer.provideMerge(Layer.mergeAll(PgliteClient.layer(), SyncWake.layerMemory)),
)

const notesInOrganizationOne = { viewName: "Notes", audienceKey: "Organization:org_1" }

it.effect("maintenance settles a change that never got its version, and prunes versions past the retention", () =>
  Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient
    const syncStore = yield* SyncStore

    yield* sql`insert into sync_pending_changes (view_name, audience_key, row_id)
      values ('Notes', 'Organization:org_1', 'note_1')`.pipe(Effect.orDie)

    const listVersions = syncStore.changesAfter(notesInOrganizationOne, { cursor: SyncVersion.make(0), limit: 10 })

    const versionsBeforeMaintenance = yield* listVersions

    yield* Effect.gen(function* () {
      yield* TestClock.adjust("1 minute")

      expect(yield* listVersions).toEqual([{ rowId: "note_1", version: 1 }])

      yield* TestClock.adjust("3 days")

      expect(yield* listVersions).toEqual([])
      expect((yield* syncStore.cursorRange(notesInOrganizationOne)).oldest).toBe(1)
    }).pipe(
      Effect.provide(
        SyncMaintenance.layer({
          settleEvery: "1 day",
          keepRecordsFor: "2 days",
          pruneEvery: "3 days",
        }),
      ),
    )

    expect(versionsBeforeMaintenance).toEqual([])
  }).pipe(Effect.provide(StoreLayer)),
)

it.effect("maintenance keeps settling after a store error", () =>
  Effect.gen(function* () {
    const numberingRuns = yield* Ref.make(0)

    const flakyStore = Layer.mock(SyncStore)({
      settle: Effect.flatMap(
        Ref.updateAndGet(numberingRuns, (runCount) => runCount + 1),
        (runCount) => (runCount === 1 ? Effect.fail(new SyncStoreError()) : Effect.void),
      ),
      prune: () => Effect.void,
    })

    yield* Effect.gen(function* () {
      yield* TestClock.adjust("3 days")

      expect(yield* Ref.get(numberingRuns)).toBe(4)
    }).pipe(Effect.provide(SyncMaintenance.layer({ settleEvery: "1 day" }).pipe(Layer.provide(flakyStore))))
  }),
)
