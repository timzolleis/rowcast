import { PgliteClient } from "@effect/sql-pglite"
import { expect, it } from "@effect/vitest"
import { Effect, Layer, Ref } from "effect"
import { SqlClient } from "effect/sql"
import { TestClock } from "effect/testing"
import { PgSyncStorage } from "../src/server/pg-sync-storage.ts"
import { SyncMaintenance } from "../src/server/sync-maintenance.ts"
import { SyncStorage, SyncStorageError } from "../src/server/sync-storage.ts"
import { SyncWake } from "../src/server/sync-wake.ts"
import { SyncVersion } from "../src/sync-version.ts"

const StorageLayer = PgSyncStorage.layer.pipe(
  Layer.provideMerge(Layer.mergeAll(PgliteClient.layer(), SyncWake.layerMemory)),
)

const notesInOrganizationOne = { view: { name: "Notes" }, audience: { key: "Organization:org_1" } }

it.effect("maintenance numbers a change whose numbering never ran, and deletes versions past the retention", () =>
  Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient
    const syncStorage = yield* SyncStorage

    yield* sql`insert into sync_pending_changes (view_name, audience_key, row_id)
      values ('Notes', 'Organization:org_1', 'note_1')`.pipe(Effect.orDie)

    const listVersions = syncStorage.listRowVersionsAfter({
      ...notesInOrganizationOne,
      cursor: SyncVersion.make(0),
      limit: 10,
    })

    const versionsBeforeMaintenance = yield* listVersions

    yield* Effect.gen(function* () {
      yield* TestClock.adjust("1 minute")

      expect(yield* listVersions).toEqual([{ rowId: "note_1", version: 1 }])

      yield* TestClock.adjust("3 days")

      expect(yield* listVersions).toEqual([])
      expect(yield* syncStorage.getPurgedVersion(notesInOrganizationOne)).toBe(1)
    }).pipe(
      Effect.provide(
        SyncMaintenance.layer({
          numberLeftoversEvery: "1 day",
          keepRecordsFor: "2 days",
          deleteOldRecordsEvery: "3 days",
        }),
      ),
    )

    expect(versionsBeforeMaintenance).toEqual([])
  }).pipe(Effect.provide(StorageLayer)),
)

it.effect("maintenance keeps numbering after a storage error", () =>
  Effect.gen(function* () {
    const numberingRuns = yield* Ref.make(0)

    const flakyStorage = Layer.mock(SyncStorage)({
      numberLeftoverChanges: Effect.flatMap(
        Ref.updateAndGet(numberingRuns, (runCount) => runCount + 1),
        (runCount) =>
          runCount === 1 ? Effect.fail(new SyncStorageError({ cause: "deadlock detected" })) : Effect.void,
      ),
      deleteRecordsOlderThan: () => Effect.void,
    })

    yield* Effect.gen(function* () {
      yield* TestClock.adjust("3 days")

      expect(yield* Ref.get(numberingRuns)).toBe(4)
    }).pipe(Effect.provide(SyncMaintenance.layer({ numberLeftoversEvery: "1 day" }).pipe(Layer.provide(flakyStorage))))
  }),
)
