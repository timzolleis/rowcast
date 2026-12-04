import { PgliteClient } from "@effect/sql-pglite"
import { expect, it, layer } from "@effect/vitest"
import { Effect, Layer, Option, Schema } from "effect"
import { SqlClient } from "effect/sql"
import { CurrentClientWrite } from "../src/current-client-write.ts"
import { PgSyncStore } from "../src/server/pg-sync-store.ts"
import { migratedPgSyncStore } from "./fixtures/pg-sync-store.ts"
import { SyncStore, SyncStoreError } from "../src/server/sync-store.ts"
import { SyncWake } from "../src/server/sync-wake.ts"
import { SyncVersion } from "../src/sync-version.ts"
import {
  AppStore,
  AppSync,
  DocumentsLayer,
  MemberAddedEvent,
  Notes,
  NoteWrittenEvent,
  NotesLayer,
  OrganizationAudience,
} from "./fixtures/notes-app.ts"

const organizationOne = OrganizationAudience.make({ organizationId: "org_1" })

const TestLayer = Layer.mergeAll(NotesLayer, DocumentsLayer, migratedPgSyncStore()).pipe(
  Layer.provideMerge(Layer.mergeAll(PgliteClient.layer(), SyncWake.layerMemory, AppStore.layer)),
)

const reset = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient

  yield* sql`truncate sync_pending_changes, sync_version_counters, sync_row_versions, sync_write_rows,
    sync_finished_writes`.pipe(Effect.orDie)
})

const listNoteVersions = Effect.gen(function* () {
  const syncStore = yield* SyncStore

  return yield* syncStore.changesAfter(
    { viewName: Notes.name, audienceKey: organizationOne.key },
    { cursor: SyncVersion.make(0), limit: 10 },
  )
})

layer(TestLayer)("Rowcast.publish", (it) => {
  it.effect("an event a view reacts to gives its rows a version", () =>
    Effect.gen(function* () {
      yield* reset
      yield* AppSync.publish(NoteWrittenEvent.make({ organizationId: "org_1", noteId: "note_7" }))

      expect(yield* listNoteVersions).toEqual([{ rowId: "note_7", version: 1 }])
    }),
  )

  it.effect("an event no view reacts to records nothing", () =>
    Effect.gen(function* () {
      yield* reset
      yield* AppSync.publish(MemberAddedEvent.make({ organizationId: "org_1", userId: "user_2" }))

      expect(yield* listNoteVersions).toEqual([])
    }),
  )

  it.effect("a change can be published without an event", () =>
    Effect.gen(function* () {
      yield* reset
      yield* AppSync.publish(Notes.changed({ audience: organizationOne, ids: ["note_1", "note_2"] }))

      expect(yield* listNoteVersions).toEqual([
        { rowId: "note_1", version: 1 },
        { rowId: "note_2", version: 2 },
      ])
    }),
  )

  it.effect("a change published during a client's write is confirmed to that client", () =>
    Effect.gen(function* () {
      yield* reset

      const syncStore = yield* SyncStore

      yield* AppSync.publish(NoteWrittenEvent.make({ organizationId: "org_1", noteId: "note_7" })).pipe(
        Effect.provideService(CurrentClientWrite, Option.some({ clientId: "client_1", writeId: "write_1" })),
      )

      const confirmedWriteIds = yield* syncStore.confirmedWrites(
        { viewName: Notes.name, audienceKey: organizationOne.key },
        { clientId: "client_1", after: SyncVersion.make(0), through: SyncVersion.make(1) },
      )

      expect(confirmedWriteIds).toEqual(["write_1"])
    }),
  )
})

it.effect("a store error fails publish with SyncStoreError, which the caller can retry", () =>
  Effect.gen(function* () {
    const publishError = yield* AppSync.publish(
      NoteWrittenEvent.make({ organizationId: "org_1", noteId: "note_7" }),
    ).pipe(Effect.flip)

    expect(publishError._tag).toBe("SyncStoreError")
    expect(publishError.cause).toBeDefined()
    expect(JSON.stringify(Schema.encodeSync(Schema.toCodecJson(SyncStoreError))(publishError))).not.toContain(
      "never_migrated",
    )
  }).pipe(
    Effect.provide(
      Layer.mergeAll(NotesLayer, DocumentsLayer, PgSyncStore.layer({ tablePrefix: "never_migrated" })).pipe(
        Layer.provideMerge(Layer.mergeAll(PgliteClient.layer(), SyncWake.layerMemory, AppStore.layer)),
      ),
    ),
  ),
)
