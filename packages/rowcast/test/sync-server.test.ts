import { PgliteClient } from "@effect/sql-pglite"
import { expect, it, layer } from "@effect/vitest"
import { Effect, Layer, Schema, Stream } from "effect"
import { SqlClient } from "effect/sql"
import { PgSyncStorage } from "../src/server/pg-sync-storage.ts"
import { SyncStorage, SyncStorageError } from "../src/server/sync-storage.ts"
import { SyncReactivity } from "../src/server/sync-reactivity.ts"
import { LatestVersions } from "../src/sync-message.ts"
import { SyncVersion } from "../src/sync-version.ts"
import {
  AppStore,
  AppSyncServer,
  AppSyncServerLayer,
  CurrentUser,
  MemberAddedEvent,
  Notes,
  NoteWrittenEvent,
  OrganizationAudience,
} from "./fixtures/notes-app.ts"

const organizationOne = OrganizationAudience.make({ organizationId: "org_1" })

const currentUser = CurrentUser.of({ userId: "user_1", organizationIds: ["org_1"], readableBatchIds: [] })

const TestLayer = AppSyncServerLayer.pipe(
  Layer.provideMerge(PgSyncStorage.layer),
  Layer.provideMerge(Layer.mergeAll(PgliteClient.layer(), SyncReactivity.layerMemory, AppStore.layer)),
)

const reset = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient

  yield* sql`truncate rowcast.pending_changes, rowcast.version_counters, rowcast.row_versions`.pipe(Effect.orDie)
})

const listNoteVersions = Effect.gen(function* () {
  const syncStorage = yield* SyncStorage

  return yield* syncStorage.listRowVersionsAfter({
    view: Notes,
    audience: organizationOne,
    cursor: SyncVersion.make(0),
    limit: 10,
  })
})

layer(TestLayer)("SyncServer publishing", (it) => {
  it.effect("an event a view reacts to gives its rows a version", () =>
    Effect.gen(function* () {
      yield* reset

      const syncServer = yield* AppSyncServer

      yield* syncServer.handleEvent(NoteWrittenEvent.make({ organizationId: "org_1", noteId: "note_7" }))

      expect(yield* listNoteVersions).toEqual([{ rowId: "note_7", version: 1 }])
    }),
  )

  it.effect("an event no view reacts to records nothing", () =>
    Effect.gen(function* () {
      yield* reset

      const syncServer = yield* AppSyncServer

      yield* syncServer.handleEvent(MemberAddedEvent.make({ organizationId: "org_1", userId: "user_2" }))

      expect(yield* listNoteVersions).toEqual([])
    }),
  )

  it.effect("a change can be published without an event", () =>
    Effect.gen(function* () {
      yield* reset

      const syncServer = yield* AppSyncServer

      yield* syncServer.publishViewChanges([Notes.changed({ audience: organizationOne, ids: ["note_1", "note_2"] })])

      expect(yield* listNoteVersions).toEqual([
        { rowId: "note_1", version: 1 },
        { rowId: "note_2", version: 2 },
      ])
    }),
  )

  it.effect("a request for a view's latest versions is answered once, for the audiences the user holds", () =>
    Effect.gen(function* () {
      yield* reset

      const syncServer = yield* AppSyncServer

      const requestLatestVersions = (viewName: string) =>
        syncServer
          .getSyncStream({ latestVersionsOf: viewName, cursors: [], watchedAudienceKeys: [] })
          .pipe(Effect.flatMap(Stream.runCollect), Effect.provideService(CurrentUser, currentUser))

      yield* syncServer.publishViewChanges([
        Notes.changed({ audience: organizationOne, ids: ["note_1", "note_2"] }),
        Notes.changed({ audience: OrganizationAudience.make({ organizationId: "org_2" }), ids: ["note_3"] }),
      ])

      expect(yield* requestLatestVersions("Notes")).toEqual([
        LatestVersions.make({
          versions: [{ viewName: "Notes", audienceKey: "Organization:org_1", version: SyncVersion.make(2) }],
        }),
      ])
      expect(yield* requestLatestVersions("Unknown")).toEqual([LatestVersions.make({ versions: [] })])
    }),
  )

  it.effect("a change published in a transaction that rolls back is not recorded", () =>
    Effect.gen(function* () {
      yield* reset

      const sql = yield* SqlClient.SqlClient
      const syncServer = yield* AppSyncServer

      yield* sql
        .withTransaction(
          Effect.andThen(
            syncServer.handleEvent(NoteWrittenEvent.make({ organizationId: "org_1", noteId: "note_7" })),
            Effect.fail("write failed"),
          ),
        )
        .pipe(Effect.flip)

      const pendingChanges = yield* sql<{ readonly count: number }>`
        select count(*)::int as count from rowcast.pending_changes`.pipe(Effect.orDie)

      expect(pendingChanges).toEqual([{ count: 0 }])
      expect(yield* listNoteVersions).toEqual([])
    }),
  )
})

it.effect("a storage error fails publish with SyncStorageError, which the caller can retry", () =>
  Effect.gen(function* () {
    const syncServer = yield* AppSyncServer

    const publishError = yield* syncServer
      .handleEvent(NoteWrittenEvent.make({ organizationId: "org_1", noteId: "note_7" }))
      .pipe(Effect.flip)

    expect(publishError._tag).toBe("SyncStorageError")
    expect(publishError.cause).toBeDefined()
    expect(JSON.stringify(Schema.encodeSync(Schema.toCodecJson(SyncStorageError))(publishError))).not.toContain(
      "never_migrated",
    )
  }).pipe(
    Effect.provide(
      AppSyncServerLayer.pipe(
        Layer.provideMerge(PgSyncStorage.layerStorage({ schema: "never_migrated" })),
        Layer.provideMerge(Layer.mergeAll(PgliteClient.layer(), SyncReactivity.layerMemory, AppStore.layer)),
      ),
    ),
  ),
)
