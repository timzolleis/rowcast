import { PgliteClient } from "@effect/sql-pglite"
import { expect, it } from "@effect/vitest"
import { Context, Deferred, Effect, Fiber, Layer, Ref, Stream } from "effect"
import { SqlClient } from "effect/sql"
import { SyncClient } from "../src/client/sync-client.ts"
import { SyncRowStore } from "../src/client/sync-row-store.ts"
import { PgSyncStorage } from "../src/server/pg-sync-storage.ts"
import { SyncReactivity } from "../src/server/sync-reactivity.ts"
import {
  AppStore,
  AppSync,
  AppSyncServer,
  AppSyncServerLayer,
  CurrentUser,
  Notes,
  NoteWrittenEvent,
  OrganizationAudience,
} from "./fixtures/notes-app.ts"

class LagClient extends SyncClient.Service<LagClient>()("test/LagClient", { sync: AppSync }) {}

const currentUser = CurrentUser.of({ userId: "user_1", organizationIds: ["org_1"], readableBatchIds: [] })

class FailingLookups extends Context.Service<FailingLookups, Ref.Ref<number>>()("test/FailingLookups") {}

const LagClientLayer = LagClient.layer((request) =>
  Stream.unwrap(
    Effect.gen(function* () {
      const syncServer = yield* AppSyncServer
      const failingLookups = yield* FailingLookups
      const messages = yield* syncServer.getSyncStream(request).pipe(Effect.provideService(CurrentUser, currentUser))

      if (request.latestVersionsOf === undefined) return Stream.tap(messages, () => Effect.sleep("300 millis"))

      const isFailing = yield* Ref.modify(failingLookups, (left) => [left > 0, Math.max(0, left - 1)])

      return isFailing ? Stream.fail("lookup failed") : messages
    }),
  ),
)

const TestLayer = LagClientLayer.pipe(
  Layer.provide(SyncRowStore.layerMemory),
  Layer.provideMerge(AppSyncServerLayer),
  Layer.provideMerge(PgSyncStorage.layer),
  Layer.provideMerge(
    Layer.mergeAll(
      PgliteClient.layer(),
      SyncReactivity.layerMemory,
      AppStore.layer,
      Layer.effect(FailingLookups, Ref.make(0)),
    ),
  ),
)

const write = (title: string) =>
  Effect.gen(function* () {
    const appStore = yield* AppStore
    const syncServer = yield* AppSyncServer

    yield* Ref.set(appStore.notes, [{ organizationId: "org_1", noteId: "note_1", title }])
    yield* syncServer.handleEvent(NoteWrittenEvent.make({ organizationId: "org_1", noteId: "note_1" }))
  })

const organizationOne = OrganizationAudience.make({ organizationId: "org_1" })

const watchTitles = Effect.map(Effect.service(LagClient), (syncClient) =>
  syncClient.watch(Notes, organizationOne).pipe(
    Stream.map((noteRows) => noteRows.map((note) => note.title).join()),
    Stream.changes,
  ),
)

const showOldNote = Effect.gen(function* () {
  yield* write("Old")
  yield* Stream.runHead(Stream.filter(yield* watchTitles, (title) => title === "Old"))
})

const titlesDuringRename = (input: {
  readonly serverWrite: Effect.Effect<void, unknown, AppStore | AppSyncServer | SqlClient.SqlClient>
  readonly titleCount: number
}) =>
  Effect.gen(function* () {
    const syncClient = yield* LagClient
    const isWatching = yield* Deferred.make<void>()

    const shownTitles = yield* watchTitles.pipe(
      Effect.map(Stream.tap(() => Deferred.succeed(isWatching, undefined))),
      Effect.flatMap((titles) => Stream.runCollect(Stream.take(titles, input.titleCount))),
      Effect.forkChild,
    )

    yield* Deferred.await(isWatching)

    yield* syncClient.action(Notes, {
      optimistic: (title: string, notes) => notes.update("note_1", (note) => ({ ...note, title })),
      send: () => input.serverWrite,
    })("Typed")

    return yield* Fiber.join(shownTitles)
  })

it.live(
  "a stream that lags behind send never shows the old row",
  () =>
    Effect.gen(function* () {
      yield* showOldNote

      expect(yield* titlesDuringRename({ serverWrite: write("Saved"), titleCount: 3 })).toEqual([
        "Old",
        "Typed",
        "Saved",
      ])
    }).pipe(Effect.provide(TestLayer), Effect.scoped),
  20_000,
)

it.live(
  "a write whose numbering failed after commit still settles",
  () =>
    Effect.gen(function* () {
      const writeWithoutNumbering = Effect.gen(function* () {
        const appStore = yield* AppStore
        const sql = yield* SqlClient.SqlClient

        yield* Ref.set(appStore.notes, [{ organizationId: "org_1", noteId: "note_1", title: "Saved" }])

        yield* sql`insert into rowcast.pending_changes (view_name, audience_key, row_id)
          values ('Notes', 'Organization:org_1', 'note_1')`
      })

      yield* showOldNote

      expect(yield* titlesDuringRename({ serverWrite: writeWithoutNumbering, titleCount: 3 })).toEqual([
        "Old",
        "Typed",
        "Saved",
      ])
    }).pipe(Effect.provide(TestLayer), Effect.scoped),
  20_000,
)

it.live(
  "a write that changes nothing gives the old row back, after asking again when the first lookup fails",
  () =>
    Effect.gen(function* () {
      const failingLookups = yield* FailingLookups

      yield* showOldNote
      yield* Ref.set(failingLookups, 1)

      expect(yield* titlesDuringRename({ serverWrite: Effect.void, titleCount: 3 })).toEqual(["Old", "Typed", "Old"])
      expect(yield* Ref.get(failingLookups)).toBe(0)
    }).pipe(Effect.provide(TestLayer), Effect.scoped),
  20_000,
)
