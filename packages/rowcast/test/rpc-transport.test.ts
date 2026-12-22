import { PgliteClient } from "@effect/sql-pglite"
import { expect, layer } from "@effect/vitest"
import { Effect, Layer, Queue, Ref, Schema, Stream } from "effect"
import { Rpc, RpcGroup, RpcMiddleware, RpcTest } from "effect/rpc"
import { SqlClient } from "effect/sql"
import { PgSyncStorage } from "../src/server/pg-sync-storage.ts"
import type { SyncStorage } from "../src/server/sync-storage.ts"
import { SyncReactivity } from "../src/server/sync-reactivity.ts"
import type { SyncMessage, SyncRequest } from "../src/sync-message.ts"
import {
  AppStore,
  AppSync,
  AppSyncServer,
  AppSyncServerLayer,
  CurrentUser,
  NoteWrittenEvent,
} from "./fixtures/notes-app.ts"

class SessionRpc extends RpcMiddleware.Service<SessionRpc, { provides: CurrentUser }>()("test/SessionRpc") {}

const SessionRpcLayer = Layer.succeed(
  SessionRpc,
  SessionRpc.of((handler) =>
    Effect.provideService(
      handler,
      CurrentUser,
      CurrentUser.of({ userId: "user_1", organizationIds: ["org_1"], readableBatchIds: [] }),
    ),
  ),
)

const RenameNote = Rpc.make("RenameNote", { payload: { noteId: Schema.String, title: Schema.String } })

const AppRpcs = RpcGroup.make(RenameNote, AppSync.rpc).middleware(SessionRpc)

const AppRpcsLayer = AppRpcs.toLayer(
  Effect.gen(function* () {
    const appStore = yield* AppStore
    const syncServer = yield* AppSyncServer

    return {
      RenameNote: ({ noteId, title }) =>
        Effect.gen(function* () {
          yield* Ref.update(appStore.notes, (storedNotes) => [
            ...storedNotes.filter((storedNote) => storedNote.noteId !== noteId),
            { organizationId: "org_1", noteId, title },
          ])

          yield* syncServer.handleEvent(NoteWrittenEvent.make({ organizationId: "org_1", noteId }))
        }).pipe(Effect.orDie),
      AppSync: (request) => Stream.unwrap(syncServer.getSyncStream(request)),
    }
  }),
)

const appRpcsLayerFromStorage = (storageLayer: Layer.Layer<SyncStorage, never, SqlClient.SqlClient | SyncReactivity>) =>
  AppRpcsLayer.pipe(
    Layer.provideMerge(Layer.mergeAll(SessionRpcLayer, AppSyncServerLayer)),
    Layer.provideMerge(storageLayer),
    Layer.provideMerge(Layer.mergeAll(PgliteClient.layer(), SyncReactivity.layerMemory, AppStore.layer)),
  )

const TestLayer = appRpcsLayerFromStorage(PgSyncStorage.layer)

const request: SyncRequest = { cursors: [], watchedAudienceKeys: [] }

const reset = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient
  const appStore = yield* AppStore

  yield* sql`truncate rowcast.pending_changes, rowcast.version_counters, rowcast.row_versions`.pipe(Effect.orDie)

  yield* Ref.set(appStore.notes, [])
})

layer(TestLayer)("Rowcast over Effect RPC", (it) => {
  it.effect("a write made over RPC arrives on the stream, at the version the view then has", () =>
    Effect.gen(function* () {
      yield* reset

      const rpcClient = yield* RpcTest.makeClient(AppRpcs)
      const messages = yield* Queue.unbounded<SyncMessage>()

      yield* Effect.forkScoped(
        Stream.runForEach(rpcClient.AppSync(request), (message) => Queue.offer(messages, message)).pipe(Effect.orDie),
      )

      expect(yield* Queue.take(messages)).toMatchObject({ viewName: "Notes", resets: true, changed: [] })

      yield* rpcClient.RenameNote({ noteId: "note_1", title: "Renamed" })

      expect(yield* Queue.take(messages)).toMatchObject({
        viewName: "Notes",
        cursor: 1,
        changed: [{ id: "note_1", row: { noteId: "note_1", title: "Renamed" } }],
      })
      expect(yield* Stream.runCollect(rpcClient.AppSync({ ...request, latestVersionsOf: "Notes" }))).toMatchObject([
        { versions: [{ viewName: "Notes", audienceKey: "Organization:org_1", version: 1 }] },
      ])
    }).pipe(Effect.scoped),
  )
})
