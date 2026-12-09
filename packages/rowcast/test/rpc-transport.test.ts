import { PgliteClient } from "@effect/sql-pglite"
import { expect, it, layer } from "@effect/vitest"
import { Effect, Layer, Option, Queue, Ref, Schema, Stream } from "effect"
import { Rpc, RpcGroup, RpcMiddleware, RpcTest } from "effect/rpc"
import { SqlClient } from "effect/sql"
import { CurrentMutation } from "../src/current-mutation.ts"
import { PgSyncStorage } from "../src/server/pg-sync-storage.ts"
import type { SyncStorage } from "../src/server/sync-storage.ts"
import { SyncReactivity } from "../src/server/sync-reactivity.ts"
import type { SyncMessage, SyncRequest } from "../src/sync-message.ts"
import { WriteConfirmationMiddleware } from "../src/write-confirmation-middleware.ts"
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

const TouchNothing = Rpc.make("TouchNothing")

const AppRpcs = RpcGroup.make(RenameNote, TouchNothing, AppSync.rpc)
  .middleware(SessionRpc)
  .middleware(WriteConfirmationMiddleware.Rpc)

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
        }),
      TouchNothing: () => Effect.void,
      AppSync: (request) => Stream.unwrap(syncServer.getSyncStream(request)),
    }
  }),
)

const appRpcsLayerFromStorage = (storageLayer: Layer.Layer<SyncStorage, never, SqlClient.SqlClient | SyncReactivity>) =>
  AppRpcsLayer.pipe(
    Layer.provideMerge(
      Layer.mergeAll(
        SessionRpcLayer,
        WriteConfirmationMiddleware.layerRpc,
        WriteConfirmationMiddleware.layerRpcClient,
        AppSyncServerLayer,
      ),
    ),
    Layer.provideMerge(storageLayer),
    Layer.provideMerge(Layer.mergeAll(PgliteClient.layer(), SyncReactivity.layerMemory, AppStore.layer)),
  )

const TestLayer = appRpcsLayerFromStorage(PgSyncStorage.layer)

const request: SyncRequest = { clientId: "client_1", cursors: [], watchedAudienceKeys: [], unconfirmedWriteIds: [] }

const reset = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient
  const appStore = yield* AppStore

  yield* sql`truncate sync_pending_changes, sync_version_counters, sync_row_versions, sync_write_rows,
    sync_finished_writes`.pipe(Effect.orDie)

  yield* Ref.set(appStore.notes, [])
})

const asClientMutation = (mutationId: string) =>
  Effect.provideService(CurrentMutation, Option.some({ clientId: "client_1", mutationId }))

layer(TestLayer)("Rowcast over Effect RPC", (it) => {
  it.effect("a write made over RPC is confirmed on the same client's stream", () =>
    Effect.gen(function* () {
      yield* reset

      const rpcClient = yield* RpcTest.makeClient(AppRpcs)
      const messages = yield* Queue.unbounded<SyncMessage>()

      yield* Effect.forkScoped(
        Stream.runForEach(rpcClient.AppSync(request), (message) => Queue.offer(messages, message)).pipe(Effect.orDie),
      )

      expect(yield* Queue.take(messages)).toMatchObject({ viewName: "Notes", resets: true, changed: [] })

      yield* rpcClient.RenameNote({ noteId: "note_1", title: "Renamed" }).pipe(asClientMutation("write_1"))

      const messagesAfterWrite = [yield* Queue.take(messages), yield* Queue.take(messages)]

      expect(messagesAfterWrite).toContainEqual(
        expect.objectContaining({
          viewName: "Notes",
          changed: [{ id: "note_1", row: { noteId: "note_1", title: "Renamed" } }],
          confirmedWriteIds: ["write_1"],
        }),
      )

      expect(messagesAfterWrite).toContainEqual(
        expect.objectContaining({
          writes: [
            { mutationId: "write_1", changedViewAudiences: [{ viewName: "Notes", audienceKey: "Organization:org_1" }] },
          ],
        }),
      )
    }).pipe(Effect.scoped),
  )

  it.effect("a write that changes no synced row is reported as finished, with nothing changed", () =>
    Effect.gen(function* () {
      yield* reset

      const rpcClient = yield* RpcTest.makeClient(AppRpcs)
      const messages = yield* Queue.unbounded<SyncMessage>()

      yield* Effect.forkScoped(
        Stream.runForEach(rpcClient.AppSync(request), (message) => Queue.offer(messages, message)).pipe(Effect.orDie),
      )

      yield* Queue.take(messages)
      yield* rpcClient.TouchNothing().pipe(asClientMutation("write_2"))

      expect(yield* Queue.take(messages)).toMatchObject({
        writes: [{ mutationId: "write_2", changedViewAudiences: [] }],
      })
    }).pipe(Effect.scoped),
  )

  it.effect("a call without a client write records nothing to confirm", () =>
    Effect.gen(function* () {
      yield* reset

      const sql = yield* SqlClient.SqlClient
      const rpcClient = yield* RpcTest.makeClient(AppRpcs)

      yield* rpcClient.RenameNote({ noteId: "note_1", title: "Renamed" })

      const [finishedWrites] = yield* sql<{ readonly count: number }>`
        select count(*)::int as "count" from sync_finished_writes`.pipe(Effect.orDie)

      expect(finishedWrites?.count).toBe(0)
    }).pipe(Effect.scoped),
  )
})

it.effect("a write whose finish cannot be recorded fails on the client with SyncStorageError", () =>
  Effect.gen(function* () {
    const rpcClient = yield* RpcTest.makeClient(AppRpcs)
    const writeError = yield* rpcClient.TouchNothing().pipe(asClientMutation("write_3"), Effect.flip)

    expect(writeError._tag).toBe("SyncStorageError")
  }).pipe(
    Effect.provide(appRpcsLayerFromStorage(PgSyncStorage.layerStorage({ prefix: "never_migrated" }))),
    Effect.scoped,
  ),
)
