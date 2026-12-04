import { PgliteClient } from "@effect/sql-pglite"
import { expect, it, layer } from "@effect/vitest"
import { Effect, Layer, Option, Queue, Ref, Schema, Stream } from "effect"
import { Rpc, RpcGroup, RpcMiddleware, RpcTest } from "effect/rpc"
import { SqlClient } from "effect/sql"
import { CurrentClientWrite } from "../src/current-client-write.ts"
import { PgSyncStore } from "../src/server/pg-sync-store.ts"
import { migratedPgSyncStore } from "./fixtures/pg-sync-store.ts"
import type { SyncStore } from "../src/server/sync-store.ts"
import { SyncWake } from "../src/server/sync-wake.ts"
import type { SyncMessage, SyncRequest } from "../src/sync-message.ts"
import { WriteConfirmationMiddleware } from "../src/write-confirmation-middleware.ts"
import {
  AppStore,
  AppSync,
  BatchAudienceLayer,
  CurrentUser,
  DocumentsLayer,
  NotesLayer,
  NoteWrittenEvent,
  OrganizationAudienceLayer,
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

    return {
      RenameNote: ({ noteId, title }) =>
        Effect.gen(function* () {
          yield* Ref.update(appStore.notes, (storedNotes) => [
            ...storedNotes.filter((storedNote) => storedNote.noteId !== noteId),
            { organizationId: "org_1", noteId, title },
          ])

          yield* AppSync.publish(NoteWrittenEvent.make({ organizationId: "org_1", noteId }))
        }),
      TouchNothing: () => Effect.void,
      AppSync: (request) => AppSync.stream(request),
    }
  }),
)

const appRpcsLayerFromStore = (storeLayer: Layer.Layer<SyncStore, never, SqlClient.SqlClient | SyncWake>) =>
  AppRpcsLayer.pipe(
    Layer.provideMerge(
      Layer.mergeAll(
        SessionRpcLayer,
        WriteConfirmationMiddleware.layerRpc,
        WriteConfirmationMiddleware.layerRpcClient,
        NotesLayer,
        DocumentsLayer,
        OrganizationAudienceLayer,
        BatchAudienceLayer,
      ),
    ),
    Layer.provideMerge(storeLayer),
    Layer.provideMerge(Layer.mergeAll(PgliteClient.layer(), SyncWake.layerMemory, AppStore.layer)),
  )

const TestLayer = appRpcsLayerFromStore(migratedPgSyncStore())

const request: SyncRequest = { clientId: "client_1", cursors: [], watchedAudienceKeys: [], unconfirmedWriteIds: [] }

const reset = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient
  const appStore = yield* AppStore

  yield* sql`truncate sync_pending_changes, sync_version_counters, sync_row_versions, sync_write_rows,
    sync_finished_writes`.pipe(Effect.orDie)

  yield* Ref.set(appStore.notes, [])
})

const asClientWrite = (writeId: string) =>
  Effect.provideService(CurrentClientWrite, Option.some({ clientId: "client_1", writeId }))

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

      yield* rpcClient.RenameNote({ noteId: "note_1", title: "Renamed" }).pipe(asClientWrite("write_1"))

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
            { writeId: "write_1", changedViewAudiences: [{ viewName: "Notes", audienceKey: "Organization:org_1" }] },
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
      yield* rpcClient.TouchNothing().pipe(asClientWrite("write_2"))

      expect(yield* Queue.take(messages)).toMatchObject({
        writes: [{ writeId: "write_2", changedViewAudiences: [] }],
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

it.effect("a write whose finish cannot be recorded fails on the client with SyncStoreError", () =>
  Effect.gen(function* () {
    const rpcClient = yield* RpcTest.makeClient(AppRpcs)
    const writeError = yield* rpcClient.TouchNothing().pipe(asClientWrite("write_3"), Effect.flip)

    expect(writeError._tag).toBe("SyncStoreError")
  }).pipe(Effect.provide(appRpcsLayerFromStore(PgSyncStore.layer({ tablePrefix: "never_migrated" }))), Effect.scoped),
)
