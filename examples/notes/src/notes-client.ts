import { Context, Effect, Layer } from "effect"
import { FetchHttpClient } from "effect/http"
import { RpcClient, RpcSerialization } from "effect/rpc"
import { SyncClient, SyncRowStore, WriteConfirmationMiddleware } from "@rowcast/core"
import { AppRpcs, AppSync, Notes } from "./notes-app.ts"
import type { Note } from "./notes-app.ts"

const makeAppRpcClient = RpcClient.make(AppRpcs)

export class AppRpcClient extends Context.Service<AppRpcClient, Effect.Success<typeof makeAppRpcClient>>()(
  "notes/AppRpcClient",
) {}

export class AppSyncClient extends SyncClient.Service<AppSyncClient>()("notes/AppSyncClient", { sync: AppSync }) {}

const RpcProtocolLayer = (serverUrl: string) =>
  RpcClient.layerProtocolHttp({ url: `${serverUrl}/rpc` }).pipe(
    Layer.provide(Layer.mergeAll(RpcSerialization.layerNdjson, FetchHttpClient.layer)),
  )

export const notesClientLayer = (serverUrl: string) =>
  Layer.mergeAll(
    AppSyncClient.layerRpc(AppRpcs).pipe(Layer.provide(SyncRowStore.layerMemory)),
    Layer.effect(AppRpcClient, makeAppRpcClient).pipe(Layer.provide(WriteConfirmationMiddleware.layerRpcClient)),
  ).pipe(Layer.provide(RpcProtocolLayer(serverUrl)))

export const addNote = Effect.gen(function* () {
  const syncClient = yield* AppSyncClient
  const rpcClient = yield* AppRpcClient

  return syncClient.action(Notes, {
    optimistic: (input: { readonly organizationId: string; readonly noteId: string; readonly title: string }, notes) =>
      notes.insert(Notes.audience.make({ organizationId: input.organizationId }), {
        noteId: input.noteId,
        title: input.title,
      } satisfies Note),
    send: (input) => rpcClient.AddNote(input),
  })
})

export const renameNote = Effect.gen(function* () {
  const syncClient = yield* AppSyncClient
  const rpcClient = yield* AppRpcClient

  return syncClient.action(Notes, {
    optimistic: (input: { readonly noteId: string; readonly title: string }, notes) =>
      notes.update(input.noteId, (note) => ({ ...note, title: input.title })),
    send: (input) => rpcClient.RenameNote(input),
  })
})
