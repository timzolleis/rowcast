import { syncedAction, syncedCollectionOptions } from "@rowcast/core/tanstack-db"
import { createCollection } from "@tanstack/db"
import { Context, Effect, Layer, ManagedRuntime } from "effect"
import { FetchHttpClient } from "effect/http"
import { RpcClient, RpcSerialization } from "effect/rpc"
import { SyncClient, SyncLeader, WriteConfirmationMiddleware } from "@rowcast/core"
import { layerIndexedDbSyncRowStore } from "@rowcast/core/indexed-db"
import { AppRpcs, AppSync, Notes, OrganizationAudience } from "rowcast-example-notes/notes-app"
import type { Note } from "rowcast-example-notes/notes-app"

const makeAppRpcClient = RpcClient.make(AppRpcs)

export class AppRpcClient extends Context.Service<AppRpcClient, Effect.Success<typeof makeAppRpcClient>>()(
  "notes-tanstack-db/AppRpcClient",
) {}

export class AppSyncClient extends SyncClient.Service<AppSyncClient>()("notes-tanstack-db/AppSyncClient", {
  sync: AppSync,
}) {}

const syncStoreName = "notes-tanstack-db"

const RpcProtocolLayer = RpcClient.layerProtocolHttp({ url: new URL("/rpc", window.location.origin).href }).pipe(
  Layer.provide(Layer.mergeAll(RpcSerialization.layerNdjson, FetchHttpClient.layer)),
)

const AppClientLayer = Layer.mergeAll(
  AppSyncClient.layerRpc(AppRpcs).pipe(
    Layer.provide(Layer.mergeAll(layerIndexedDbSyncRowStore(syncStoreName), SyncLeader.layerBrowser(syncStoreName))),
  ),
  Layer.effect(AppRpcClient, makeAppRpcClient).pipe(Layer.provide(WriteConfirmationMiddleware.layerRpcClient)),
).pipe(Layer.provide(RpcProtocolLayer))

const runtime = ManagedRuntime.make(AppClientLayer)

const organizationAudience = OrganizationAudience.make({ organizationId: "org_1" })

export const notesCollection = createCollection(
  syncedCollectionOptions({ runtime, syncClient: AppSyncClient, view: Notes, audience: organizationAudience }),
)

export const addNote = syncedAction({
  runtime,
  syncClient: AppSyncClient,
  view: Notes,
  optimistic: (newNote: Note, notes) => notes.insert(organizationAudience, newNote),
  send: (newNote) =>
    Effect.flatMap(AppRpcClient, (rpcClient) =>
      rpcClient.AddNote({ organizationId: organizationAudience.organizationId, ...newNote }),
    ),
})

export const renameNote = syncedAction({
  runtime,
  syncClient: AppSyncClient,
  view: Notes,
  optimistic: (rename: { readonly noteId: string; readonly title: string }, notes) =>
    notes.update(rename.noteId, (note) => ({ ...note, title: rename.title })),
  send: (rename) => Effect.flatMap(AppRpcClient, (rpcClient) => rpcClient.RenameNote(rename)),
})
