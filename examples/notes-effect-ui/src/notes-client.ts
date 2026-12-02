import { Context, Effect, Layer } from "effect"
import { FetchHttpClient } from "effect/http"
import { RpcClient, RpcSerialization } from "effect/rpc"
import { SyncClient, SyncLeader, WriteConfirmationMiddleware } from "@rowcast/core"
import { layerIndexedDbSyncRowStore } from "@rowcast/core/indexed-db"
import { AppRpcs, AppSync } from "rowcast-example-notes/notes-app"

const storeName = "notes-effect-ui"

const makeAppRpcClient = RpcClient.make(AppRpcs)

export class AppRpcClient extends Context.Service<AppRpcClient, Effect.Success<typeof makeAppRpcClient>>()(
  "notes-effect-ui/AppRpcClient",
) {}

export class AppSyncClient extends SyncClient.Service<AppSyncClient>()("notes-effect-ui/AppSyncClient", {
  sync: AppSync,
}) {}

const RpcProtocolLayer = (rpcUrl: string) =>
  RpcClient.layerProtocolHttp({ url: rpcUrl }).pipe(
    Layer.provide(Layer.mergeAll(RpcSerialization.layerNdjson, FetchHttpClient.layer)),
  )

export const notesClientLayer = (rpcUrl: string) =>
  Layer.mergeAll(
    AppSyncClient.layerRpc(AppRpcs).pipe(
      Layer.provide(Layer.mergeAll(layerIndexedDbSyncRowStore(storeName), SyncLeader.layerBrowser(storeName))),
    ),
    Layer.effect(AppRpcClient, makeAppRpcClient).pipe(Layer.provide(WriteConfirmationMiddleware.layerRpcClient)),
  ).pipe(Layer.provide(RpcProtocolLayer(rpcUrl)))
