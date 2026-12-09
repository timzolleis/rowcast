import { Effect, Layer, Option } from "effect"
import { Headers, HttpClientRequest, HttpServerRequest } from "effect/http"
import { HttpApiMiddleware } from "effect/http-api"
import { RpcMiddleware } from "effect/rpc"
import { CurrentMutation } from "./current-mutation.ts"
import { SyncStorage, SyncStorageError } from "./server/sync-storage.ts"
import type { ClientMutation } from "./server/sync-storage.ts"

const clientIdHeader = "x-rowcast-client-id"
const writeIdHeader = "x-rowcast-write-id"

const clientMutationInHeaders = (headers: Headers.Headers): Option.Option<ClientMutation> =>
  Option.all({ clientId: Headers.get(headers, clientIdHeader), writeId: Headers.get(headers, writeIdHeader) })

export class WriteConfirmationRpc extends RpcMiddleware.Service<WriteConfirmationRpc>()(
  "rowcast/WriteConfirmationRpc",
  {
    error: SyncStorageError,
    requiredForClient: true,
  },
) {}

export class WriteConfirmationHttpApi extends HttpApiMiddleware.Service<WriteConfirmationHttpApi>()(
  "rowcast/WriteConfirmationHttpApi",
  {
    error: SyncStorageError,
    requiredForClient: true,
  },
) {}

const layerRpc = Layer.effect(
  WriteConfirmationRpc,
  Effect.gen(function* () {
    const syncStorage = yield* SyncStorage

    return WriteConfirmationRpc.of((handler, { headers }) =>
      Option.match(clientMutationInHeaders(headers), {
        onNone: () => handler,
        onSome: (clientMutation) =>
          handler.pipe(
            Effect.provideService(CurrentMutation, Option.some(clientMutation)),
            Effect.tap(() => syncStorage.recordFinishedWrite(clientMutation)),
          ),
      }),
    )
  }),
)

export const layerRpcClient = RpcMiddleware.layerClient(WriteConfirmationRpc, ({ request, next }) =>
  Effect.flatMap(Effect.service(CurrentMutation), (currentMutation) =>
    Option.match(currentMutation, {
      onNone: () => next(request),
      onSome: ({ clientId, writeId }) =>
        next({
          ...request,
          headers: Headers.setAll(request.headers, { [clientIdHeader]: clientId, [writeIdHeader]: writeId }),
        }),
    }),
  ),
)

const layerHttpApi = Layer.effect(
  WriteConfirmationHttpApi,
  Effect.gen(function* () {
    const syncStorage = yield* SyncStorage

    return WriteConfirmationHttpApi.of((handler) =>
      Effect.flatMap(Effect.service(HttpServerRequest.HttpServerRequest), (request) =>
        Option.match(clientMutationInHeaders(request.headers), {
          onNone: () => handler,
          onSome: (clientMutation) =>
            handler.pipe(
              Effect.provideService(CurrentMutation, Option.some(clientMutation)),
              Effect.tap(() => syncStorage.recordFinishedWrite(clientMutation)),
            ),
        }),
      ),
    )
  }),
)

export const layerHttpApiClient = HttpApiMiddleware.layerClient(WriteConfirmationHttpApi, ({ request, next }) =>
  Effect.flatMap(Effect.service(CurrentMutation), (currentMutation) =>
    Option.match(currentMutation, {
      onNone: () => next(request),
      onSome: ({ clientId, writeId }) =>
        next(HttpClientRequest.setHeaders(request, { [clientIdHeader]: clientId, [writeIdHeader]: writeId })),
    }),
  ),
)

export const WriteConfirmationMiddleware = {
  Rpc: WriteConfirmationRpc,
  HttpApi: WriteConfirmationHttpApi,
  layerRpc,
  layerRpcClient,
  layerHttpApi,
  layerHttpApiClient,
}
