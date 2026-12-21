import { Effect, Layer, Option } from "effect"
import { Headers, HttpClientRequest, HttpServerRequest } from "effect/http"
import { HttpApiMiddleware } from "effect/http-api"
import { RpcMiddleware } from "effect/rpc"
import { CurrentMutation, OnMutationSent } from "./current-mutation.ts"
import { SyncStorage, SyncStorageError } from "./server/sync-storage.ts"
import type { ClientMutation } from "./server/sync-storage.ts"

const clientIdHeader = "x-rowcast-client-id"
const mutationIdHeader = "x-rowcast-mutation-id"

const clientMutationInHeaders = (headers: Headers.Headers): Option.Option<ClientMutation> =>
  Option.all({ clientId: Headers.get(headers, clientIdHeader), mutationId: Headers.get(headers, mutationIdHeader) })

export class MutationRpc extends RpcMiddleware.Service<MutationRpc>()("rowcast/MutationRpc", {
  error: SyncStorageError,
  requiredForClient: true,
}) {}

export class MutationHttpApi extends HttpApiMiddleware.Service<MutationHttpApi>()("rowcast/MutationHttpApi", {
  error: SyncStorageError,
  requiredForClient: true,
}) {}

const layerRpc = Layer.effect(
  MutationRpc,
  Effect.gen(function* () {
    const syncStorage = yield* SyncStorage

    return MutationRpc.of((handler, { headers }) =>
      Option.match(clientMutationInHeaders(headers), {
        onNone: () => handler,
        onSome: (clientMutation) =>
          handler.pipe(
            Effect.provideService(CurrentMutation, Option.some(clientMutation)),
            Effect.tap(() => syncStorage.insertAppliedMutation(clientMutation)),
          ),
      }),
    )
  }),
)

export const layerRpcClient = RpcMiddleware.layerClient(MutationRpc, ({ request, next }) =>
  Effect.flatMap(Effect.service(CurrentMutation), (currentMutation) =>
    Option.match(currentMutation, {
      onNone: () => next(request),
      onSome: ({ clientId, mutationId }) =>
        Effect.andThen(
          Effect.flatten(Effect.service(OnMutationSent)),
          next({
            ...request,
            headers: Headers.setAll(request.headers, { [clientIdHeader]: clientId, [mutationIdHeader]: mutationId }),
          }),
        ),
    }),
  ),
)

const layerHttpApi = Layer.effect(
  MutationHttpApi,
  Effect.gen(function* () {
    const syncStorage = yield* SyncStorage

    return MutationHttpApi.of((handler) =>
      Effect.flatMap(Effect.service(HttpServerRequest.HttpServerRequest), (request) =>
        Option.match(clientMutationInHeaders(request.headers), {
          onNone: () => handler,
          onSome: (clientMutation) =>
            handler.pipe(
              Effect.provideService(CurrentMutation, Option.some(clientMutation)),
              Effect.tap(() => syncStorage.insertAppliedMutation(clientMutation)),
            ),
        }),
      ),
    )
  }),
)

export const layerHttpApiClient = HttpApiMiddleware.layerClient(MutationHttpApi, ({ request, next }) =>
  Effect.flatMap(Effect.service(CurrentMutation), (currentMutation) =>
    Option.match(currentMutation, {
      onNone: () => next(request),
      onSome: ({ clientId, mutationId }) =>
        Effect.andThen(
          Effect.flatten(Effect.service(OnMutationSent)),
          next(HttpClientRequest.setHeaders(request, { [clientIdHeader]: clientId, [mutationIdHeader]: mutationId })),
        ),
    }),
  ),
)

export const MutationMiddleware = {
  Rpc: MutationRpc,
  HttpApi: MutationHttpApi,
  layerRpc,
  layerRpcClient,
  layerHttpApi,
  layerHttpApiClient,
}
