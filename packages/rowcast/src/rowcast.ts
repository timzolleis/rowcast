import { Effect, Schema, Stream } from "effect"
import type { Duration } from "effect"
import { HttpApiEndpoint, HttpApiSchema } from "effect/http-api"
import { Rpc } from "effect/rpc"
import { CurrentClientWrite } from "./current-client-write.ts"
import type { AudienceClass, AudienceKeyFields, SyncMode, TaggedEvent } from "./audience.ts"
import { SyncStore } from "./server/sync-store.ts"
import type { SyncStoreError } from "./server/sync-store.ts"
import { openSyncStream } from "./server/sync-stream.ts"
import type { ViewReaders } from "./server/sync-stream.ts"
import type { SyncWake } from "./server/sync-wake.ts"
import { SyncMessage, SyncRequest } from "./sync-message.ts"
import { ViewChange } from "./synced-view.ts"
import type { SyncedView, SyncedViewService, ViewChangeRoute } from "./synced-view.ts"

const defaultPageSize = 500

const syncRpc = <const Name extends string>(name: Name) =>
  Rpc.make(name, { payload: SyncRequest, success: SyncMessage, stream: true })

const defaultKeepAlive = "15 seconds"

export type SyncEndpointOptions = { readonly keepAlive?: Duration.Input | undefined }

const syncEndpoint = <const Name extends string, const Path extends `/${string}`>(
  name: Name,
  path: Path,
  options?: SyncEndpointOptions,
) =>
  HttpApiEndpoint.post(name, path, {
    payload: SyncRequest,
    success: HttpApiSchema.StreamSse({ data: SyncMessage, keepAlive: options?.keepAlive ?? defaultKeepAlive }),
  })

export type RowcastOptions = { readonly pageSize: number }

export type RegisteredView<ViewService, StreamRequirements> = {
  readonly name: string
  readonly audienceName: string
  readonly syncMode: SyncMode
  readonly changeRoutes: Effect.Effect<ReadonlyArray<ViewChangeRoute>, never, ViewService>
  readonly readers: (
    watchedAudienceKeys: ReadonlyArray<string>,
  ) => Effect.Effect<ViewReaders, never, StreamRequirements>
}

export interface Rowcast<Name extends string, ViewService, StreamRequirements> {
  readonly name: Name
  readonly views: ReadonlyArray<RegisteredView<ViewService, StreamRequirements>>
  readonly add: <
    AddedName extends string,
    AudienceSelf,
    AudienceName extends string,
    Fields extends AudienceKeyFields,
    Mode extends SyncMode,
    Requires,
    Row,
  >(
    syncedView: SyncedView<AddedName, AudienceClass<AudienceSelf, AudienceName, Fields, Mode, Requires>, Row>,
  ) => Rowcast<
    Name,
    ViewService | SyncedViewService<AddedName>,
    StreamRequirements | SyncedViewService<AddedName> | AudienceSelf | Requires
  >
  readonly publish: (
    eventOrChange: TaggedEvent | ViewChange,
  ) => Effect.Effect<void, SyncStoreError, SyncStore | ViewService>
  readonly stream: (
    request: SyncRequest,
  ) => Stream.Stream<SyncMessage, never, StreamRequirements | SyncStore | SyncWake>
  readonly handleEndpoint: (input: {
    readonly payload: SyncRequest
  }) => Effect.Effect<Stream.Stream<SyncMessage>, never, StreamRequirements | SyncStore | SyncWake>
  readonly rpc: ReturnType<typeof syncRpc<Name>>
  readonly endpoint: <const Path extends `/${string}`>(
    path: Path,
    options?: SyncEndpointOptions,
  ) => ReturnType<typeof syncEndpoint<Name, Path>>
}

const makeWithViews = <Name extends string, ViewService, StreamRequirements>(
  name: Name,
  options: RowcastOptions,
  views: ReadonlyArray<RegisteredView<ViewService, StreamRequirements>>,
): Rowcast<Name, ViewService, StreamRequirements> => ({
  name,
  views,
  add: <
    AddedName extends string,
    AudienceSelf,
    AudienceName extends string,
    Fields extends AudienceKeyFields,
    Mode extends SyncMode,
    Requires,
    Row,
  >(
    syncedView: SyncedView<AddedName, AudienceClass<AudienceSelf, AudienceName, Fields, Mode, Requires>, Row>,
  ) => {
    const encodeRow = Schema.encodeEffect(Schema.toCodecJson(syncedView.row))

    const addedView: RegisteredView<
      SyncedViewService<AddedName>,
      SyncedViewService<AddedName> | AudienceSelf | Requires
    > = {
      name: syncedView.name,
      audienceName: syncedView.audience.audienceName,
      syncMode: syncedView.audience.syncMode,
      changeRoutes: Effect.map(Effect.service(syncedView.service), (viewDefinition) => viewDefinition.changes),
      readers: (watchedAudienceKeys) =>
        Effect.gen(function* () {
          const audienceImplementation = yield* Effect.service(syncedView.audience)
          const viewDefinition = yield* Effect.service(syncedView.service)
          const { held, refusedKeys } = yield* audienceImplementation.heldAudiences(watchedAudienceKeys)

          return {
            refusedKeys,
            readers: held.map((audience) => ({
              view: { name: syncedView.name },
              audience,
              listRows: (selection) =>
                Effect.flatMap(viewDefinition.list({ audience, selection }), (viewRows) =>
                  Effect.forEach(viewRows, (viewRow) =>
                    Effect.map(encodeRow(viewRow), (encodedRow) => ({ id: syncedView.id(viewRow), row: encodedRow })),
                  ),
                ).pipe(Effect.orDie),
            })),
          }
        }),
    }

    return makeWithViews<
      Name,
      ViewService | SyncedViewService<AddedName>,
      StreamRequirements | SyncedViewService<AddedName> | AudienceSelf | Requires
    >(name, options, [...views, addedView])
  },
  publish: (eventOrChange) =>
    Effect.gen(function* () {
      const syncStore = yield* SyncStore
      const write = yield* CurrentClientWrite

      const changes =
        eventOrChange instanceof ViewChange
          ? [eventOrChange]
          : (yield* Effect.forEach(views, (registeredView) => registeredView.changeRoutes)).flatMap((changeRoutes) =>
              changeRoutes.flatMap((route) => route.changesOnEvent(eventOrChange)),
            )

      yield* syncStore.record({
        changes: changes.map(({ view, audience, ids }) => ({
          viewName: view.name,
          audienceKey: audience.key,
          rowIds: ids,
        })),
        write,
      })
    }),
  stream: (request) =>
    openSyncStream({
      pageSize: options.pageSize,
      viewReaders: views.map((registeredView) => registeredView.readers),
      request,
    }),
  handleEndpoint: ({ payload }) =>
    Effect.map(Effect.context<StreamRequirements | SyncStore | SyncWake>(), (context) =>
      Stream.provideContext(
        openSyncStream({
          pageSize: options.pageSize,
          viewReaders: views.map((registeredView) => registeredView.readers),
          request: payload,
        }),
        context,
      ),
    ),
  rpc: syncRpc(name),
  endpoint: (path, endpointOptions) => syncEndpoint(name, path, endpointOptions),
})

const make = <const Name extends string>(
  name: Name,
  options: RowcastOptions = { pageSize: defaultPageSize },
): Rowcast<Name, never, never> => makeWithViews(name, options, [])

export const Rowcast = { make }
