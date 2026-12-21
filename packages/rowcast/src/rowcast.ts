import { Effect, Option, Schema } from "effect"
import type { Duration } from "effect"
import { HttpApiEndpoint, HttpApiSchema } from "effect/http-api"
import { Rpc } from "effect/rpc"
import { RowSelection } from "./row-selection.ts"
import { shareRowReads } from "./server/shared-row-reads.ts"
import type { AudienceClass, AudienceKeyFields, AudienceValue, SyncMode } from "./audience.ts"
import type { ViewReaders } from "./server/sync-stream.ts"
import { SyncMessage, SyncRequest } from "./sync-message.ts"
import type { SyncedRow } from "./sync-message.ts"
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

export type ResolvedView<AudienceRequirements> = {
  readonly changeRoutes: ReadonlyArray<ViewChangeRoute>
  readonly readers: (
    watchedAudienceKeys: ReadonlyArray<string>,
  ) => Effect.Effect<ViewReaders, never, AudienceRequirements>
}

export type RegisteredView<ViewServices, AudienceRequirements> = {
  readonly name: string
  readonly audienceName: string
  readonly syncMode: SyncMode
  readonly resolve: Effect.Effect<ResolvedView<AudienceRequirements>, never, ViewServices>
}

export interface Rowcast<Name extends string, ViewServices, AudienceRequirements> {
  readonly name: Name
  readonly options: RowcastOptions
  readonly views: ReadonlyArray<RegisteredView<ViewServices, AudienceRequirements>>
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
  ) => Rowcast<Name, ViewServices | SyncedViewService<AddedName> | AudienceSelf, AudienceRequirements | Requires>
  readonly rpc: ReturnType<typeof syncRpc<Name>>
  readonly endpoint: <const Path extends `/${string}`>(
    path: Path,
    options?: SyncEndpointOptions,
  ) => ReturnType<typeof syncEndpoint<Name, Path>>
}

const makeWithViews = <Name extends string, ViewServices, AudienceRequirements>(
  name: Name,
  options: RowcastOptions,
  views: ReadonlyArray<RegisteredView<ViewServices, AudienceRequirements>>,
): Rowcast<Name, ViewServices, AudienceRequirements> => ({
  name,
  options,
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

    const addedView: RegisteredView<SyncedViewService<AddedName> | AudienceSelf, Requires> = {
      name: syncedView.name,
      audienceName: syncedView.audience.audienceName,
      syncMode: syncedView.audience.syncMode,
      resolve: Effect.gen(function* () {
        const audienceImplementation = yield* Effect.service(syncedView.audience)
        const viewDefinition = yield* Effect.service(syncedView.service)

        const listRows = (
          audience: AudienceValue<AudienceName, Fields>,
          selection: RowSelection,
        ): Effect.Effect<ReadonlyArray<SyncedRow>> =>
          Effect.flatMap(viewDefinition.list({ audience, selection }), (viewRows) =>
            Effect.forEach(viewRows, (viewRow) =>
              Effect.map(encodeRow(viewRow), (encodedRow) => ({ id: syncedView.id(viewRow), row: encodedRow })),
            ),
          ).pipe(Effect.orDie)

        const listSharedRows = yield* shareRowReads({
          pageSize: options.pageSize,
          listRowsWithIds: ({ audienceKey, ids }) =>
            Option.match(syncedView.audience.decodeKey(audienceKey), {
              onNone: () => Effect.succeed([]),
              onSome: (audience) => listRows(audience, RowSelection.RowsWithIds({ ids })),
            }),
        })

        return {
          changeRoutes: viewDefinition.changes,
          readers: (watchedAudienceKeys) =>
            Effect.map(audienceImplementation.heldAudiences(watchedAudienceKeys), ({ held, refusedKeys }) => ({
              refusedKeys,
              readers: held.map((audience) => ({
                view: { name: syncedView.name },
                audience,
                listRowsPage: (page) => listRows(audience, RowSelection.RowsPage(page)),
                listRowsAtVersions: (rowVersions) => listSharedRows(audience.key, rowVersions),
              })),
            })),
        }
      }),
    }

    return makeWithViews<
      Name,
      ViewServices | SyncedViewService<AddedName> | AudienceSelf,
      AudienceRequirements | Requires
    >(name, options, [...views, addedView])
  },
  rpc: syncRpc(name),
  endpoint: (path, endpointOptions) => syncEndpoint(name, path, endpointOptions),
})

const make = <const Name extends string>(
  name: Name,
  options: RowcastOptions = { pageSize: defaultPageSize },
): Rowcast<Name, never, never> => makeWithViews(name, options, [])

export const Rowcast = { make }
