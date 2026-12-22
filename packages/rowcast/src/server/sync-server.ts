import { Context, Effect, Layer, Stream } from "effect"
import type { TaggedEvent } from "../audience.ts"
import type { RegisteredView, RowcastOptions } from "../rowcast.ts"
import { LatestVersions } from "../sync-message.ts"
import type { SyncMessage, SyncRequest } from "../sync-message.ts"
import type { ViewChange } from "../synced-view.ts"
import { SyncReactivity } from "./sync-reactivity.ts"
import { SyncStorage } from "./sync-storage.ts"
import type { SyncStorageError } from "./sync-storage.ts"
import { openSyncStream } from "./sync-stream.ts"

export interface SyncServerService<AudienceRequirements> {
  readonly publishViewChanges: (changes: ReadonlyArray<ViewChange>) => Effect.Effect<void, SyncStorageError>
  readonly handleEvent: (event: TaggedEvent) => Effect.Effect<void, SyncStorageError>
  readonly getSyncStream: (
    request: SyncRequest,
  ) => Effect.Effect<Stream.Stream<SyncMessage>, never, AudienceRequirements>
}

const Service =
  <Self>() =>
  <const Id extends string, ViewServices, AudienceRequirements>(
    id: Id,
    definition: {
      readonly sync: {
        readonly options: RowcastOptions
        readonly views: ReadonlyArray<RegisteredView<ViewServices, AudienceRequirements>>
      }
    },
  ) => {
    const serverService = Context.Service<Self, SyncServerService<AudienceRequirements>>()(id)

    const layer: Layer.Layer<Self, never, ViewServices | SyncStorage | SyncReactivity> = Layer.effect(
      serverService,
      Effect.gen(function* () {
        const syncStorage = yield* SyncStorage
        const syncReactivity = yield* SyncReactivity
        const resolvedViews = yield* Effect.forEach(definition.sync.views, (registeredView) => registeredView.resolve)
        const changeRoutes = resolvedViews.flatMap((resolvedView) => resolvedView.changeRoutes)

        const publishViewChanges = Effect.fn("SyncServer.publishViewChanges")(function* (
          changes: ReadonlyArray<ViewChange>,
        ) {
          yield* syncStorage.appendChanges({ changes })
        })

        return serverService.of({
          publishViewChanges,
          handleEvent: Effect.fn("SyncServer.handleEvent")(function* (event) {
            const changes = changeRoutes.flatMap((route) => route.changesOnEvent(event))

            yield* Effect.annotateCurrentSpan({ "rowcast.event": event._tag, "rowcast.changes": changes.length })
            yield* publishViewChanges(changes)
          }),
          getSyncStream: Effect.fn("SyncServer.getSyncStream")(function* (request) {
            const { latestVersionsOf } = request

            if (latestVersionsOf !== undefined) {
              const requestedReaders = yield* Effect.forEach(
                resolvedViews.filter((resolvedView) => resolvedView.name === latestVersionsOf),
                (resolvedView) => resolvedView.readers(request.watchedAudienceKeys),
              )

              const audienceKeys = requestedReaders.flatMap(({ readers }) =>
                readers.map(({ audience }) => audience.key),
              )

              return syncStorage.listLatestVersions({ viewName: latestVersionsOf, audienceKeys }).pipe(
                Effect.map((versions) => LatestVersions.make({ versions })),
                Stream.fromEffect,
                Stream.catchTag("SyncStorageError", (error) =>
                  Stream.fromEffectDrain(
                    Effect.logWarning("rowcast: reading the latest versions failed; the client asks again", error),
                  ),
                ),
              )
            }

            const viewReaders = yield* Effect.forEach(resolvedViews, (resolvedView) =>
              resolvedView.readers(request.watchedAudienceKeys),
            )

            return openSyncStream({
              pageSize: definition.sync.options.pageSize,
              viewReaders,
              request,
              syncStorage,
              syncReactivity,
            })
          }),
        })
      }),
    )

    return Object.assign(serverService, { layer })
  }

export const SyncServer = { Service }
