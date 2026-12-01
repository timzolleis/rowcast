import { Context, Effect, Option } from "effect"
import type { AnyAudienceClass, TaggedEvent } from "./audience.ts"
import { SyncStorage } from "./server/sync-storage.ts"
import type { ClientWrite } from "./server/sync-storage.ts"
import { ViewChange } from "./synced-view.ts"
import type { SyncedView, SyncedViewService, ViewChangeRoute } from "./synced-view.ts"

export const CurrentClientWrite = Context.Reference<Option.Option<ClientWrite>>("rowcast/CurrentClientWrite", {
  defaultValue: () => Option.none(),
})

export type RegisteredView<ViewName extends string> = {
  readonly name: string
  readonly audience: AnyAudienceClass
  readonly changeRoutes: Effect.Effect<ReadonlyArray<ViewChangeRoute>, never, SyncedViewService<ViewName>>
}

export interface Rowcast<Name extends string, ViewName extends string> {
  readonly name: Name
  readonly views: ReadonlyArray<RegisteredView<ViewName>>
  readonly add: <AddedName extends string, Audience extends AnyAudienceClass, Row>(
    syncedView: SyncedView<AddedName, Audience, Row>,
  ) => Rowcast<Name, ViewName | AddedName>
  readonly publish: (
    eventOrChange: TaggedEvent | ViewChange,
  ) => Effect.Effect<void, never, SyncStorage | SyncedViewService<ViewName>>
}

const makeWithViews = <Name extends string, ViewName extends string>(
  name: Name,
  views: ReadonlyArray<RegisteredView<ViewName>>,
): Rowcast<Name, ViewName> => ({
  name,
  views,
  add: <AddedName extends string, Audience extends AnyAudienceClass, Row>(
    syncedView: SyncedView<AddedName, Audience, Row>,
  ) =>
    makeWithViews<Name, ViewName | AddedName>(name, [
      ...views,
      {
        name: syncedView.name,
        audience: syncedView.audience,
        changeRoutes: Effect.map(Effect.service(syncedView.service), (viewDefinition) => viewDefinition.changes),
      },
    ]),
  publish: (eventOrChange) =>
    Effect.gen(function* () {
      const syncStorage = yield* SyncStorage
      const clientWrite = yield* CurrentClientWrite

      const changes =
        eventOrChange instanceof ViewChange
          ? [eventOrChange]
          : (yield* Effect.forEach(views, (registeredView) => registeredView.changeRoutes)).flatMap((changeRoutes) =>
              changeRoutes.flatMap((route) => route.changesOnEvent(eventOrChange)),
            )

      yield* syncStorage.recordChanges({ changes, clientWrite })
    }),
})

const make = <const Name extends string>(name: Name): Rowcast<Name, never> => makeWithViews(name, [])

export const Rowcast = { make }
