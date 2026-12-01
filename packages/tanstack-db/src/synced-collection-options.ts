import type { CollectionConfig } from "@tanstack/db"
import { Cause, Effect, Exit, Fiber, Stream } from "effect"
import type { Context, ManagedRuntime } from "effect"
import type { AnyAudienceClass, AudienceClassValue, SyncClientService, SyncedView, WatchedRowsChange } from "rowcast"

export const syncedCollectionOptions = <
  RuntimeServices,
  ClientIdentifier extends RuntimeServices,
  RuntimeError,
  Name extends string,
  Audience extends AnyAudienceClass,
  Row extends object,
>(input: {
  readonly runtime: ManagedRuntime.ManagedRuntime<RuntimeServices, RuntimeError>
  readonly syncClient: Context.Key<ClientIdentifier, SyncClientService>
  readonly view: SyncedView<Name, Audience, Row>
  readonly audience: AudienceClassValue<Audience>
}): CollectionConfig<Row, string> => ({
  id: `${input.view.name}:${input.audience.key}`,
  getKey: (viewRow) => input.view.id(viewRow),
  sync: {
    rowUpdateMode: "full",
    sync: ({ begin, write, commit, markReady, fail }) => {
      const applyRowsChange = (rowsChange: WatchedRowsChange<Row>) =>
        Effect.sync(() => {
          begin({ snapshot: rowsChange.resets })

          for (const viewRow of rowsChange.upsertedRows) {
            write({ type: rowsChange.resets ? "insert" : "update", value: viewRow })
          }

          for (const removedId of rowsChange.removedIds) write({ type: "delete", key: removedId })

          void commit()
          markReady()
        })

      const watchState = { isCleanedUp: false }

      const watchFiber = input.runtime.runFork(
        Effect.flatMap(Effect.service(input.syncClient), (syncClient) =>
          Stream.runForEach(syncClient.watchChanges(input.view, input.audience), applyRowsChange),
        ),
      )

      watchFiber.addObserver((watchExit) => {
        if (Exit.isFailure(watchExit) && !watchState.isCleanedUp) fail(Cause.squash(watchExit.cause))
      })

      return () => {
        watchState.isCleanedUp = true
        input.runtime.runFork(Fiber.interrupt(watchFiber))
      }
    },
  },
})
