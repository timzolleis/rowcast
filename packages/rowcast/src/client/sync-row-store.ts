import { Context, Effect, Layer, Option, Ref } from "effect"
import type { SyncedRow } from "../sync-message.ts"
import type { SyncVersion } from "../sync-version.ts"

export type StoredViewAudience = {
  readonly viewName: string
  readonly audienceKey: string
  readonly cursor: Option.Option<SyncVersion>
  readonly syncedRows: ReadonlyArray<SyncedRow>
}

export type StoredRowsChange = {
  readonly viewName: string
  readonly audienceKey: string
  readonly cursor: Option.Option<SyncVersion>
  readonly resets: boolean
  readonly changed: ReadonlyArray<SyncedRow>
  readonly removedIds: ReadonlyArray<string>
}

export class SyncRowStore extends Context.Service<
  SyncRowStore,
  {
    readonly isSharedBetweenTabs: boolean
    claimClientId(candidateClientId: string): Effect.Effect<string>
    readonly loadViewAudiences: Effect.Effect<ReadonlyArray<StoredViewAudience>>
    loadRows(input: {
      readonly viewName: string
      readonly audienceKey: string
      readonly ids: ReadonlyArray<string>
    }): Effect.Effect<ReadonlyArray<SyncedRow>>
    saveRowsChange(rowsChange: StoredRowsChange): Effect.Effect<void>
    deleteViewAudience(viewAudience: { readonly viewName: string; readonly audienceKey: string }): Effect.Effect<void>
  }
>()("rowcast/SyncRowStore") {
  static readonly layerMemory = Layer.effect(
    SyncRowStore,
    Effect.gen(function* () {
      const clientIdRef = yield* Ref.make(Option.none<string>())
      const viewAudiencesRef = yield* Ref.make<ReadonlyArray<StoredViewAudience>>([])

      const isSameViewAudience =
        (viewAudience: { readonly viewName: string; readonly audienceKey: string }) => (stored: StoredViewAudience) =>
          stored.viewName === viewAudience.viewName && stored.audienceKey === viewAudience.audienceKey

      return SyncRowStore.of({
        isSharedBetweenTabs: false,
        claimClientId: (candidateClientId) =>
          Ref.modify(clientIdRef, (storedClientId) => {
            const clientId = Option.getOrElse(storedClientId, () => candidateClientId)

            return [clientId, Option.some(clientId)]
          }),
        loadRows: (input) =>
          Effect.map(Ref.get(viewAudiencesRef), (viewAudiences) =>
            (viewAudiences.find(isSameViewAudience(input))?.syncedRows ?? []).filter(({ id }) =>
              input.ids.includes(id),
            ),
          ),
        loadViewAudiences: Ref.get(viewAudiencesRef),
        saveRowsChange: (rowsChange) =>
          Ref.update(viewAudiencesRef, (viewAudiences) => {
            const changedIds = new Set([...rowsChange.changed.map(({ id }) => id), ...rowsChange.removedIds])
            const stored = viewAudiences.find(isSameViewAudience(rowsChange))
            const keptRows = rowsChange.resets ? [] : (stored?.syncedRows ?? []).filter(({ id }) => !changedIds.has(id))

            return [
              ...viewAudiences.filter((viewAudience) => !isSameViewAudience(rowsChange)(viewAudience)),
              {
                viewName: rowsChange.viewName,
                audienceKey: rowsChange.audienceKey,
                cursor: rowsChange.cursor,
                syncedRows: [...keptRows, ...rowsChange.changed],
              },
            ]
          }),
        deleteViewAudience: (viewAudience) =>
          Ref.update(viewAudiencesRef, (viewAudiences) =>
            viewAudiences.filter((stored) => !isSameViewAudience(viewAudience)(stored)),
          ),
      })
    }),
  )
}
