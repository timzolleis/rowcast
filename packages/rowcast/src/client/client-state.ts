import { Equal, HashMap, Option, Schema } from "effect"
import type { SyncMode } from "../audience.ts"
import { SyncMessage } from "../sync-message.ts"
import type { SyncRequest } from "../sync-message.ts"
import type { SyncVersion } from "../sync-version.ts"

export type ClientView = { readonly name: string; readonly audienceName: string; readonly syncMode: SyncMode }

const audienceNameInKey = (audienceKey: string) => audienceKey.split(":")[0] ?? ""

export type RowsEdit<Row> = (audienceKey: string, rowPerId: ReadonlyMap<string, Row>) => ReadonlyMap<string, Row>

export type ConfirmedRows = {
  readonly encodedRowPerId: ReadonlyMap<string, unknown>
  readonly cursor: Option.Option<SyncVersion>
}

export type PendingWrite = {
  readonly mutationId: string
  readonly viewName: string
  readonly editRows: RowsEdit<unknown>
  readonly touchedPairKeys: Option.Option<ReadonlyArray<ViewAudiencePair>>
  readonly confirmedPairKeys: ReadonlyArray<ViewAudiencePair>
}

export const TabState = Schema.Struct({
  watchedAudienceKeys: Schema.Array(Schema.String),
  unsettledMutationIds: Schema.Array(Schema.String),
})

export type TabState = typeof TabState.Type

export const isSameTabState = Schema.toEquivalence(TabState)

export type ViewAudiencePair = { readonly viewName: string; readonly audienceKey: string }

export type ClientState = {
  readonly otherTabStates: ReadonlyMap<string, TabState>
  readonly confirmedRowsPerPairKey: HashMap.HashMap<ViewAudiencePair, ConfirmedRows>
  readonly pendingWrites: ReadonlyArray<PendingWrite>
  readonly watchedAudienceKeys: ReadonlyArray<string>
  readonly refusedAudienceKeys: ReadonlyArray<string>
}

export const emptyClientState: ClientState = {
  otherTabStates: new Map(),
  confirmedRowsPerPairKey: HashMap.empty(),
  pendingWrites: [],
  watchedAudienceKeys: [],
  refusedAudienceKeys: [],
}

export const emptyConfirmedRows: ConfirmedRows = { encodedRowPerId: new Map(), cursor: Option.none() }

export const viewAudiencePair = (input: ViewAudiencePair): ViewAudiencePair => ({
  viewName: input.viewName,
  audienceKey: input.audienceKey,
})

const hasPair = (pairs: ReadonlyArray<ViewAudiencePair>, pair: ViewAudiencePair) =>
  pairs.some((listedPair) => Equal.equals(listedPair, pair))

const isSyncedPair = (input: {
  readonly pair: ViewAudiencePair
  readonly watchedAudienceKeys: ReadonlyArray<string>
  readonly views: ReadonlyArray<ClientView>
}) =>
  input.views.some(
    (view) =>
      view.name === input.pair.viewName &&
      view.audienceName === audienceNameInKey(input.pair.audienceKey) &&
      (view.syncMode === "eager" || input.watchedAudienceKeys.includes(input.pair.audienceKey)),
  )

const isSettled = (input: {
  readonly state: ClientState
  readonly pendingWrite: PendingWrite
  readonly views: ReadonlyArray<ClientView>
}) => {
  const { state, pendingWrite, views } = input
  const { watchedAudienceKeys } = state

  return Option.match(pendingWrite.touchedPairKeys, {
    onNone: () => false,
    onSome: (touchedPairKeys) =>
      touchedPairKeys
        .filter(
          (touchedPairKey) =>
            touchedPairKey.viewName === pendingWrite.viewName &&
            HashMap.has(state.confirmedRowsPerPairKey, touchedPairKey) &&
            isSyncedPair({ pair: touchedPairKey, watchedAudienceKeys, views }),
        )
        .every((touchedPairKey) => hasPair(pendingWrite.confirmedPairKeys, touchedPairKey)),
  })
}

const withoutSettledWrites = (state: ClientState, views: ReadonlyArray<ClientView>): ClientState => ({
  ...state,
  pendingWrites: state.pendingWrites.filter((pendingWrite) => !isSettled({ state, pendingWrite, views })),
})

export const stateAfterMessage = (input: {
  readonly state: ClientState
  readonly message: SyncMessage
  readonly views: ReadonlyArray<ClientView>
}): ClientState => {
  const { state, views } = input

  const nextState = SyncMessage.match(input.message, {
    RowsFrame: (rowsFrame) => {
      const framePairKey = viewAudiencePair(rowsFrame)

      const confirmedRows = Option.getOrElse(
        HashMap.get(state.confirmedRowsPerPairKey, framePairKey),
        () => emptyConfirmedRows,
      )

      const encodedRowPerId = new Map(rowsFrame.resets ? [] : confirmedRows.encodedRowPerId)

      for (const { id, row } of rowsFrame.changed) encodedRowPerId.set(id, row)

      for (const removedId of rowsFrame.removedIds) encodedRowPerId.delete(removedId)

      return {
        ...state,
        confirmedRowsPerPairKey: HashMap.set(state.confirmedRowsPerPairKey, framePairKey, {
          encodedRowPerId,
          cursor:
            rowsFrame.cursor > 0
              ? Option.some(rowsFrame.cursor)
              : rowsFrame.resets
                ? Option.none()
                : confirmedRows.cursor,
        }),
        pendingWrites: state.pendingWrites.map((pendingWrite) =>
          rowsFrame.settledMutationIds.includes(pendingWrite.mutationId)
            ? { ...pendingWrite, confirmedPairKeys: [...pendingWrite.confirmedPairKeys, framePairKey] }
            : pendingWrite,
        ),
      }
    },
    AudienceDropped: (audienceDropped) => ({
      ...state,
      confirmedRowsPerPairKey: HashMap.remove(state.confirmedRowsPerPairKey, viewAudiencePair(audienceDropped)),
    }),
    AudienceRefused: (audienceRefused) => ({
      ...state,
      refusedAudienceKeys: [...state.refusedAudienceKeys, audienceRefused.audienceKey],
    }),
    MutationsApplied: (mutationsApplied) => ({
      ...state,
      pendingWrites: state.pendingWrites.map((pendingWrite) => {
        const finishedWrite = mutationsApplied.mutations.find(
          ({ mutationId }) => mutationId === pendingWrite.mutationId,
        )

        return finishedWrite === undefined
          ? pendingWrite
          : {
              ...pendingWrite,
              touchedPairKeys: Option.some(finishedWrite.changedViewAudiences.map(viewAudiencePair)),
            }
      }),
    }),
  })

  return withoutSettledWrites(nextState, views)
}

export const ownTabState = (state: ClientState): TabState => ({
  watchedAudienceKeys: state.watchedAudienceKeys.toSorted(),
  unsettledMutationIds: state.pendingWrites
    .filter((pendingWrite) => Option.isNone(pendingWrite.touchedPairKeys))
    .map((pendingWrite) => pendingWrite.mutationId),
})

export const watchedKeysInAllTabs = (state: ClientState) =>
  [
    ...new Set([
      ...state.watchedAudienceKeys,
      ...[...state.otherTabStates.values()].flatMap((tabState) => tabState.watchedAudienceKeys),
    ]),
  ].toSorted()

export const requestForState = (input: {
  readonly clientId: string
  readonly state: ClientState
  readonly watchedAudienceKeys: ReadonlyArray<string>
  readonly views: ReadonlyArray<ClientView>
}): SyncRequest => {
  const { state, watchedAudienceKeys, views } = input

  return {
    clientId: input.clientId,
    watchedAudienceKeys,
    unsettledMutationIds: [
      ...ownTabState(state).unsettledMutationIds,
      ...[...state.otherTabStates.values()].flatMap((tabState) => tabState.unsettledMutationIds),
    ],
    cursors: HashMap.toEntries(state.confirmedRowsPerPairKey).flatMap(([pair, confirmedRows]) =>
      Option.match(confirmedRows.cursor, {
        onNone: () => [],
        onSome: (cursor) => (isSyncedPair({ pair, watchedAudienceKeys, views }) ? [{ ...pair, cursor }] : []),
      }),
    ),
  }
}
