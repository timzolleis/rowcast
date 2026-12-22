import { HashMap, Option, Schema } from "effect"
import type { SyncMode } from "../audience.ts"
import { SyncMessage } from "../sync-message.ts"
import type { LatestVersions, SyncRequest } from "../sync-message.ts"
import { firstSyncVersion } from "../sync-version.ts"
import type { SyncVersion } from "../sync-version.ts"

export type ClientView = { readonly name: string; readonly audienceName: string; readonly syncMode: SyncMode }

const audienceNameInKey = (audienceKey: string) => audienceKey.split(":")[0] ?? ""

export type RowsEdit<Row> = (audienceKey: string, rowPerId: ReadonlyMap<string, Row>) => ReadonlyMap<string, Row>

export type ConfirmedRows = {
  readonly encodedRowPerId: ReadonlyMap<string, unknown>
  readonly cursor: Option.Option<SyncVersion>
}

export type PendingMutation = {
  readonly mutationId: string
  readonly viewName: string
  readonly editRows: RowsEdit<unknown>
  readonly settlesAt: Option.Option<LatestVersions["versions"]>
}

export const TabState = Schema.Struct({
  watchedAudienceKeys: Schema.Array(Schema.String),
})

export type TabState = typeof TabState.Type

export const isSameTabState = Schema.toEquivalence(TabState)

export type ViewAudiencePair = { readonly viewName: string; readonly audienceKey: string }

export type ClientState = {
  readonly otherTabStates: ReadonlyMap<string, TabState>
  readonly confirmedRowsPerPairKey: HashMap.HashMap<ViewAudiencePair, ConfirmedRows>
  readonly pendingMutations: ReadonlyArray<PendingMutation>
  readonly watchedAudienceKeys: ReadonlyArray<string>
  readonly refusedAudienceKeys: ReadonlyArray<string>
}

export const emptyClientState: ClientState = {
  otherTabStates: new Map(),
  confirmedRowsPerPairKey: HashMap.empty(),
  pendingMutations: [],
  watchedAudienceKeys: [],
  refusedAudienceKeys: [],
}

export const emptyConfirmedRows: ConfirmedRows = { encodedRowPerId: new Map(), cursor: Option.none() }

export const viewAudiencePair = (input: ViewAudiencePair): ViewAudiencePair => ({
  viewName: input.viewName,
  audienceKey: input.audienceKey,
})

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
  readonly pendingMutation: PendingMutation
  readonly views: ReadonlyArray<ClientView>
}) => {
  const { state, pendingMutation, views } = input
  const { watchedAudienceKeys } = state

  return Option.match(pendingMutation.settlesAt, {
    onNone: () => false,
    onSome: (versions) =>
      versions.every(({ version, ...versionPair }) => {
        const pair = viewAudiencePair(versionPair)
        const confirmedRows = HashMap.get(state.confirmedRowsPerPairKey, pair)

        return (
          pair.viewName !== pendingMutation.viewName ||
          Option.isNone(confirmedRows) ||
          !isSyncedPair({ pair, watchedAudienceKeys, views }) ||
          Option.getOrElse(confirmedRows.value.cursor, () => firstSyncVersion) >= version
        )
      }),
  })
}

const withoutSettledMutations = (state: ClientState, views: ReadonlyArray<ClientView>): ClientState => ({
  ...state,
  pendingMutations: state.pendingMutations.filter((pendingMutation) => !isSettled({ state, pendingMutation, views })),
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
    LatestVersions: () => state,
  })

  return withoutSettledMutations(nextState, views)
}

export const stateAfterSend = (input: {
  readonly state: ClientState
  readonly mutationId: string
  readonly latestVersions: LatestVersions
  readonly views: ReadonlyArray<ClientView>
}): ClientState =>
  withoutSettledMutations(
    {
      ...input.state,
      pendingMutations: input.state.pendingMutations.map((pendingMutation) =>
        pendingMutation.mutationId === input.mutationId
          ? { ...pendingMutation, settlesAt: Option.some(input.latestVersions.versions) }
          : pendingMutation,
      ),
    },
    input.views,
  )

export const ownTabState = (state: ClientState): TabState => ({
  watchedAudienceKeys: state.watchedAudienceKeys.toSorted(),
})

export const watchedKeysInAllTabs = (state: ClientState) =>
  [
    ...new Set([
      ...state.watchedAudienceKeys,
      ...[...state.otherTabStates.values()].flatMap((tabState) => tabState.watchedAudienceKeys),
    ]),
  ].toSorted()

export const requestForState = (input: {
  readonly state: ClientState
  readonly watchedAudienceKeys: ReadonlyArray<string>
  readonly views: ReadonlyArray<ClientView>
}): SyncRequest => {
  const { state, watchedAudienceKeys, views } = input

  return {
    watchedAudienceKeys,
    cursors: HashMap.toEntries(state.confirmedRowsPerPairKey).flatMap(([pair, confirmedRows]) =>
      Option.match(confirmedRows.cursor, {
        onNone: () => [],
        onSome: (cursor) => (isSyncedPair({ pair, watchedAudienceKeys, views }) ? [{ ...pair, cursor }] : []),
      }),
    ),
  }
}
