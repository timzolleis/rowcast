import { Match, Option } from "effect"
import type { SyncMode } from "../audience.ts"
import type { SyncMessage, SyncRequest } from "../sync-message.ts"
import type { SyncVersion } from "../sync-version.ts"

export type ClientView = { readonly name: string; readonly audienceName: string; readonly syncMode: SyncMode }

const audienceNameInKey = (audienceKey: string) => audienceKey.split(":")[0] ?? ""

export type RowsEdit<Row> = (audienceKey: string, rowPerId: ReadonlyMap<string, Row>) => ReadonlyMap<string, Row>

export type ConfirmedRows = {
  readonly encodedRowPerId: ReadonlyMap<string, unknown>
  readonly cursor: Option.Option<SyncVersion>
}

export type PendingWrite = {
  readonly writeId: string
  readonly viewName: string
  readonly editRows: RowsEdit<unknown>
  readonly touchedPairKeys: Option.Option<ReadonlyArray<string>>
  readonly confirmedPairKeys: ReadonlyArray<string>
}

export type TabState = {
  readonly watchedAudienceKeys: ReadonlyArray<string>
  readonly unconfirmedWriteIds: ReadonlyArray<string>
}

export type ClientState = {
  readonly otherTabStates: ReadonlyMap<string, TabState>
  readonly confirmedRowsPerPairKey: ReadonlyMap<string, ConfirmedRows>
  readonly pendingWrites: ReadonlyArray<PendingWrite>
  readonly watchCountPerAudienceKey: ReadonlyMap<string, number>
  readonly refusedAudienceKeys: ReadonlyArray<string>
}

export const emptyClientState: ClientState = {
  otherTabStates: new Map(),
  confirmedRowsPerPairKey: new Map(),
  pendingWrites: [],
  watchCountPerAudienceKey: new Map(),
  refusedAudienceKeys: [],
}

export const emptyConfirmedRows: ConfirmedRows = { encodedRowPerId: new Map(), cursor: Option.none() }

const pairSeparator = "\u0000"

export const pairKey = (input: { readonly viewName: string; readonly audienceKey: string }) =>
  `${input.viewName}${pairSeparator}${input.audienceKey}`

const pairFromKey = (key: string) => {
  const [viewName = "", audienceKey = ""] = key.split(pairSeparator)

  return { viewName, audienceKey }
}

const isSyncedPair = (input: {
  readonly pair: { readonly viewName: string; readonly audienceKey: string }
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
  const watchedAudienceKeys = [...state.watchCountPerAudienceKey.keys()]

  return Option.match(pendingWrite.touchedPairKeys, {
    onNone: () => false,
    onSome: (touchedPairKeys) =>
      touchedPairKeys
        .filter(
          (touchedPairKey) =>
            pairFromKey(touchedPairKey).viewName === pendingWrite.viewName &&
            state.confirmedRowsPerPairKey.has(touchedPairKey) &&
            isSyncedPair({ pair: pairFromKey(touchedPairKey), watchedAudienceKeys, views }),
        )
        .every((touchedPairKey) => pendingWrite.confirmedPairKeys.includes(touchedPairKey)),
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

  const nextState = Match.value(input.message).pipe(
    Match.tagsExhaustive({
      RowsFrame: (rowsFrame) => {
        const framePairKey = pairKey(rowsFrame)
        const confirmedRows = state.confirmedRowsPerPairKey.get(framePairKey) ?? emptyConfirmedRows
        const encodedRowPerId = new Map(rowsFrame.resets ? [] : confirmedRows.encodedRowPerId)

        for (const { id, row } of rowsFrame.changed) encodedRowPerId.set(id, row)

        for (const removedId of rowsFrame.removedIds) encodedRowPerId.delete(removedId)

        return {
          ...state,
          confirmedRowsPerPairKey: new Map(state.confirmedRowsPerPairKey).set(framePairKey, {
            encodedRowPerId,
            cursor:
              rowsFrame.cursor > 0
                ? Option.some(rowsFrame.cursor)
                : rowsFrame.resets
                  ? Option.none()
                  : confirmedRows.cursor,
          }),
          pendingWrites: state.pendingWrites.map((pendingWrite) =>
            rowsFrame.confirmedWriteIds.includes(pendingWrite.writeId)
              ? { ...pendingWrite, confirmedPairKeys: [...pendingWrite.confirmedPairKeys, framePairKey] }
              : pendingWrite,
          ),
        }
      },
      AudienceDropped: (audienceDropped) => {
        const confirmedRowsPerPairKey = new Map(state.confirmedRowsPerPairKey)

        confirmedRowsPerPairKey.delete(pairKey(audienceDropped))

        return { ...state, confirmedRowsPerPairKey }
      },
      AudienceRefused: (audienceRefused) => ({
        ...state,
        refusedAudienceKeys: [...state.refusedAudienceKeys, audienceRefused.audienceKey],
      }),
      WritesFinished: (writesFinished) => ({
        ...state,
        pendingWrites: state.pendingWrites.map((pendingWrite) => {
          const finishedWrite = writesFinished.writes.find(({ writeId }) => writeId === pendingWrite.writeId)

          return finishedWrite === undefined
            ? pendingWrite
            : { ...pendingWrite, touchedPairKeys: Option.some(finishedWrite.changedViewAudiences.map(pairKey)) }
        }),
      }),
    }),
  )

  return withoutSettledWrites(nextState, views)
}

export const ownTabState = (state: ClientState): TabState => ({
  watchedAudienceKeys: [...state.watchCountPerAudienceKey.keys()].toSorted(),
  unconfirmedWriteIds: state.pendingWrites
    .filter((pendingWrite) => Option.isNone(pendingWrite.touchedPairKeys))
    .map((pendingWrite) => pendingWrite.writeId),
})

export const watchedKeysInAllTabs = (state: ClientState) =>
  [
    ...new Set([
      ...state.watchCountPerAudienceKey.keys(),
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
    unconfirmedWriteIds: [
      ...ownTabState(state).unconfirmedWriteIds,
      ...[...state.otherTabStates.values()].flatMap((tabState) => tabState.unconfirmedWriteIds),
    ],
    cursors: [...state.confirmedRowsPerPairKey.entries()].flatMap(([key, confirmedRows]) => {
      const pair = pairFromKey(key)

      return Option.match(confirmedRows.cursor, {
        onNone: () => [],
        onSome: (cursor) => (isSyncedPair({ pair, watchedAudienceKeys, views }) ? [{ ...pair, cursor }] : []),
      })
    }),
  }
}
