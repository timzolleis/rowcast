import { Context, Data, Effect, Fiber, Layer, Match, Option, Schema, Stream, SubscriptionRef } from "effect"
import { RpcClient } from "effect/rpc"
import type { Rpc, RpcClientError, RpcGroup } from "effect/rpc"
import type { AnyAudienceClass, AudienceClassValue, SyncMode } from "../audience.ts"
import { CurrentClientWrite } from "../current-client-write.ts"
import type { SyncMessage, SyncRequest } from "../sync-message.ts"
import type { SyncVersion } from "../sync-version.ts"
import type { SyncedView } from "../synced-view.ts"
import { layerRpcClient } from "../write-confirmation-middleware.ts"
import type { WriteConfirmationRpc } from "../write-confirmation-middleware.ts"

export class SyncRpcMissing extends Data.TaggedError("SyncRpcMissing")<{ readonly syncName: string }> {}

export class WatchRefused extends Data.TaggedError("WatchRefused")<{ readonly audienceKey: string }> {}

export type OptimisticRows<Row, Audience> = {
  readonly update: (id: string, updateRow: (viewRow: Row) => Row) => void
  readonly insert: (audience: Audience, viewRow: Row) => void
  readonly remove: (id: string) => void
}

type RowsEdit<Row> = (audienceKey: string, rowPerId: ReadonlyMap<string, Row>) => ReadonlyMap<string, Row>

type ConfirmedRows = {
  readonly encodedRowPerId: ReadonlyMap<string, unknown>
  readonly cursor: Option.Option<SyncVersion>
}

type PendingWrite = {
  readonly writeId: string
  readonly viewName: string
  readonly editRows: RowsEdit<unknown>
  readonly touchedPairKeys: Option.Option<ReadonlyArray<string>>
  readonly confirmedPairKeys: ReadonlyArray<string>
}

type ClientState = {
  readonly confirmedRowsPerPairKey: ReadonlyMap<string, ConfirmedRows>
  readonly pendingWrites: ReadonlyArray<PendingWrite>
  readonly watchCountPerAudienceKey: ReadonlyMap<string, number>
  readonly refusedAudienceKeys: ReadonlyArray<string>
}

const emptyClientState: ClientState = {
  confirmedRowsPerPairKey: new Map(),
  pendingWrites: [],
  watchCountPerAudienceKey: new Map(),
  refusedAudienceKeys: [],
}

const emptyConfirmedRows: ConfirmedRows = { encodedRowPerId: new Map(), cursor: Option.none() }

const pairSeparator = "\u0000"

const pairKey = (input: { readonly viewName: string; readonly audienceKey: string }) =>
  `${input.viewName}${pairSeparator}${input.audienceKey}`

const pairFromKey = (key: string) => {
  const [viewName = "", audienceKey = ""] = key.split(pairSeparator)

  return { viewName, audienceKey }
}

const isSettled = (state: ClientState, pendingWrite: PendingWrite) =>
  Option.match(pendingWrite.touchedPairKeys, {
    onNone: () => false,
    onSome: (touchedPairKeys) =>
      touchedPairKeys
        .filter(
          (touchedPairKey) =>
            pairFromKey(touchedPairKey).viewName === pendingWrite.viewName &&
            state.confirmedRowsPerPairKey.has(touchedPairKey),
        )
        .every((touchedPairKey) => pendingWrite.confirmedPairKeys.includes(touchedPairKey)),
  })

const withoutSettledWrites = (state: ClientState): ClientState => ({
  ...state,
  pendingWrites: state.pendingWrites.filter((pendingWrite) => !isSettled(state, pendingWrite)),
})

const stateAfterMessage = (state: ClientState, message: SyncMessage): ClientState =>
  Match.value(message).pipe(
    Match.tagsExhaustive({
      RowsFrame: (rowsFrame) => {
        const framePairKey = pairKey(rowsFrame)
        const confirmedRows = state.confirmedRowsPerPairKey.get(framePairKey) ?? emptyConfirmedRows
        const encodedRowPerId = new Map(rowsFrame.resets ? [] : confirmedRows.encodedRowPerId)

        for (const { id, row } of rowsFrame.changed) encodedRowPerId.set(id, row)

        for (const removedId of rowsFrame.removedIds) encodedRowPerId.delete(removedId)

        return withoutSettledWrites({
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
        })
      },
      AudienceDropped: (audienceDropped) => {
        const confirmedRowsPerPairKey = new Map(state.confirmedRowsPerPairKey)

        confirmedRowsPerPairKey.delete(pairKey(audienceDropped))

        return withoutSettledWrites({ ...state, confirmedRowsPerPairKey })
      },
      AudienceRefused: (audienceRefused) => ({
        ...state,
        refusedAudienceKeys: [...state.refusedAudienceKeys, audienceRefused.audienceKey],
      }),
      WritesFinished: (writesFinished) =>
        withoutSettledWrites({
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

export type ClientView = { readonly name: string; readonly audienceName: string; readonly syncMode: SyncMode }

const audienceNameInKey = (audienceKey: string) => audienceKey.split(":")[0] ?? ""

const requestForState = (input: {
  readonly clientId: string
  readonly state: ClientState
  readonly watchedAudienceKeys: ReadonlyArray<string>
  readonly views: ReadonlyArray<ClientView>
}): SyncRequest => {
  const { state, watchedAudienceKeys, views } = input

  const isHeld = (pair: { readonly viewName: string; readonly audienceKey: string }) =>
    views.some(
      (view) =>
        view.name === pair.viewName &&
        view.audienceName === audienceNameInKey(pair.audienceKey) &&
        (view.syncMode === "eager" || watchedAudienceKeys.includes(pair.audienceKey)),
    )

  return {
    clientId: input.clientId,
    watchedAudienceKeys,
    unconfirmedWriteIds: state.pendingWrites
      .filter((pendingWrite) => Option.isNone(pendingWrite.touchedPairKeys))
      .map((pendingWrite) => pendingWrite.writeId),
    cursors: [...state.confirmedRowsPerPairKey.entries()].flatMap(([key, confirmedRows]) => {
      const pair = pairFromKey(key)

      return Option.match(confirmedRows.cursor, {
        onNone: () => [],
        onSome: (cursor) => (isHeld(pair) ? [{ ...pair, cursor }] : []),
      })
    }),
  }
}

export interface SyncClientService {
  readonly clientId: string
  readonly watch: <Name extends string, Audience extends AnyAudienceClass, Row>(
    syncedView: SyncedView<Name, Audience, Row>,
    audience: AudienceClassValue<Audience>,
  ) => Stream.Stream<ReadonlyArray<Row>, WatchRefused>
  readonly action: <
    Name extends string,
    Audience extends AnyAudienceClass,
    Row,
    Input,
    Success,
    SendError,
    SendRequires,
  >(
    syncedView: SyncedView<Name, Audience, Row>,
    definition: {
      readonly optimistic: (input: Input, optimisticRows: OptimisticRows<Row, AudienceClassValue<Audience>>) => void
      readonly send: (input: Input) => Effect.Effect<Success, SendError, SendRequires>
    },
  ) => (input: Input) => Effect.Effect<Success, SendError, SendRequires>
}

const reconnectDelay = "1 second"

const openSyncClient = (input: {
  readonly clientId: string
  readonly views: ReadonlyArray<ClientView>
  readonly openStream: (request: SyncRequest) => Stream.Stream<SyncMessage>
}) =>
  Effect.gen(function* () {
    const { clientId, views, openStream } = input
    const stateRef = yield* SubscriptionRef.make(emptyClientState)
    const writeCountRef = yield* SubscriptionRef.make(0)

    const watchedKeys = (state: ClientState) => [...state.watchCountPerAudienceKey.keys()].toSorted()

    const runConnection = (watchedAudienceKeys: ReadonlyArray<string>) =>
      Effect.forever(
        Effect.gen(function* () {
          const state = yield* SubscriptionRef.get(stateRef)

          yield* Stream.runForEach(
            openStream(requestForState({ clientId, state, watchedAudienceKeys, views })),
            (message) => SubscriptionRef.update(stateRef, (current) => stateAfterMessage(current, message)),
          )

          yield* Effect.sleep(reconnectDelay)
        }),
      )

    const superviseConnection = Effect.forever(
      Effect.gen(function* () {
        const connectedKeys = watchedKeys(yield* SubscriptionRef.get(stateRef))
        const connectionFiber = yield* Effect.forkChild(runConnection(connectedKeys))

        yield* SubscriptionRef.changes(stateRef).pipe(
          Stream.filter((state) => watchedKeys(state).some((watchedKey) => !connectedKeys.includes(watchedKey))),
          Stream.runHead,
        )

        yield* Fiber.interrupt(connectionFiber)
      }),
    )

    yield* Effect.forkScoped(superviseConnection)

    const changeWatchCount = (audienceKey: string, countChange: number) =>
      SubscriptionRef.update(stateRef, (state) => {
        const watchCountPerAudienceKey = new Map(state.watchCountPerAudienceKey)
        const watchCount = (watchCountPerAudienceKey.get(audienceKey) ?? 0) + countChange

        if (watchCount > 0) watchCountPerAudienceKey.set(audienceKey, watchCount)
        else watchCountPerAudienceKey.delete(audienceKey)

        return {
          ...state,
          watchCountPerAudienceKey,
          refusedAudienceKeys: state.refusedAudienceKeys.filter((refusedKey) => refusedKey !== audienceKey),
        }
      })

    const service: SyncClientService = {
      clientId,
      watch: <Name extends string, Audience extends AnyAudienceClass, Row>(
        syncedView: SyncedView<Name, Audience, Row>,
        audience: AudienceClassValue<Audience>,
      ) => {
        const watchedPairKey = pairKey({ viewName: syncedView.name, audienceKey: audience.key })
        const decodeRow = Schema.decodeUnknownEffect(syncedView.row)
        const isViewRow = Schema.is(syncedView.row)

        const rowsInState = (state: ClientState) =>
          Effect.gen(function* () {
            if (state.refusedAudienceKeys.includes(audience.key)) {
              return yield* new WatchRefused({ audienceKey: audience.key })
            }

            const confirmedRows = state.confirmedRowsPerPairKey.get(watchedPairKey) ?? emptyConfirmedRows

            const confirmedRowPerId = new Map(
              yield* Effect.forEach([...confirmedRows.encodedRowPerId.entries()], ([id, encodedRow]) =>
                Effect.map(Effect.orDie(decodeRow(encodedRow)), (viewRow) => [id, viewRow] as const),
              ),
            )

            const editedRowPerId = state.pendingWrites
              .filter((pendingWrite) => pendingWrite.viewName === syncedView.name)
              .reduce<ReadonlyMap<string, unknown>>(
                (currentRowPerId, pendingWrite) => pendingWrite.editRows(audience.key, currentRowPerId),
                confirmedRowPerId,
              )

            const rowPerId = [...editedRowPerId.entries()].flatMap(([id, viewRow]) =>
              isViewRow(viewRow) ? [[id, viewRow] as const] : [],
            )

            return rowPerId
              .toSorted(([firstId], [secondId]) => firstId.localeCompare(secondId))
              .map(([, viewRow]) => viewRow)
          })

        const rowStates = SubscriptionRef.changes(stateRef).pipe(
          Stream.changesWith(
            (first, second) =>
              first.confirmedRowsPerPairKey.get(watchedPairKey) ===
                second.confirmedRowsPerPairKey.get(watchedPairKey) &&
              first.pendingWrites === second.pendingWrites &&
              first.refusedAudienceKeys === second.refusedAudienceKeys,
          ),
          Stream.mapEffect(rowsInState),
        )

        if (syncedView.audience.syncMode === "eager") return rowStates

        return Stream.unwrap(
          Effect.as(
            Effect.acquireRelease(changeWatchCount(audience.key, 1), () => changeWatchCount(audience.key, -1)),
            rowStates,
          ),
        )
      },
      action:
        <Name extends string, Audience extends AnyAudienceClass, Row, Input, Success, SendError, SendRequires>(
          syncedView: SyncedView<Name, Audience, Row>,
          definition: {
            readonly optimistic: (
              input: Input,
              optimisticRows: OptimisticRows<Row, AudienceClassValue<Audience>>,
            ) => void
            readonly send: (input: Input) => Effect.Effect<Success, SendError, SendRequires>
          },
        ) =>
        (input: Input) =>
          Effect.gen(function* () {
            const writeCount = yield* SubscriptionRef.updateAndGet(writeCountRef, (count) => count + 1)
            const writeId = `${clientId}:${writeCount}`
            const rowEdits: Array<RowsEdit<Row>> = []

            definition.optimistic(input, {
              update: (id, updateRow) =>
                rowEdits.push((audienceKey, rowPerId) => {
                  const viewRow = rowPerId.get(id)

                  return viewRow === undefined ? rowPerId : new Map(rowPerId).set(id, updateRow(viewRow))
                }),
              insert: (audience, viewRow) =>
                rowEdits.push((audienceKey, rowPerId) =>
                  audienceKey === audience.key ? new Map(rowPerId).set(syncedView.id(viewRow), viewRow) : rowPerId,
                ),
              remove: (id) =>
                rowEdits.push((audienceKey, rowPerId) => {
                  const remainingRowPerId = new Map(rowPerId)

                  remainingRowPerId.delete(id)

                  return remainingRowPerId
                }),
            })

            const isViewRow = Schema.is(syncedView.row)

            const editRows: RowsEdit<unknown> = (audienceKey, rowPerId) => {
              const viewRowPerId: ReadonlyMap<string, Row> = new Map(
                [...rowPerId.entries()].flatMap(([id, viewRow]) =>
                  isViewRow(viewRow) ? [[id, viewRow] as const] : [],
                ),
              )

              return rowEdits.reduce(
                (editedRowPerId, editRowsOnce) => editRowsOnce(audienceKey, editedRowPerId),
                viewRowPerId,
              )
            }

            const pendingWrite: PendingWrite = {
              writeId,
              viewName: syncedView.name,
              editRows,
              touchedPairKeys: Option.none(),
              confirmedPairKeys: [],
            }

            yield* SubscriptionRef.update(stateRef, (state) => ({
              ...state,
              pendingWrites: [...state.pendingWrites, pendingWrite],
            }))

            return yield* definition.send(input).pipe(
              Effect.provideService(CurrentClientWrite, Option.some({ clientId, writeId })),
              Effect.tapError(() =>
                SubscriptionRef.update(stateRef, (state) => ({
                  ...state,
                  pendingWrites: state.pendingWrites.filter((current) => current.writeId !== writeId),
                })),
              ),
            )
          }),
    }

    return service
  })

type RpcTagsWithoutWriteConfirmation<Rpcs> = Rpcs extends Rpc.Any
  ? [WriteConfirmationRpc] extends [Rpc.Middleware<Rpcs>]
    ? never
    : Rpc.Tag<Rpcs>
  : never

export type SyncRpcGroupCheck<Rpcs extends Rpc.Any, SyncName extends string> = [
  RpcTagsWithoutWriteConfirmation<Rpcs>,
] extends [never]
  ? [SyncName] extends [Rpc.Tag<Rpcs>]
    ? unknown
    : { readonly "This group has no sync RPC. Add it with": `RpcGroup.make(..., ${SyncName}.rpc)` }
  : {
      readonly "Add .middleware(WriteConfirmationMiddleware.Rpc) to this group. These RPCs lack it": RpcTagsWithoutWriteConfirmation<Rpcs>
    }

const Service =
  <Self>() =>
  <const Id extends string, const SyncName extends string>(
    id: Id,
    definition: { readonly sync: { readonly name: SyncName; readonly views: ReadonlyArray<ClientView> } },
  ) => {
    const clientService = Context.Service<Self, SyncClientService>()(id)

    const hasSyncRpc = <Client extends {}>(
      rpcClient: Client,
    ): rpcClient is Client &
      Record<SyncName, (request: SyncRequest) => Stream.Stream<SyncMessage, RpcClientError.RpcClientError>> =>
      definition.sync.name in rpcClient

    const layer = <StreamError, StreamRequires>(
      openStream: (request: SyncRequest) => Stream.Stream<SyncMessage, StreamError, StreamRequires>,
    ): Layer.Layer<Self, never, StreamRequires> =>
      Layer.effect(
        clientService,
        Effect.gen(function* () {
          const context = yield* Effect.context<StreamRequires>()

          return yield* openSyncClient({
            clientId: crypto.randomUUID(),
            views: definition.sync.views,
            openStream: (request) =>
              openStream(request).pipe(
                Stream.provideContext(context),
                Stream.catchCause(() => Stream.empty),
              ),
          })
        }),
      )

    return Object.assign(clientService, {
      layer,
      layerRpc: <Rpcs extends Rpc.Any>(group: RpcGroup.RpcGroup<Rpcs> & SyncRpcGroupCheck<Rpcs, SyncName>) =>
        Layer.unwrap(
          Effect.gen(function* () {
            const rpcClient = yield* RpcClient.make(group)

            if (!hasSyncRpc(rpcClient)) return yield* Effect.die(new SyncRpcMissing({ syncName: definition.sync.name }))

            return layer((request) => rpcClient[definition.sync.name](request))
          }),
        ).pipe(Layer.provide(layerRpcClient)),
    })
  }

export const SyncClient = { Service }
