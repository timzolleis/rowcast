import {
  Context,
  Data,
  Duration,
  Effect,
  Fiber,
  HashMap,
  Layer,
  Option,
  Predicate,
  RcMap,
  Ref,
  Schedule,
  Schema,
  Semaphore,
  Stream,
  SubscriptionRef,
} from "effect"
import { SecureRandom } from "effect/crypto"
import { HttpApiClient } from "effect/http-api"
import type { HttpApi, HttpApiEndpoint, HttpApiGroup } from "effect/http-api"
import { RpcClient } from "effect/rpc"
import type { Rpc, RpcClientError, RpcGroup } from "effect/rpc"
import type { AnyAudienceClass, AudienceClassValue } from "../audience.ts"
import { CurrentMutation, OnMutationSent } from "../current-mutation.ts"
import { RowsFrame, SyncMessage } from "../sync-message.ts"
import type { SyncRequest } from "../sync-message.ts"
import type { MutationHttpApi } from "../mutation-middleware.ts"
import type { SyncEndpoint } from "../rowcast.ts"
import type { HttpMethod } from "effect/http"
import type { SyncedView } from "../synced-view.ts"
import {
  emptyClientState,
  emptyConfirmedRows,
  isSameTabState,
  ownTabState,
  viewAudiencePair,
  requestForState,
  stateAfterMessage,
  watchedKeysInAllTabs,
} from "./client-state.ts"
import type { ClientState, ClientView, PendingMutation, RowsEdit } from "./client-state.ts"
import { SyncLeader } from "./sync-leader.ts"
import { SyncRowStore } from "./sync-row-store.ts"
import { FrameStored, LeaderStarted, MessageRelayed, TabMessage, TabStateChanged } from "./tab-message.ts"
import { layerHttpApiClient, layerRpcClient } from "../mutation-middleware.ts"

export class SyncRpcMissing extends Data.TaggedError("SyncRpcMissing")<{ readonly syncName: string }> {}

export class SyncEndpointMissing extends Data.TaggedError("SyncEndpointMissing")<{ readonly syncName: string }> {}

export class SyncRowStoreNotShared extends Data.TaggedError("SyncRowStoreNotShared")<{ readonly fix: string }> {}

export class WatchRefused extends Schema.TaggedError<WatchRefused>()("WatchRefused", {
  audienceKey: Schema.String,
}) {}

export type WatchedRowsChange<Row> = {
  readonly resets: boolean
  readonly upsertedRows: ReadonlyArray<Row>
  readonly removedIds: ReadonlyArray<string>
}

const rowsChangeBetween = <Row>(input: {
  readonly previousRowPerId: Option.Option<ReadonlyMap<string, Row>>
  readonly rowPerId: ReadonlyMap<string, Row>
  readonly isSameRow: (previousRow: Row, viewRow: Row) => boolean
}): WatchedRowsChange<Row> =>
  Option.match(input.previousRowPerId, {
    onNone: () => ({ resets: true, upsertedRows: [...input.rowPerId.values()], removedIds: [] }),
    onSome: (previousRowPerId) => ({
      resets: false,
      upsertedRows: [...input.rowPerId.entries()].flatMap(([id, viewRow]) => {
        const previousRow = previousRowPerId.get(id)

        return previousRow !== undefined && input.isSameRow(previousRow, viewRow) ? [] : [viewRow]
      }),
      removedIds: [...previousRowPerId.keys()].filter((id) => !input.rowPerId.has(id)),
    }),
  })

const hasRowsChange = <Row>(rowsChange: WatchedRowsChange<Row>) =>
  rowsChange.resets || rowsChange.upsertedRows.length > 0 || rowsChange.removedIds.length > 0

export type OptimisticRows<Row, Audience> = {
  readonly update: (id: string, updateRow: (viewRow: Row) => Row) => void
  readonly insert: (audience: Audience, viewRow: Row) => void
  readonly remove: (id: string) => void
}

export interface SyncClientService {
  readonly clientId: string
  readonly watch: <Name extends string, Audience extends AnyAudienceClass, Row>(
    syncedView: SyncedView<Name, Audience, Row>,
    audience: AudienceClassValue<Audience>,
  ) => Stream.Stream<ReadonlyArray<Row>, WatchRefused>
  readonly watchChanges: <Name extends string, Audience extends AnyAudienceClass, Row>(
    syncedView: SyncedView<Name, Audience, Row>,
    audience: AudienceClassValue<Audience>,
  ) => Stream.Stream<WatchedRowsChange<Row>, WatchRefused>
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

const reconnectSchedule = Schedule.jittered(
  Schedule.min([Schedule.exponential(reconnectDelay), Schedule.spaced("30 seconds")]),
)

const shortestWorkingStream = Duration.seconds(10)

class SyncStreamEndedEarly extends Data.TaggedError("SyncStreamEndedEarly")<{}> {}

const openSyncClient = (input: {
  readonly views: ReadonlyArray<ClientView>
  readonly openStream: (request: SyncRequest) => Stream.Stream<SyncMessage>
  readonly sendsThroughMiddleware: boolean
}) =>
  Effect.gen(function* () {
    const { views, openStream, sendsThroughMiddleware } = input
    const syncRowStore = yield* SyncRowStore

    const syncLeader = yield* SyncLeader
    const clientScope = yield* Effect.scope

    if (syncLeader.sharesStream && !syncRowStore.isSharedBetweenTabs) {
      return yield* Effect.die(
        new SyncRowStoreNotShared({
          fix: "SyncLeader.layerBrowser needs a row store all tabs share: use layerIndexedDbSyncRowStore with the same name.",
        }),
      )
    }

    const connectedKeysRef = yield* Ref.make<ReadonlyArray<string>>([])
    const clientId = yield* syncRowStore.claimClientId(SecureRandom.uuidV4Unsafe())

    const confirmedRowsInStore = Effect.map(syncRowStore.loadViewAudiences, (storedViewAudiences) =>
      HashMap.fromIterable(
        storedViewAudiences.map(
          (stored) =>
            [
              viewAudiencePair(stored),
              { encodedRowPerId: new Map(stored.syncedRows.map(({ id, row }) => [id, row])), cursor: stored.cursor },
            ] as const,
        ),
      ),
    )

    const stateRef = yield* SubscriptionRef.make<ClientState>({
      ...emptyClientState,
      confirmedRowsPerPairKey: yield* confirmedRowsInStore,
    })

    const storeAndStateLock = yield* Semaphore.make(1)

    const withStoreAndStateInStep = <Success, Failure, Requires>(change: Effect.Effect<Success, Failure, Requires>) =>
      Effect.uninterruptible(Semaphore.withPermit(storeAndStateLock, change))

    const applyMessage = (message: SyncMessage) =>
      Effect.gen(function* () {
        const nextState = stateAfterMessage({ state: yield* SubscriptionRef.get(stateRef), message, views })

        yield* SyncMessage.match(message, {
          RowsFrame: (rowsFrame) =>
            syncRowStore.saveRowsChange({
              viewName: rowsFrame.viewName,
              audienceKey: rowsFrame.audienceKey,
              cursor: Option.flatMap(
                HashMap.get(nextState.confirmedRowsPerPairKey, viewAudiencePair(rowsFrame)),
                (confirmedRows) => confirmedRows.cursor,
              ),
              resets: rowsFrame.resets,
              changed: rowsFrame.changed,
              removedIds: rowsFrame.removedIds,
            }),
          AudienceDropped: (audienceDropped) => syncRowStore.deleteViewAudience(audienceDropped),
          AudienceRefused: (audienceRefused) =>
            Ref.update(connectedKeysRef, (connectedKeys) =>
              connectedKeys.filter((connectedKey) => connectedKey !== audienceRefused.audienceKey),
            ),
          MutationsApplied: () => Effect.void,
        })

        yield* SubscriptionRef.update(stateRef, (state) => stateAfterMessage({ state, message, views }))

        yield* syncLeader.post(
          SyncMessage.matchOrElse(
            message,
            {
              RowsFrame: (rowsFrame): TabMessage =>
                FrameStored.make({
                  viewName: rowsFrame.viewName,
                  audienceKey: rowsFrame.audienceKey,
                  cursor: rowsFrame.cursor,
                  resets: rowsFrame.resets,
                  changedIds: rowsFrame.changed.map(({ id }) => id),
                  removedIds: rowsFrame.removedIds,
                  settledMutationIds: rowsFrame.settledMutationIds,
                }),
            },
            (relayedMessage): TabMessage => MessageRelayed.make({ message: relayedMessage }),
          ),
        )
      })

    const forgetTabWhenClosed = (tabId: string) =>
      Effect.andThen(
        syncLeader.awaitTabClosed(tabId),
        SubscriptionRef.update(stateRef, (state) => {
          const otherTabStates = new Map(state.otherTabStates)

          otherTabStates.delete(tabId)

          return { ...state, otherTabStates }
        }),
      )

    const postOwnTabState = Effect.flatMap(SubscriptionRef.get(stateRef), (state) =>
      syncLeader.post(TabStateChanged.make({ tabId: syncLeader.tabId, ...ownTabState(state) })),
    )

    const applyTabMessage = (tabMessage: TabMessage) =>
      TabMessage.match(tabMessage, {
        FrameStored: (frameStored) =>
          Effect.gen(function* () {
            const storedRows = yield* syncRowStore.loadRows({
              viewName: frameStored.viewName,
              audienceKey: frameStored.audienceKey,
              ids: frameStored.changedIds,
            })

            const message = RowsFrame.make({
              viewName: frameStored.viewName,
              audienceKey: frameStored.audienceKey,
              cursor: frameStored.cursor,
              resets: frameStored.resets,
              changed: storedRows,
              removedIds: frameStored.removedIds,
              settledMutationIds: frameStored.settledMutationIds,
            })

            yield* SubscriptionRef.update(stateRef, (state) => stateAfterMessage({ state, message, views }))
          }),
        MessageRelayed: ({ message }) =>
          SubscriptionRef.update(stateRef, (state) => stateAfterMessage({ state, message, views })),
        TabStateChanged: (tabStateChanged) =>
          Effect.gen(function* () {
            const stateBefore = yield* SubscriptionRef.get(stateRef)
            const isKnownTab = stateBefore.otherTabStates.has(tabStateChanged.tabId)
            const keysWatchedBefore = stateBefore.otherTabStates.get(tabStateChanged.tabId)?.watchedAudienceKeys ?? []

            const refusedKeysWatchedAgain = tabStateChanged.watchedAudienceKeys.filter(
              (watchedKey) =>
                !keysWatchedBefore.includes(watchedKey) && stateBefore.refusedAudienceKeys.includes(watchedKey),
            )

            yield* SubscriptionRef.update(stateRef, (state) => ({
              ...state,
              refusedAudienceKeys: state.refusedAudienceKeys.filter(
                (refusedKey) => !refusedKeysWatchedAgain.includes(refusedKey),
              ),
              otherTabStates: new Map(state.otherTabStates).set(tabStateChanged.tabId, {
                watchedAudienceKeys: tabStateChanged.watchedAudienceKeys,
                unsettledMutationIds: tabStateChanged.unsettledMutationIds,
              }),
            }))

            if (!isKnownTab) yield* Effect.forkIn(forgetTabWhenClosed(tabStateChanged.tabId), clientScope)
          }),
        LeaderStarted: () => postOwnTabState,
      })

    yield* Effect.forkScoped(
      Stream.runForEach(syncLeader.tabMessages, (tabMessage) =>
        withStoreAndStateInStep(applyTabMessage(tabMessage)).pipe(
          Effect.catchCause((cause) => Effect.logWarning("rowcast: a message from another tab failed", cause)),
        ),
      ),
    )

    yield* Effect.forkScoped(
      Effect.forever(
        Effect.andThen(
          syncLeader.awaitPageReactivated,
          withStoreAndStateInStep(
            Effect.flatMap(confirmedRowsInStore, (confirmedRowsPerPairKey) =>
              SubscriptionRef.update(stateRef, (state) => ({ ...state, confirmedRowsPerPairKey })),
            ),
          ),
        ),
      ),
    )

    yield* Effect.forkScoped(
      SubscriptionRef.changes(stateRef).pipe(
        Stream.map(ownTabState),
        Stream.changesWith(isSameTabState),
        Stream.runForEach(() => postOwnTabState),
      ),
    )

    const watchedKeys = watchedKeysInAllTabs

    const connectUntilStreamEnds = Effect.gen(function* () {
      const state = yield* SubscriptionRef.get(stateRef)
      const watchedAudienceKeys = watchedKeys(state)

      yield* Ref.set(connectedKeysRef, watchedAudienceKeys)

      const [streamDuration, appliedMessageCount] = yield* openStream(
        requestForState({ clientId, state, watchedAudienceKeys, views }),
      ).pipe(
        Stream.mapEffect((message) => withStoreAndStateInStep(applyMessage(message))),
        Stream.runCount,
        Effect.catchCause((cause) => Effect.as(Effect.logWarning("rowcast: the sync stream ended", cause), 0)),
        Effect.timed,
      )

      const endedEarly = appliedMessageCount === 0 && Duration.isLessThan(streamDuration, shortestWorkingStream)

      if (endedEarly) return yield* new SyncStreamEndedEarly()
    })

    const runConnection = Effect.forever(
      Effect.andThen(Effect.retry(connectUntilStreamEnds, reconnectSchedule), Effect.sleep(reconnectDelay)),
    )

    const hasUnconnectedKey = (state: ClientState) =>
      Effect.map(Ref.get(connectedKeysRef), (connectedKeys) =>
        watchedKeys(state).some(
          (watchedKey) => !connectedKeys.includes(watchedKey) && !state.refusedAudienceKeys.includes(watchedKey),
        ),
      )

    const superviseConnection = Effect.forever(
      Effect.gen(function* () {
        yield* Ref.set(connectedKeysRef, watchedKeys(yield* SubscriptionRef.get(stateRef)))

        const connectionFiber = yield* Effect.forkChild(runConnection)

        yield* SubscriptionRef.changes(stateRef).pipe(Stream.filterEffect(hasUnconnectedKey), Stream.runHead)
        yield* Fiber.interrupt(connectionFiber)
      }),
    )

    yield* Effect.forkScoped(
      syncLeader.lead(Effect.andThen(syncLeader.post(LeaderStarted.make({})), superviseConnection)),
    )

    const setWatched = (audienceKey: string, isWatched: boolean) =>
      SubscriptionRef.update(stateRef, (state) => {
        const otherWatchedKeys = state.watchedAudienceKeys.filter((watchedKey) => watchedKey !== audienceKey)

        return {
          ...state,
          watchedAudienceKeys: isWatched ? [...otherWatchedKeys, audienceKey] : otherWatchedKeys,
          refusedAudienceKeys: state.refusedAudienceKeys.filter((refusedKey) => refusedKey !== audienceKey),
        }
      })

    const watchedAudiences = yield* RcMap.make({
      lookup: (audienceKey: string) =>
        Effect.acquireRelease(setWatched(audienceKey, true), () => setWatched(audienceKey, false)),
    })

    const watchRowPerId = <Name extends string, Audience extends AnyAudienceClass, Row>(
      syncedView: SyncedView<Name, Audience, Row>,
      audience: AudienceClassValue<Audience>,
    ): Stream.Stream<ReadonlyMap<string, Row>, WatchRefused> => {
      const watchedPairKey = viewAudiencePair({ viewName: syncedView.name, audienceKey: audience.key })
      const decodeRow = Schema.decodeUnknownEffect(Schema.toCodecJson(syncedView.row))
      const isViewRow = Schema.is(syncedView.row)
      const decodedRowPerEncodedRow = new WeakMap<object, Row>()

      const rowsInState = (state: ClientState) =>
        Effect.gen(function* () {
          if (state.refusedAudienceKeys.includes(audience.key)) {
            return yield* new WatchRefused({ audienceKey: audience.key })
          }

          const confirmedRows = Option.getOrElse(
            HashMap.get(state.confirmedRowsPerPairKey, watchedPairKey),
            () => emptyConfirmedRows,
          )

          const confirmedRowPerId = new Map(
            yield* Effect.forEach([...confirmedRows.encodedRowPerId.entries()], ([id, encodedRow]) => {
              const decodedRow = Predicate.isObjectKeyword(encodedRow)
                ? decodedRowPerEncodedRow.get(encodedRow)
                : undefined

              if (decodedRow !== undefined) return Effect.succeed([id, decodedRow] as const)

              return Effect.map(Effect.orDie(decodeRow(encodedRow)), (viewRow) => {
                if (Predicate.isObjectKeyword(encodedRow)) decodedRowPerEncodedRow.set(encodedRow, viewRow)

                return [id, viewRow] as const
              })
            }),
          )

          const editedRowPerId = state.pendingMutations
            .filter((pendingMutation) => pendingMutation.viewName === syncedView.name)
            .reduce<ReadonlyMap<string, unknown>>(
              (currentRowPerId, pendingMutation) => pendingMutation.editRows(audience.key, currentRowPerId),
              confirmedRowPerId,
            )

          return new Map(
            [...editedRowPerId.entries()]
              .flatMap(([id, viewRow]) => (isViewRow(viewRow) ? [[id, viewRow] as const] : []))
              .toSorted(([firstId], [secondId]) => firstId.localeCompare(secondId)),
          )
        })

      const rowStates = SubscriptionRef.changes(stateRef).pipe(
        Stream.filter(
          (state) =>
            HashMap.has(state.confirmedRowsPerPairKey, watchedPairKey) ||
            state.refusedAudienceKeys.includes(audience.key),
        ),
        Stream.changesWith(
          (first, second) =>
            Option.getOrUndefined(HashMap.get(first.confirmedRowsPerPairKey, watchedPairKey)) ===
              Option.getOrUndefined(HashMap.get(second.confirmedRowsPerPairKey, watchedPairKey)) &&
            first.pendingMutations === second.pendingMutations &&
            first.refusedAudienceKeys === second.refusedAudienceKeys,
        ),
        Stream.mapEffect(rowsInState),
      )

      if (syncedView.audience.syncMode === "eager") return rowStates

      return Stream.unwrap(Effect.as(RcMap.get(watchedAudiences, audience.key), rowStates))
    }

    const service: SyncClientService = {
      clientId,
      watch: (syncedView, audience) =>
        Stream.map(watchRowPerId(syncedView, audience), (rowPerId) => [...rowPerId.values()]),
      watchChanges: <Name extends string, Audience extends AnyAudienceClass, Row>(
        syncedView: SyncedView<Name, Audience, Row>,
        audience: AudienceClassValue<Audience>,
      ) => {
        const isSameRow = Schema.toEquivalence(syncedView.row)

        return watchRowPerId(syncedView, audience).pipe(
          Stream.mapAccum(
            () => Option.none<ReadonlyMap<string, Row>>(),
            (previousRowPerId, rowPerId) => {
              const rowsChange = rowsChangeBetween({ previousRowPerId, rowPerId, isSameRow })

              return [Option.some(rowPerId), hasRowsChange(rowsChange) ? [rowsChange] : []] as const
            },
          ),
        )
      },
      action: <Name extends string, Audience extends AnyAudienceClass, Row, Input, Success, SendError, SendRequires>(
        syncedView: SyncedView<Name, Audience, Row>,
        definition: {
          readonly optimistic: (input: Input, optimisticRows: OptimisticRows<Row, AudienceClassValue<Audience>>) => void
          readonly send: (input: Input) => Effect.Effect<Success, SendError, SendRequires>
        },
      ) =>
        Effect.fn("SyncClient.action", { attributes: { "rowcast.view": syncedView.name } })(function* (
          actionInput: Input,
        ) {
          const mutationId = yield* Effect.sync(() => SecureRandom.uuidV4Unsafe())
          const rowEdits: Array<RowsEdit<Row>> = []

          definition.optimistic(actionInput, {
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
              [...rowPerId.entries()].flatMap(([id, viewRow]) => (isViewRow(viewRow) ? [[id, viewRow] as const] : [])),
            )

            return rowEdits.reduce(
              (editedRowPerId, editRowsOnce) => editRowsOnce(audienceKey, editedRowPerId),
              viewRowPerId,
            )
          }

          const pendingMutation: PendingMutation = {
            mutationId,
            viewName: syncedView.name,
            editRows,
            touchedPairKeys: Option.none(),
            confirmedPairKeys: [],
          }

          yield* SubscriptionRef.update(stateRef, (state) => ({
            ...state,
            pendingMutations: [...state.pendingMutations, pendingMutation],
          }))

          const dropPendingMutation = SubscriptionRef.update(stateRef, (state) => ({
            ...state,
            pendingMutations: state.pendingMutations.filter((current) => current.mutationId !== mutationId),
          }))

          const isSentRef = yield* Ref.make(!sendsThroughMiddleware)

          const dropWhenNeverSent = Effect.gen(function* () {
            if (yield* Ref.get(isSentRef)) return

            yield* Effect.logError(
              `rowcast: an action on "${syncedView.name}" sent no request through MutationMiddleware, so the server cannot settle it and its optimistic row was dropped. Add MutationMiddleware to the RPC or endpoint it sends.`,
            )

            yield* dropPendingMutation
          })

          return yield* definition.send(actionInput).pipe(
            Effect.provideService(CurrentMutation, Option.some({ clientId, mutationId })),
            Effect.provideService(OnMutationSent, Ref.set(isSentRef, true)),
            Effect.onError(() => dropPendingMutation),
            Effect.tap(() => dropWhenNeverSent),
          )
        }),
    }

    return service
  })

export type SyncRpcGroupCheck<Rpcs extends Rpc.Any, SyncName extends string> = [SyncName] extends [Rpc.Tag<Rpcs>]
  ? unknown
  : { readonly "This group has no sync RPC. Add it with": `RpcGroup.make(..., ${SyncName}.rpc)` }

type WriteNamesWithoutMutationMiddleware<Endpoints> =
  Endpoints extends Pick<SyncEndpoint, "~Success">
    ? never
    : Endpoints extends HttpApiEndpoint.Constraint & { readonly method: HttpMethod.HttpMethod.WithBody }
      ? [MutationHttpApi] extends [HttpApiEndpoint.Middleware<Endpoints>]
        ? never
        : HttpApiEndpoint.Identifier<Endpoints>
      : never

export type SyncHttpApiCheck<Groups extends HttpApiGroup.Constraint, SyncName extends string> = [SyncName] extends [
  HttpApiEndpoint.Identifier<HttpApiGroup.Endpoints<Groups>>,
]
  ? [WriteNamesWithoutMutationMiddleware<HttpApiGroup.Endpoints<Groups>>] extends [never]
    ? unknown
    : {
        readonly "Add .middleware(MutationMiddleware.HttpApi) after these endpoints. They can write and lack it": WriteNamesWithoutMutationMiddleware<
          HttpApiGroup.Endpoints<Groups>
        >
      }
  : { readonly "This API has no sync endpoint. Add it to a group with": `.add(${SyncName}.endpoint(path))` }

const methodsPerGroup = <ApiClient>(apiClient: ApiClient): ReadonlyArray<unknown> =>
  Predicate.isObjectKeyword(apiClient) ? Object.values(apiClient) : []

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

    const hasSyncEndpoint = <Methods>(
      methods: Methods,
    ): methods is Methods &
      Record<
        SyncName,
        (request: { readonly payload: SyncRequest }) => Effect.Effect<Stream.Stream<SyncMessage, unknown>, unknown>
      > => Predicate.hasProperty(methods, definition.sync.name)

    const clientLayer = <StreamError, StreamRequires>(
      openStream: (request: SyncRequest) => Stream.Stream<SyncMessage, StreamError, StreamRequires>,
      options: { readonly sendsThroughMiddleware: boolean },
    ): Layer.Layer<Self, never, StreamRequires | SyncRowStore> =>
      Layer.effect(
        clientService,
        Effect.gen(function* () {
          const context = yield* Effect.context<StreamRequires>()

          return yield* openSyncClient({
            ...options,
            views: definition.sync.views,
            openStream: (request) =>
              openStream(request).pipe(
                Stream.provideContext(context),
                Stream.catchCause((cause) =>
                  Stream.fromEffectDrain(Effect.logWarning("rowcast: the sync stream failed", cause)),
                ),
              ),
          })
        }),
      )

    return Object.assign(clientService, {
      layer: <StreamError, StreamRequires>(
        openStream: (request: SyncRequest) => Stream.Stream<SyncMessage, StreamError, StreamRequires>,
      ) => clientLayer(openStream, { sendsThroughMiddleware: false }),
      layerRpc: <Rpcs extends Rpc.Any>(group: RpcGroup.RpcGroup<Rpcs> & SyncRpcGroupCheck<Rpcs, SyncName>) =>
        Layer.unwrap(
          Effect.gen(function* () {
            const rpcClient = yield* RpcClient.make(group)

            if (!hasSyncRpc(rpcClient)) return yield* Effect.die(new SyncRpcMissing({ syncName: definition.sync.name }))

            return clientLayer((request) => rpcClient[definition.sync.name](request), { sendsThroughMiddleware: true })
          }),
        ).pipe(Layer.provide(layerRpcClient)),
      layerHttpApi: <ApiId extends string, Groups extends HttpApiGroup.Constraint>(
        api: HttpApi.HttpApi<ApiId, Groups> & SyncHttpApiCheck<Groups, SyncName>,
        options?: { readonly baseUrl?: URL | string | undefined },
      ) =>
        Layer.unwrap(
          Effect.gen(function* () {
            const apiClient = yield* HttpApiClient.make(api, options)
            const syncMethods = [apiClient, ...methodsPerGroup(apiClient)].find(hasSyncEndpoint)

            if (syncMethods === undefined) {
              return yield* Effect.die(new SyncEndpointMissing({ syncName: definition.sync.name }))
            }

            return clientLayer((request) => Stream.unwrap(syncMethods[definition.sync.name]({ payload: request })), {
              sendsThroughMiddleware: true,
            })
          }),
        ).pipe(Layer.provide(layerHttpApiClient)),
    })
  }

export const SyncClient = { Service }
