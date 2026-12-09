import "fake-indexeddb/auto"
import { PgliteClient } from "@effect/sql-pglite"
import { expect, it, vi } from "@effect/vitest"
import { Context, Data, Deferred, Effect, Exit, Fiber, Layer, Option, Queue, Ref, Schema, Scope, Stream } from "effect"
import { Rpc, RpcGroup, RpcMiddleware, RpcTest } from "effect/rpc"
import { layerIndexedDb } from "../src/client/indexed-db-sync-row-store.ts"
import { SyncClient } from "../src/client/sync-client.ts"
import { PageEventTargets, SyncLeader } from "../src/client/sync-leader.ts"
import { SyncRowStore } from "../src/client/sync-row-store.ts"
import { PgSyncStorage } from "../src/server/pg-sync-storage.ts"
import { SyncReactivity } from "../src/server/sync-reactivity.ts"
import type { SyncRequest } from "../src/sync-message.ts"
import { SyncVersion } from "../src/sync-version.ts"
import { WriteConfirmationMiddleware } from "../src/write-confirmation-middleware.ts"
import {
  AppStore,
  AppSync,
  AppSyncServer,
  AppSyncServerLayer,
  BatchAudience,
  CurrentUser,
  Documents,
  Notes,
  NoteWrittenEvent,
  OrganizationAudience,
} from "./fixtures/notes-app.ts"

class RenameRefused extends Schema.TaggedError<RenameRefused>()("RenameRefused", {}) {}

class SessionRpc extends RpcMiddleware.Service<SessionRpc, { provides: CurrentUser }>()("test/SessionRpc") {}

const SessionRpcLayer = Layer.succeed(
  SessionRpc,
  SessionRpc.of((handler) =>
    Effect.provideService(
      handler,
      CurrentUser,
      CurrentUser.of({ userId: "user_1", organizationIds: ["org_1"], readableBatchIds: ["batch_1"] }),
    ),
  ),
)

const RenameNote = Rpc.make("RenameNote", { payload: { noteId: Schema.String, title: Schema.String } })

const RefuseRename = Rpc.make("RefuseRename", { error: RenameRefused })

const TouchNothing = Rpc.make("TouchNothing")

const ReadTraceId = Rpc.make("ReadTraceId", { success: Schema.String })

const AppRpcs = RpcGroup.make(RenameNote, RefuseRename, TouchNothing, ReadTraceId, AppSync.rpc)
  .middleware(SessionRpc)
  .middleware(WriteConfirmationMiddleware.Rpc)

const AppRpcsLayer = AppRpcs.toLayer(
  Effect.gen(function* () {
    const appStore = yield* AppStore
    const syncServer = yield* AppSyncServer

    return {
      RenameNote: ({ noteId, title }) =>
        Effect.gen(function* () {
          yield* Ref.update(appStore.notes, (storedNotes) => [
            ...storedNotes.filter((storedNote) => storedNote.noteId !== noteId),
            { organizationId: "org_1", noteId, title: title.trim() },
          ])

          yield* syncServer.handleEvent(NoteWrittenEvent.make({ organizationId: "org_1", noteId }))
        }),
      RefuseRename: () => Effect.fail(new RenameRefused()),
      TouchNothing: () => Effect.void,
      ReadTraceId: () => Effect.orDie(Effect.map(Effect.currentSpan, (handlerSpan) => handlerSpan.traceId)),
      AppSync: (request) => Stream.unwrap(syncServer.getSyncStream(request)),
    }
  }),
)

const makeAppRpcClient = RpcTest.makeClient(AppRpcs)

class AppRpcClient extends Context.Service<AppRpcClient, Effect.Success<typeof makeAppRpcClient>>()(
  "test/AppRpcClient",
) {}

class AppSyncClient extends SyncClient.Service<AppSyncClient>()("test/AppSyncClient", { sync: AppSync }) {}

const AppSyncClientLayer = Layer.unwrap(
  Effect.map(Effect.service(AppRpcClient), (rpcClient) => AppSyncClient.layer((request) => rpcClient.AppSync(request))),
)

const TestLayer = AppSyncClientLayer.pipe(
  Layer.provideMerge(Layer.effect(AppRpcClient, makeAppRpcClient)),
  Layer.provideMerge(AppRpcsLayer),
  Layer.provideMerge(
    Layer.mergeAll(
      SessionRpcLayer,
      WriteConfirmationMiddleware.layerRpc,
      WriteConfirmationMiddleware.layerRpcClient,
      AppSyncServerLayer,
    ),
  ),
  Layer.provideMerge(PgSyncStorage.layer),
  Layer.provideMerge(Layer.mergeAll(SyncReactivity.layerMemory, AppStore.layer, SyncRowStore.layerMemory)),
  Layer.provideMerge(PgliteClient.layer()),
)

class RowStatesEnded extends Data.TaggedError("RowStatesEnded")<{}> {}

const collectRowStates = <RowState, WatchError>(rowStates: Stream.Stream<RowState, WatchError>) =>
  Effect.gen(function* () {
    const collectedRowStates = yield* Queue.unbounded<RowState, WatchError | RowStatesEnded>()

    yield* Effect.forkScoped(
      Stream.runForEach(rowStates, (rowState) => Queue.offer(collectedRowStates, rowState)).pipe(
        Effect.andThen(Effect.fail(new RowStatesEnded())),
        Effect.catch((watchError) => Queue.fail(collectedRowStates, watchError)),
      ),
    )

    return collectedRowStates
  })

const takeUntil = <RowState, WatchError>(
  collectedRowStates: Queue.Dequeue<RowState, WatchError>,
  isExpected: (rowState: RowState) => boolean,
): Effect.Effect<ReadonlyArray<RowState>, WatchError> =>
  Effect.gen(function* () {
    const rowState = yield* Queue.take(collectedRowStates)

    if (isExpected(rowState)) return [rowState]

    return [rowState, ...(yield* takeUntil(collectedRowStates, isExpected))]
  })

const organizationOne = OrganizationAudience.make({ organizationId: "org_1" })

const titles = (noteRows: ReadonlyArray<{ readonly title: string }>) => noteRows.map((note) => note.title)

const hasTitles =
  (...expectedTitles: ReadonlyArray<string>) =>
  (noteRows: ReadonlyArray<{ readonly title: string }>) =>
    titles(noteRows).join("|") === expectedTitles.join("|")

const clientTest = <TestError, TestRequires extends Layer.Success<typeof TestLayer> | Scope.Scope>(
  name: string,
  test: Effect.Effect<void, TestError, TestRequires>,
) => it.live(name, () => test.pipe(Effect.provide(TestLayer), Effect.scoped), 20_000)

clientTest(
  "watchChanges gives every row first, then only the rows that changed",
  Effect.gen(function* () {
    const syncClient = yield* AppSyncClient
    const rpcClient = yield* AppRpcClient

    yield* rpcClient.RenameNote({ noteId: "note_1", title: "One" })

    const noteStates = yield* collectRowStates(syncClient.watch(Notes, organizationOne))

    yield* takeUntil(noteStates, (notes) => notes.length === 1)

    const noteChanges = yield* collectRowStates(syncClient.watchChanges(Notes, organizationOne))
    const firstChange = yield* Queue.take(noteChanges)

    yield* rpcClient.RenameNote({ noteId: "note_2", title: "Two" })

    const laterChanges = yield* takeUntil(noteChanges, (noteChange) => noteChange.upsertedRows.length > 0)

    expect(firstChange).toEqual({ resets: true, upsertedRows: [{ noteId: "note_1", title: "One" }], removedIds: [] })
    expect(laterChanges).toEqual([
      { resets: false, upsertedRows: [{ noteId: "note_2", title: "Two" }], removedIds: [] },
    ])
  }),
)

clientTest(
  "watchChanges reports an optimistic row as upserted, and as removed when its send fails",
  Effect.gen(function* () {
    const syncClient = yield* AppSyncClient
    const rpcClient = yield* AppRpcClient
    const noteChanges = yield* collectRowStates(syncClient.watchChanges(Notes, organizationOne))

    const refusedInsert = syncClient.action(Notes, {
      optimistic: (noteId: string, notes) => notes.insert(organizationOne, { noteId, title: "Refused" }),
      send: () => rpcClient.RefuseRename(),
    })

    yield* Queue.take(noteChanges)
    yield* Effect.flip(refusedInsert("note_9"))

    const seenChanges = yield* takeUntil(noteChanges, (noteChange) => noteChange.removedIds.length > 0)

    expect(seenChanges).toEqual([
      { resets: false, upsertedRows: [{ noteId: "note_9", title: "Refused" }], removedIds: [] },
      { resets: false, upsertedRows: [], removedIds: ["note_9"] },
    ])
  }),
)

clientTest(
  "watchChanges does not report a pending optimistic row again when another row changes",
  Effect.gen(function* () {
    const syncClient = yield* AppSyncClient
    const rpcClient = yield* AppRpcClient
    const sendAnswer = yield* Deferred.make<void>()

    yield* rpcClient.RenameNote({ noteId: "note_1", title: "One" })

    const noteChanges = yield* collectRowStates(syncClient.watchChanges(Notes, organizationOne))

    const pendingRename = syncClient.action(Notes, {
      optimistic: (noteId: string, notes) => notes.update(noteId, (note) => ({ ...note, title: "Pending" })),
      send: () => Deferred.await(sendAnswer),
    })

    yield* takeUntil(noteChanges, (noteChange) => noteChange.upsertedRows.length > 0)
    yield* Effect.forkScoped(pendingRename("note_1"))
    yield* takeUntil(noteChanges, (noteChange) => noteChange.upsertedRows.some((note) => note.title === "Pending"))
    yield* rpcClient.RenameNote({ noteId: "note_2", title: "Two" })

    const [laterChange] = yield* takeUntil(noteChanges, (noteChange) => noteChange.upsertedRows.length > 0)

    expect(laterChange).toEqual({ resets: false, upsertedRows: [{ noteId: "note_2", title: "Two" }], removedIds: [] })
  }),
)

clientTest(
  "a watched view shows the rows and follows writes made elsewhere",
  Effect.gen(function* () {
    const syncClient = yield* AppSyncClient
    const rpcClient = yield* AppRpcClient
    const noteStates = yield* collectRowStates(syncClient.watch(Notes, organizationOne))

    yield* takeUntil(noteStates, hasTitles())
    yield* rpcClient.RenameNote({ noteId: "note_1", title: "One" })

    const seenStates = yield* takeUntil(noteStates, hasTitles("One"))

    expect(seenStates.at(-1)).toEqual([{ noteId: "note_1", title: "One" }])
  }),
)

clientTest(
  "an action shows its optimistic row at once and the server's row when the write is confirmed",
  Effect.gen(function* () {
    const syncClient = yield* AppSyncClient
    const rpcClient = yield* AppRpcClient
    const noteStates = yield* collectRowStates(syncClient.watch(Notes, organizationOne))

    const renameNote = syncClient.action(Notes, {
      optimistic: (input: { readonly noteId: string; readonly title: string }, notes) =>
        notes.update(input.noteId, (note) => ({ ...note, title: input.title })),
      send: (input) => rpcClient.RenameNote(input),
    })

    yield* rpcClient.RenameNote({ noteId: "note_1", title: "One" })
    yield* takeUntil(noteStates, hasTitles("One"))
    yield* renameNote({ noteId: "note_1", title: "  New  " })

    const seenStates = yield* takeUntil(noteStates, hasTitles("New"))

    expect(seenStates.map(titles)).toContainEqual(["  New  "])
    expect(seenStates.map(titles)).not.toContainEqual(["One"])
  }),
)

clientTest(
  "a failed action removes its optimistic row and fails with the send's error",
  Effect.gen(function* () {
    const syncClient = yield* AppSyncClient
    const rpcClient = yield* AppRpcClient
    const noteStates = yield* collectRowStates(syncClient.watch(Notes, organizationOne))

    const refusedRename = syncClient.action(Notes, {
      optimistic: (noteId: string, notes) => notes.update(noteId, (note) => ({ ...note, title: "Refused" })),
      send: () => rpcClient.RefuseRename(),
    })

    yield* rpcClient.RenameNote({ noteId: "note_1", title: "One" })
    yield* takeUntil(noteStates, hasTitles("One"))

    const sendError = yield* Effect.flip(refusedRename("note_1"))
    const seenStates = yield* takeUntil(noteStates, hasTitles("One"))

    expect(sendError).toBeInstanceOf(RenameRefused)
    expect(seenStates.map(titles)).toContainEqual(["Refused"])
  }),
)

clientTest(
  "an action whose write changes no synced row loses its optimistic row when the write finishes",
  Effect.gen(function* () {
    const syncClient = yield* AppSyncClient
    const rpcClient = yield* AppRpcClient
    const noteStates = yield* collectRowStates(syncClient.watch(Notes, organizationOne))

    const touchNothing = syncClient.action(Notes, {
      optimistic: (noteId: string, notes) => notes.update(noteId, (note) => ({ ...note, title: "Ghost" })),
      send: () => rpcClient.TouchNothing(),
    })

    yield* rpcClient.RenameNote({ noteId: "note_1", title: "One" })
    yield* takeUntil(noteStates, hasTitles("One"))
    yield* touchNothing("note_1")

    const seenStates = yield* takeUntil(noteStates, hasTitles("One"))

    expect(seenStates.map(titles)).toContainEqual(["Ghost"])
  }),
)

clientTest(
  "watching an on-demand audience loads its rows",
  Effect.gen(function* () {
    const syncClient = yield* AppSyncClient
    const appStore = yield* AppStore

    yield* Ref.set(appStore.documents, [{ batchId: "batch_1", documentId: "document_1", text: "Invoice" }])

    const documentStates = yield* collectRowStates(
      syncClient.watch(Documents, BatchAudience.make({ batchId: "batch_1" })),
    )

    const seenStates = yield* takeUntil(documentStates, (documents) => documents.length === 1)

    expect(seenStates.at(-1)).toEqual([{ documentId: "document_1", text: "Invoice" }])
  }),
)

clientTest(
  "watching an on-demand audience the user may not access fails",
  Effect.gen(function* () {
    const syncClient = yield* AppSyncClient

    const documentStates = yield* collectRowStates(
      syncClient.watch(Documents, BatchAudience.make({ batchId: "batch_2" })),
    )

    const watchError = yield* Effect.flip(takeUntil(documentStates, () => false))

    expect(watchError).toMatchObject({ audienceKey: "Batch:batch_2" })
  }),
)

clientTest(
  "an interrupted action removes its optimistic row",
  Effect.gen(function* () {
    const syncClient = yield* AppSyncClient
    const rpcClient = yield* AppRpcClient
    const noteStates = yield* collectRowStates(syncClient.watch(Notes, organizationOne))

    const neverSent = syncClient.action(Notes, {
      optimistic: (noteId: string, notes) => notes.update(noteId, (note) => ({ ...note, title: "Unsent" })),
      send: () => Effect.never,
    })

    yield* rpcClient.RenameNote({ noteId: "note_1", title: "One" })
    yield* takeUntil(noteStates, hasTitles("One"))

    const actionFiber = yield* Effect.forkChild(neverSent("note_1"))

    yield* takeUntil(noteStates, hasTitles("Unsent"))
    yield* Fiber.interrupt(actionFiber)

    const seenStates = yield* takeUntil(noteStates, hasTitles("One"))

    expect(seenStates.at(-1)).toEqual([{ noteId: "note_1", title: "One" }])
  }),
)

clientTest(
  "a client that starts again shows the stored rows and asks for changes after its cursor",
  Effect.gen(function* () {
    const syncClient = yield* AppSyncClient
    const rpcClient = yield* AppRpcClient
    const noteStates = yield* collectRowStates(syncClient.watch(Notes, organizationOne))

    yield* rpcClient.RenameNote({ noteId: "note_1", title: "One" })
    yield* takeUntil(noteStates, hasTitles("One"))

    const sentRequests = yield* Queue.unbounded<SyncRequest>()

    const restartedLayer = AppSyncClient.layer((request) =>
      Stream.unwrap(Effect.as(Queue.offer(sentRequests, request), Stream.never)),
    )

    const restarted = yield* Effect.gen(function* () {
      const restartedClient = yield* AppSyncClient
      const shownNotes = yield* Stream.runHead(restartedClient.watch(Notes, organizationOne))

      return {
        clientId: restartedClient.clientId,
        shownNotes: Option.getOrThrow(shownNotes),
        sentRequest: yield* Queue.take(sentRequests),
      }
    }).pipe(Effect.provide(Layer.fresh(restartedLayer)))

    const { sentRequest } = restarted

    expect(restarted.shownNotes).toEqual([{ noteId: "note_1", title: "One" }])
    expect(restarted.clientId).toBe(syncClient.clientId)
    expect(sentRequest.clientId).toBe(syncClient.clientId)
    expect(sentRequest.cursors).toMatchObject([{ viewName: "Notes", audienceKey: "Organization:org_1" }])
    expect(sentRequest.cursors[0]?.cursor).toBeGreaterThan(0)
  }),
)

const openTab = (input: {
  readonly browserName: string
  readonly streamOpenCount: Ref.Ref<number>
  readonly pageEventTargets?: PageEventTargets
}) =>
  Effect.gen(function* () {
    const rpcClient = yield* AppRpcClient

    const tabLayer = AppSyncClient.layer((request) =>
      Stream.unwrap(
        Effect.as(
          Ref.update(input.streamOpenCount, (openCount) => openCount + 1),
          rpcClient.AppSync(request),
        ),
      ),
    ).pipe(
      Layer.provide(
        Layer.mergeAll(
          layerIndexedDb(input.browserName),
          SyncLeader.layerBrowser(input.browserName).pipe(
            Layer.provide(Layer.succeed(PageEventTargets, Option.fromUndefinedOr(input.pageEventTargets))),
          ),
        ),
      ),
    )

    const tabScope = yield* Scope.make()
    const tabContext = yield* Layer.buildWithScope(tabLayer, tabScope)

    return { syncClient: Context.get(tabContext, AppSyncClient), closeTab: Scope.close(tabScope, Exit.void) }
  })

clientTest(
  "two tabs share one stream, and the second tab shows the rows the first tab's stream brings",
  Effect.gen(function* () {
    const rpcClient = yield* AppRpcClient
    const streamOpenCount = yield* Ref.make(0)
    const leaderTab = yield* openTab({ browserName: "two-tabs", streamOpenCount })
    const followerTab = yield* openTab({ browserName: "two-tabs", streamOpenCount })
    const leaderStates = yield* collectRowStates(leaderTab.syncClient.watch(Notes, organizationOne))
    const followerStates = yield* collectRowStates(followerTab.syncClient.watch(Notes, organizationOne))

    yield* rpcClient.RenameNote({ noteId: "note_1", title: "One" })
    yield* takeUntil(leaderStates, hasTitles("One"))
    yield* takeUntil(followerStates, hasTitles("One"))

    expect(yield* Ref.get(streamOpenCount)).toBe(1)
    expect(followerTab.syncClient.clientId).toBe(leaderTab.syncClient.clientId)

    yield* followerTab.closeTab
    yield* leaderTab.closeTab
  }),
)

clientTest(
  "an on-demand audience watched in the second tab is synced by the first tab's stream",
  Effect.gen(function* () {
    const appStore = yield* AppStore
    const streamOpenCount = yield* Ref.make(0)
    const leaderTab = yield* openTab({ browserName: "follower-watch", streamOpenCount })
    const followerTab = yield* openTab({ browserName: "follower-watch", streamOpenCount })

    yield* Ref.set(appStore.documents, [{ batchId: "batch_1", documentId: "document_1", text: "Invoice" }])

    const documentStates = yield* collectRowStates(
      followerTab.syncClient.watch(Documents, BatchAudience.make({ batchId: "batch_1" })),
    )

    const seenStates = yield* takeUntil(documentStates, (documents) => documents.length === 1)

    expect(seenStates.at(-1)).toEqual([{ documentId: "document_1", text: "Invoice" }])
    expect(yield* Ref.get(streamOpenCount)).toBe(2)

    yield* followerTab.closeTab
    yield* leaderTab.closeTab
  }),
)

clientTest(
  "an on-demand audience refused in the first tab is refused again when the second tab watches it",
  Effect.gen(function* () {
    const streamOpenCount = yield* Ref.make(0)
    const leaderTab = yield* openTab({ browserName: "follower-refused", streamOpenCount })
    const followerTab = yield* openTab({ browserName: "follower-refused", streamOpenCount })
    const refusedBatch = BatchAudience.make({ batchId: "batch_2" })
    const leaderStates = yield* collectRowStates(leaderTab.syncClient.watch(Documents, refusedBatch))

    yield* Effect.flip(takeUntil(leaderStates, () => false))

    const followerStates = yield* collectRowStates(followerTab.syncClient.watch(Documents, refusedBatch))
    const watchError = yield* Effect.flip(takeUntil(followerStates, () => false))

    expect(watchError).toMatchObject({ audienceKey: "Batch:batch_2" })

    yield* followerTab.closeTab
    yield* leaderTab.closeTab
  }),
)

clientTest(
  "the tab that takes over keeps syncing the on-demand audience it watches",
  Effect.gen(function* () {
    const appStore = yield* AppStore
    const syncServer = yield* AppSyncServer
    const streamOpenCount = yield* Ref.make(0)
    const leaderTab = yield* openTab({ browserName: "takeover-watch", streamOpenCount })
    const followerTab = yield* openTab({ browserName: "takeover-watch", streamOpenCount })

    const documentStates = yield* collectRowStates(
      followerTab.syncClient.watch(Documents, BatchAudience.make({ batchId: "batch_1" })),
    )

    yield* takeUntil(documentStates, (documents) => documents.length === 0)
    yield* leaderTab.closeTab
    yield* Ref.set(appStore.documents, [{ batchId: "batch_1", documentId: "document_1", text: "Invoice" }])
    yield* syncServer.publishViewChanges([
      Documents.changed({ audience: BatchAudience.make({ batchId: "batch_1" }), ids: ["document_1"] }),
    ])

    const seenStates = yield* takeUntil(documentStates, (documents) => documents.length === 1)

    expect(seenStates.at(-1)).toEqual([{ documentId: "document_1", text: "Invoice" }])

    yield* followerTab.closeTab
  }),
)

it.live("a shared stream with a row store that is not shared between tabs is refused", () =>
  Effect.gen(function* () {
    const clientExit = yield* Effect.service(AppSyncClient).pipe(
      Effect.provide(
        AppSyncClient.layer(() => Stream.never).pipe(
          Layer.provide(Layer.mergeAll(SyncRowStore.layerMemory, SyncLeader.layerBrowser("not-shared"))),
        ),
      ),
      Effect.exit,
    )

    expect(Exit.isFailure(clientExit)).toBe(true)
  }),
)

clientTest(
  "an action in the second tab is confirmed through the first tab's stream",
  Effect.gen(function* () {
    const rpcClient = yield* AppRpcClient
    const streamOpenCount = yield* Ref.make(0)
    const leaderTab = yield* openTab({ browserName: "follower-action", streamOpenCount })
    const followerTab = yield* openTab({ browserName: "follower-action", streamOpenCount })
    const followerStates = yield* collectRowStates(followerTab.syncClient.watch(Notes, organizationOne))

    const renameNote = followerTab.syncClient.action(Notes, {
      optimistic: (input: { readonly noteId: string; readonly title: string }, notes) =>
        notes.update(input.noteId, (note) => ({ ...note, title: input.title })),
      send: (input) => rpcClient.RenameNote(input),
    })

    yield* rpcClient.RenameNote({ noteId: "note_1", title: "One" })
    yield* takeUntil(followerStates, hasTitles("One"))
    yield* renameNote({ noteId: "note_1", title: "  New  " })

    const seenStates = yield* takeUntil(followerStates, hasTitles("New"))

    expect(seenStates.map(titles)).toContainEqual(["  New  "])
    expect(seenStates.map(titles)).not.toContainEqual(["One"])
    expect(yield* Ref.get(streamOpenCount)).toBe(1)

    yield* followerTab.closeTab
    yield* leaderTab.closeTab
  }),
)

clientTest(
  "when the tab that holds the stream closes, another tab opens one and keeps syncing",
  Effect.gen(function* () {
    const rpcClient = yield* AppRpcClient
    const streamOpenCount = yield* Ref.make(0)
    const leaderTab = yield* openTab({ browserName: "leader-closes", streamOpenCount })
    const followerTab = yield* openTab({ browserName: "leader-closes", streamOpenCount })
    const followerStates = yield* collectRowStates(followerTab.syncClient.watch(Notes, organizationOne))

    yield* rpcClient.RenameNote({ noteId: "note_1", title: "One" })
    yield* takeUntil(followerStates, hasTitles("One"))
    yield* leaderTab.closeTab
    yield* rpcClient.RenameNote({ noteId: "note_1", title: "Two" })
    yield* takeUntil(followerStates, hasTitles("Two"))

    expect(yield* Ref.get(streamOpenCount)).toBe(2)

    yield* followerTab.closeTab
  }),
)

it("a group without the write confirmation middleware is refused by the compiler", () => {
  const UnconfirmedRpcs = RpcGroup.make(RenameNote, AppSync.rpc).middleware(SessionRpc)

  // @ts-expect-error the group lacks .middleware(WriteConfirmationMiddleware.Rpc)
  expect(AppSyncClient.layerRpc(UnconfirmedRpcs)).toBeDefined()
})

it("a group without the sync RPC is refused by the compiler", () => {
  const RpcsWithoutSync = RpcGroup.make(RenameNote).middleware(WriteConfirmationMiddleware.Rpc)

  // @ts-expect-error the group lacks AppSync.rpc
  expect(AppSyncClient.layerRpc(RpcsWithoutSync)).toBeDefined()
})

clientTest(
  "an action's span is the parent of the span its send runs in, and the server handles the write in the same trace",
  Effect.gen(function* () {
    const syncClient = yield* AppSyncClient
    const rpcClient = yield* AppRpcClient

    const tracedWrite = syncClient.action(Notes, {
      optimistic: (noteId: string, notes) => notes.update(noteId, (note) => ({ ...note, title: "Traced" })),
      send: () => Effect.all([Effect.currentSpan, rpcClient.ReadTraceId()]).pipe(Effect.withSpan("test.send")),
    })

    const [sendSpan, serverTraceId] = yield* tracedWrite("note_1")

    expect(Option.getOrUndefined(sendSpan.parent)).toMatchObject({
      name: "SyncClient.action",
      traceId: sendSpan.traceId,
    })
    expect(serverTraceId).toBe(sendSpan.traceId)
  }),
)

const makePageEventTargets = () => ({ window: new EventTarget(), document: new EventTarget() })

const dispatchPageEvent = (eventTarget: EventTarget, eventType: string) =>
  Effect.sync(() => eventTarget.dispatchEvent(new Event(eventType)))

clientTest(
  "the tab that holds the stream gives it up on pagehide so another tab takes over, and leads again after pageshow",
  Effect.gen(function* () {
    const rpcClient = yield* AppRpcClient
    const streamOpenCount = yield* Ref.make(0)
    const hiddenPage = makePageEventTargets()
    const hiddenTab = yield* openTab({ browserName: "page-hidden", streamOpenCount, pageEventTargets: hiddenPage })
    const otherTab = yield* openTab({ browserName: "page-hidden", streamOpenCount })
    const hiddenTabStates = yield* collectRowStates(hiddenTab.syncClient.watch(Notes, organizationOne))
    const otherTabStates = yield* collectRowStates(otherTab.syncClient.watch(Notes, organizationOne))

    yield* rpcClient.RenameNote({ noteId: "note_1", title: "One" })
    yield* takeUntil(otherTabStates, hasTitles("One"))
    yield* dispatchPageEvent(hiddenPage.window, "pagehide")
    yield* rpcClient.RenameNote({ noteId: "note_1", title: "Two" })
    yield* takeUntil(otherTabStates, hasTitles("Two"))

    expect(yield* Ref.get(streamOpenCount)).toBe(2)

    yield* dispatchPageEvent(hiddenPage.window, "pageshow")
    yield* otherTab.closeTab
    yield* rpcClient.RenameNote({ noteId: "note_1", title: "Three" })
    yield* takeUntil(hiddenTabStates, hasTitles("Three"))

    expect(yield* Ref.get(streamOpenCount)).toBe(3)

    yield* hiddenTab.closeTab
  }),
)

clientTest(
  "a tab whose page was hidden while it waited to lead does not take the stream until the page is shown",
  Effect.gen(function* () {
    const rpcClient = yield* AppRpcClient
    const streamOpenCount = yield* Ref.make(0)
    const waitingPage = makePageEventTargets()
    const leaderTab = yield* openTab({ browserName: "hidden-while-waiting", streamOpenCount })

    const waitingTab = yield* openTab({
      browserName: "hidden-while-waiting",
      streamOpenCount,
      pageEventTargets: waitingPage,
    })

    const waitingTabStates = yield* collectRowStates(waitingTab.syncClient.watch(Notes, organizationOne))

    yield* rpcClient.RenameNote({ noteId: "note_1", title: "One" })
    yield* takeUntil(waitingTabStates, hasTitles("One"))
    yield* dispatchPageEvent(waitingPage.window, "pagehide")
    yield* leaderTab.closeTab
    yield* Effect.sleep("300 millis")

    expect(yield* Ref.get(streamOpenCount)).toBe(1)

    yield* dispatchPageEvent(waitingPage.window, "pageshow")
    yield* rpcClient.RenameNote({ noteId: "note_1", title: "Two" })
    yield* takeUntil(waitingTabStates, hasTitles("Two"))

    expect(yield* Ref.get(streamOpenCount)).toBe(2)

    yield* waitingTab.closeTab
  }),
)

clientTest(
  "a tab whose page is shown again reads the rows the store got meanwhile",
  Effect.gen(function* () {
    const rpcClient = yield* AppRpcClient
    const streamOpenCount = yield* Ref.make(0)
    const hiddenPage = makePageEventTargets()
    const leaderTab = yield* openTab({ browserName: "shown-again", streamOpenCount })
    const hiddenTab = yield* openTab({ browserName: "shown-again", streamOpenCount, pageEventTargets: hiddenPage })
    const hiddenTabStates = yield* collectRowStates(hiddenTab.syncClient.watch(Notes, organizationOne))

    yield* rpcClient.RenameNote({ noteId: "note_1", title: "One" })
    yield* takeUntil(hiddenTabStates, hasTitles("One"))
    yield* dispatchPageEvent(hiddenPage.window, "pagehide")

    yield* Effect.flatMap(Effect.service(SyncRowStore), (syncRowStore) =>
      syncRowStore.saveRowsChange({
        viewName: Notes.name,
        audienceKey: organizationOne.key,
        cursor: Option.some(SyncVersion.make(1)),
        resets: false,
        changed: [{ id: "note_7", row: { noteId: "note_7", title: "Stored meanwhile" } }],
        removedIds: [],
      }),
    ).pipe(Effect.provide(layerIndexedDb("shown-again")))

    yield* dispatchPageEvent(hiddenPage.window, "pageshow")
    yield* takeUntil(hiddenTabStates, hasTitles("One", "Stored meanwhile"))

    yield* hiddenTab.closeTab
    yield* leaderTab.closeTab
  }),
)

clientTest(
  "a frozen tab releases the leader lock before the page freezes",
  Effect.gen(function* () {
    const streamOpenCount = yield* Ref.make(0)
    const frozenPage = makePageEventTargets()
    const frozenTab = yield* openTab({ browserName: "page-frozen", streamOpenCount, pageEventTargets: frozenPage })

    yield* Stream.runHead(frozenTab.syncClient.watch(Notes, organizationOne))

    const isLeaderLockFree = yield* Effect.promise(async () => {
      frozenPage.document.dispatchEvent(new Event("freeze"))

      for (const microtaskTurn of [1, 2, 3, 4, 5]) await Promise.resolve(microtaskTurn)

      return navigator.locks.request(
        "rowcast:page-frozen:leader",
        { ifAvailable: true },
        (grantedLock) => grantedLock !== null,
      )
    })

    expect(isLeaderLockFree).toBe(true)

    yield* frozenTab.closeTab
  }),
)

clientTest(
  "a client starts and writes where crypto.randomUUID is missing, as in a page served over plain HTTP",
  Effect.gen(function* () {
    yield* Effect.acquireRelease(
      Effect.sync(() =>
        vi.spyOn(crypto, "randomUUID").mockImplementation(() => {
          throw new TypeError("crypto.randomUUID is only available in secure contexts")
        }),
      ),
      (randomUuidSpy) => Effect.sync(() => randomUuidSpy.mockRestore()),
    )

    const rpcClient = yield* AppRpcClient
    const streamOpenCount = yield* Ref.make(0)
    const insecureTab = yield* openTab({ browserName: "insecure-context", streamOpenCount })

    const renameNote = insecureTab.syncClient.action(Notes, {
      optimistic: (input: { readonly noteId: string; readonly title: string }, notes) =>
        notes.update(input.noteId, (note) => ({ ...note, title: input.title })),
      send: (input) => rpcClient.RenameNote(input),
    })

    yield* renameNote({ noteId: "note_1", title: "Plain" })

    expect(insecureTab.syncClient.clientId).toHaveLength(36)

    yield* insecureTab.closeTab
  }),
)
