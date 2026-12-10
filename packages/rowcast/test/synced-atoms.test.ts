import { Cause, Context, Deferred, Effect, Layer, ManagedRuntime, Option, Queue, Schema, Stream } from "effect"
import { AsyncResult, Atom, AtomRegistry } from "effect/reactivity"
import {
  Audience,
  AudienceRefused,
  Rowcast,
  RowsFrame,
  SyncClient,
  SyncedView,
  SyncRowStore,
  SyncVersion,
  WatchRefused,
} from "../src/index.ts"
import type { SyncMessage } from "../src/index.ts"
import { expect, it, vi } from "vitest"
import { syncedActionAtom, syncedAtomFamily } from "../src/atom/index.ts"

class OrganizationAudience extends Audience.Service<OrganizationAudience>()("Organization", {
  key: { organizationId: Schema.String },
  syncMode: "eager",
}) {}

class BatchAudience extends Audience.Service<BatchAudience>()("Batch", {
  key: { batchId: Schema.String },
  syncMode: "on-demand",
}) {}

const Note = Schema.Struct({ noteId: Schema.String, title: Schema.String })

const Notes = SyncedView.make("Notes", { audience: OrganizationAudience, row: Note, id: (note) => note.noteId })

const Documents = SyncedView.make("Documents", {
  audience: BatchAudience,
  row: Schema.Struct({ documentId: Schema.String }),
  id: (document) => document.documentId,
})

const AppSync = Rowcast.make("AppSync").add(Notes).add(Documents)

class AppSyncClient extends SyncClient.Service<AppSyncClient>()("test/AppSyncClient", { sync: AppSync }) {}

class SendRefused extends Schema.TaggedError<SendRefused>()("SendRefused", {}) {}

const organizationOne = OrganizationAudience.make({ organizationId: "org_1" })

const notesFrame = (frame: {
  readonly cursor: number
  readonly resets: boolean
  readonly notes: ReadonlyArray<typeof Note.Type>
  readonly removedIds: ReadonlyArray<string>
}) =>
  RowsFrame.make({
    viewName: Notes.name,
    audienceKey: organizationOne.key,
    cursor: SyncVersion.make(frame.cursor),
    resets: frame.resets,
    changed: frame.notes.map((note) => ({ id: note.noteId, row: note })),
    removedIds: frame.removedIds,
    settledMutationIds: [],
  })

const firstLoad = notesFrame({
  cursor: 1,
  resets: true,
  notes: [
    { noteId: "note_1", title: "One" },
    { noteId: "note_2", title: "Two" },
  ],
  removedIds: [],
})

type NoteRename = {
  readonly noteId: string
  readonly title: string
  readonly sendAnswer: Deferred.Deferred<void, SendRefused>
}

const waitBriefly = () => Effect.runPromise(Effect.sleep("50 millis"))

const successValue = <Value, Failure>(atomResult: AsyncResult.AsyncResult<Value, Failure>) =>
  Option.getOrUndefined(AsyncResult.value(atomResult))

const openTestClient = (options: { readonly keepsRuntimeAlive: boolean } = { keepsRuntimeAlive: true }) => {
  const messages = Effect.runSync(Queue.unbounded<SyncMessage>())

  const clientLayer = AppSyncClient.layer(() => Stream.fromQueue(messages)).pipe(
    Layer.provide(SyncRowStore.layerMemory),
  )

  const memoMap = Layer.makeMemoMapUnsafe()
  const clientRuntime = Atom.context({ memoMap })(clientLayer)
  const runtime = options.keepsRuntimeAlive ? Atom.keepAlive(clientRuntime) : clientRuntime
  const sentTitles: Array<string> = []

  const renameNote = syncedActionAtom({
    runtime,
    syncClient: AppSyncClient,
    view: Notes,
    optimistic: (rename: NoteRename, notes) =>
      notes.update(rename.noteId, (note) => ({ ...note, title: rename.title })),
    send: (rename) =>
      Effect.andThen(
        Deferred.await(rename.sendAnswer),
        Effect.sync(() => sentTitles.push(rename.title)),
      ),
  })

  return {
    registry: AtomRegistry.make(),
    runtime,
    memoMap,
    clientLayer,
    notesAtom: syncedAtomFamily({ runtime, syncClient: AppSyncClient, view: Notes }),
    documentsAtom: syncedAtomFamily({ runtime, syncClient: AppSyncClient, view: Documents }),
    renameNote,
    sentTitles,
    receive: (message: SyncMessage) => Effect.runPromise(Queue.offer(messages, message)),
  }
}

const rename = (noteId: string, title: string): NoteRename => ({
  noteId,
  title,
  sendAnswer: Effect.runSync(Deferred.make<void, SendRefused>()),
})

it("a family atom is initial until the first load, then holds every state, without waiting", async () => {
  const { registry, notesAtom, receive } = openTestClient()

  expect(notesAtom(OrganizationAudience.make({ organizationId: "org_1" }))).toBe(notesAtom(organizationOne))
  expect(notesAtom(OrganizationAudience.make({ organizationId: "org_2" }))).not.toBe(notesAtom(organizationOne))

  const unmount = registry.mount(notesAtom(organizationOne))

  expect(AsyncResult.isInitial(registry.get(notesAtom(organizationOne)))).toBe(true)

  await receive(firstLoad)

  await vi.waitFor(() =>
    expect(successValue(registry.get(notesAtom(organizationOne)))).toEqual([
      { noteId: "note_1", title: "One" },
      { noteId: "note_2", title: "Two" },
    ]),
  )

  expect(AsyncResult.isWaiting(registry.get(notesAtom(organizationOne)))).toBe(false)

  await receive(
    notesFrame({ cursor: 2, resets: false, notes: [{ noteId: "note_3", title: "Three" }], removedIds: ["note_1"] }),
  )

  await vi.waitFor(() =>
    expect(successValue(registry.get(notesAtom(organizationOne)))).toEqual([
      { noteId: "note_2", title: "Two" },
      { noteId: "note_3", title: "Three" },
    ]),
  )

  unmount()
  registry.dispose()
})

it("an action's optimistic row shows before send resolves; a failed send drops it and fails the action", async () => {
  const { registry, notesAtom, renameNote, receive } = openTestClient()
  const unmount = registry.mount(notesAtom(organizationOne))

  await receive(firstLoad)
  await vi.waitFor(() => expect(successValue(registry.get(notesAtom(organizationOne)))).toHaveLength(2))

  const refusedRename = rename("note_1", "Renamed")

  registry.set(renameNote, refusedRename)

  await vi.waitFor(() =>
    expect(successValue(registry.get(notesAtom(organizationOne)))).toContainEqual({
      noteId: "note_1",
      title: "Renamed",
    }),
  )

  await Effect.runPromise(Deferred.fail(refusedRename.sendAnswer, new SendRefused()))

  await vi.waitFor(() =>
    expect(successValue(registry.get(notesAtom(organizationOne)))).toContainEqual({ noteId: "note_1", title: "One" }),
  )

  const renameResult = registry.get(renameNote)

  expect(AsyncResult.isFailure(renameResult) && Cause.squash(renameResult.cause)).toBeInstanceOf(SendRefused)

  unmount()
  registry.dispose()
})

it("two overlapping actions both complete and keep their optimistic rows", async () => {
  const { registry, notesAtom, renameNote, sentTitles, receive } = openTestClient()
  const unmountNotes = registry.mount(notesAtom(organizationOne))
  const unmountRename = registry.mount(renameNote)

  await receive(firstLoad)
  await vi.waitFor(() => expect(successValue(registry.get(notesAtom(organizationOne)))).toHaveLength(2))

  const firstRename = rename("note_1", "One renamed")
  const secondRename = rename("note_2", "Two renamed")

  registry.set(renameNote, firstRename)
  registry.set(renameNote, secondRename)

  await Effect.runPromise(Deferred.succeed(firstRename.sendAnswer, undefined))
  await Effect.runPromise(Deferred.succeed(secondRename.sendAnswer, undefined))

  await vi.waitFor(() => expect(sentTitles).toEqual(["One renamed", "Two renamed"]))
  await vi.waitFor(() => expect(AsyncResult.isSuccess(registry.get(renameNote))).toBe(true))

  expect(successValue(registry.get(notesAtom(organizationOne)))).toEqual([
    { noteId: "note_1", title: "One renamed" },
    { noteId: "note_2", title: "Two renamed" },
  ])

  unmountRename()
  unmountNotes()
  registry.dispose()
})

it("an action outlives the last reader of its atom", async () => {
  const { registry, notesAtom, renameNote, sentTitles, receive } = openTestClient()
  const unmountNotes = registry.mount(notesAtom(organizationOne))

  await receive(firstLoad)
  await vi.waitFor(() => expect(successValue(registry.get(notesAtom(organizationOne)))).toHaveLength(2))

  const unmountRename = registry.mount(renameNote)
  const lateRename = rename("note_1", "Renamed late")

  registry.set(renameNote, lateRename)
  unmountRename()

  await waitBriefly()
  await Effect.runPromise(Deferred.succeed(lateRename.sendAnswer, undefined))

  await vi.waitFor(() => expect(sentTitles).toEqual(["Renamed late"]))

  expect(successValue(registry.get(notesAtom(organizationOne)))).toContainEqual({
    noteId: "note_1",
    title: "Renamed late",
  })

  unmountNotes()
  registry.dispose()
})

it("the client outlives the last mounted atom", async () => {
  const { registry, notesAtom, receive } = openTestClient()
  const unmountFirst = registry.mount(notesAtom(organizationOne))

  await receive(firstLoad)
  await vi.waitFor(() => expect(successValue(registry.get(notesAtom(organizationOne)))).toHaveLength(2))

  unmountFirst()

  await waitBriefly()

  const unmountAgain = registry.mount(notesAtom(organizationOne))

  await vi.waitFor(() => expect(successValue(registry.get(notesAtom(organizationOne)))).toHaveLength(2))

  unmountAgain()
  registry.dispose()
})

it("a ManagedRuntime on the same memo map shares the client with the atoms", async () => {
  const { registry, runtime, memoMap, clientLayer, notesAtom, receive } = openTestClient()
  const managedRuntime = ManagedRuntime.make(clientLayer, { memoMap })
  const managedClient = await managedRuntime.runPromise(Effect.service(AppSyncClient))
  const unmount = registry.mount(notesAtom(organizationOne))

  await receive(firstLoad)
  await vi.waitFor(() => expect(successValue(registry.get(notesAtom(organizationOne)))).toHaveLength(2))

  const atomContext = await Effect.runPromise(AtomRegistry.getResult(registry, runtime))

  expect(Context.get(atomContext, AppSyncClient).clientId).toBe(managedClient.clientId)

  const renamed = managedRuntime.runPromise(
    managedClient.action(Notes, {
      optimistic: (title: string, notes) => notes.update("note_1", (note) => ({ ...note, title })),
      send: () => Effect.never,
    })("From the managed runtime"),
  )

  await vi.waitFor(() =>
    expect(successValue(registry.get(notesAtom(organizationOne)))).toContainEqual({
      noteId: "note_1",
      title: "From the managed runtime",
    }),
  )

  unmount()
  registry.dispose()
  await managedRuntime.dispose()
  await expect(renamed).rejects.toBeDefined()
})

it("a refused audience fails the family atom with WatchRefused", async () => {
  const { registry, documentsAtom, receive } = openTestClient()
  const batchOne = BatchAudience.make({ batchId: "batch_1" })
  const unmount = registry.mount(documentsAtom(batchOne))

  await receive(AudienceRefused.make({ audienceKey: batchOne.key }))

  await vi.waitFor(() => {
    const documentsResult = registry.get(documentsAtom(batchOne))

    expect(AsyncResult.isFailure(documentsResult) && Cause.squash(documentsResult.cause)).toBeInstanceOf(WatchRefused)
  })

  unmount()
  registry.dispose()
})

it("a family atom's watch ends once it has had no reader for the registry's idle time", async () => {
  const watchState = { hasEnded: false }

  const runtime = Atom.runtime(
    Layer.succeed(
      AppSyncClient,
      AppSyncClient.of({
        clientId: "client_1",
        watch: () =>
          Stream.concat(
            Stream.make([]),
            Stream.never.pipe(
              Stream.ensuring(
                Effect.sync(() => {
                  watchState.hasEnded = true
                }),
              ),
            ),
          ),
        watchChanges: () => Stream.never,
        action: (syncedView, definition) => definition.send,
      }),
    ),
  )

  const documentsAtom = syncedAtomFamily({ runtime, syncClient: AppSyncClient, view: Documents })
  const batchOne = BatchAudience.make({ batchId: "batch_1" })
  const registry = AtomRegistry.make({ defaultIdleTTL: 200 })
  const unmount = registry.mount(documentsAtom(batchOne))

  await vi.waitFor(() => expect(successValue(registry.get(documentsAtom(batchOne)))).toEqual([]))

  unmount()
  await waitBriefly()

  expect(watchState.hasEnded).toBe(false)

  await vi.waitFor(() => expect(watchState.hasEnded).toBe(true))

  registry.dispose()
})
