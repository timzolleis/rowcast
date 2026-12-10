import { createCollection } from "@tanstack/db"
import { Deferred, Effect, Layer, ManagedRuntime, Queue, Schema, Stream } from "effect"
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
import { syncedAction, syncedCollectionOptions } from "../src/tanstack-db/index.ts"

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

const notesIn = (collectionRows: ReadonlyArray<typeof Note.Type>) =>
  collectionRows.map(({ noteId, title }) => ({ noteId, title }))

const openTestClient = () => {
  const messages = Effect.runSync(Queue.unbounded<SyncMessage>())

  const runtime = ManagedRuntime.make(
    AppSyncClient.layer(() => Stream.fromQueue(messages)).pipe(Layer.provide(SyncRowStore.layerMemory)),
  )

  return { runtime, receive: (message: SyncMessage) => runtime.runPromise(Queue.offer(messages, message)) }
}

it("a collection holds the first load, then follows added, changed and removed rows", async () => {
  const { runtime, receive } = openTestClient()

  const notesCollection = createCollection(
    syncedCollectionOptions({ runtime, syncClient: AppSyncClient, view: Notes, audience: organizationOne }),
  )

  const notesLoaded = notesCollection.preload()

  await receive(
    notesFrame({
      cursor: 1,
      resets: true,
      notes: [
        { noteId: "note_1", title: "One" },
        { noteId: "note_2", title: "Two" },
      ],
      removedIds: [],
    }),
  )
  await notesLoaded

  expect(notesIn(notesCollection.toArray)).toEqual([
    { noteId: "note_1", title: "One" },
    { noteId: "note_2", title: "Two" },
  ])

  await receive(
    notesFrame({
      cursor: 2,
      resets: false,
      notes: [
        { noteId: "note_2", title: "Two again" },
        { noteId: "note_3", title: "Three" },
      ],
      removedIds: ["note_1"],
    }),
  )

  await vi.waitFor(() =>
    expect(notesIn(notesCollection.toArray)).toEqual([
      { noteId: "note_2", title: "Two again" },
      { noteId: "note_3", title: "Three" },
    ]),
  )

  await notesCollection.cleanup()
  await runtime.dispose()
})

it("an action shows its optimistic row in the collection and drops it when the send fails", async () => {
  const { runtime, receive } = openTestClient()

  const notesCollection = createCollection(
    syncedCollectionOptions({ runtime, syncClient: AppSyncClient, view: Notes, audience: organizationOne }),
  )

  const notesLoaded = notesCollection.preload()

  await receive(notesFrame({ cursor: 1, resets: true, notes: [{ noteId: "note_1", title: "One" }], removedIds: [] }))
  await notesLoaded

  const sendAnswer = await runtime.runPromise(Deferred.make<void, SendRefused>())

  const renameNote = syncedAction({
    runtime,
    syncClient: AppSyncClient,
    view: Notes,
    optimistic: (rename: { readonly noteId: string; readonly title: string }, notes) =>
      notes.update(rename.noteId, (note) => ({ ...note, title: rename.title })),
    send: () => Deferred.await(sendAnswer),
  })

  const renamed = renameNote({ noteId: "note_1", title: "Renamed" })

  await vi.waitFor(() => expect(notesIn(notesCollection.toArray)).toEqual([{ noteId: "note_1", title: "Renamed" }]))

  await runtime.runPromise(Deferred.fail(sendAnswer, new SendRefused()))

  await expect(renamed).rejects.toBeInstanceOf(SendRefused)
  await vi.waitFor(() => expect(notesIn(notesCollection.toArray)).toEqual([{ noteId: "note_1", title: "One" }]))

  await notesCollection.cleanup()
  await runtime.dispose()
})

it("cleaning up the collection ends its watch", async () => {
  const watchState = { hasEnded: false }

  const runtime = ManagedRuntime.make(
    Layer.succeed(
      AppSyncClient,
      AppSyncClient.of({
        clientId: "client_1",
        watch: () => Stream.never,
        watchChanges: () =>
          Stream.concat(
            Stream.make({ resets: true, upsertedRows: [], removedIds: [] }),
            Stream.never.pipe(
              Stream.ensuring(
                Effect.sync(() => {
                  watchState.hasEnded = true
                }),
              ),
            ),
          ),
        action: (syncedView, definition) => definition.send,
      }),
    ),
  )

  const notesCollection = createCollection(
    syncedCollectionOptions({ runtime, syncClient: AppSyncClient, view: Notes, audience: organizationOne }),
  )

  await notesCollection.preload()
  await notesCollection.cleanup()

  await vi.waitFor(() => expect(watchState.hasEnded).toBe(true))

  await runtime.dispose()
})

it("a collection whose runtime is disposed while it loads fails its first load", async () => {
  const { runtime } = openTestClient()

  const notesCollection = createCollection(
    syncedCollectionOptions({ runtime, syncClient: AppSyncClient, view: Notes, audience: organizationOne }),
  )

  const notesLoaded = notesCollection.preload()

  await runtime.runPromise(Effect.void)
  await runtime.dispose()

  await expect(notesLoaded).rejects.toBeDefined()
})

it("a refused audience fails the collection's first load", async () => {
  const { runtime, receive } = openTestClient()
  const batchOne = BatchAudience.make({ batchId: "batch_1" })

  const documentsCollection = createCollection(
    syncedCollectionOptions({ runtime, syncClient: AppSyncClient, view: Documents, audience: batchOne }),
  )

  const documentsLoaded = documentsCollection.preload()

  await receive(AudienceRefused.make({ audienceKey: batchOne.key }))

  await expect(documentsLoaded).rejects.toBeInstanceOf(WatchRefused)
  expect(documentsCollection.status).toBe("error")

  await runtime.dispose()
})
