import { Query } from "effect/ui"
import { expect, it } from "@effect/vitest"
import { Context, Data, Deferred, Effect, Layer, Queue, Schedule, Schema, Stream } from "effect"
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
import { SyncedQuery } from "../src/effect-ui/index.ts"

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

class NotesQuery extends SyncedQuery.Service<NotesQuery>()("notes/NotesQuery", {
  syncClient: AppSyncClient,
  view: Notes,
}) {}

class DocumentsQuery extends SyncedQuery.Service<DocumentsQuery>()("documents/DocumentsQuery", {
  syncClient: AppSyncClient,
  view: Documents,
}) {}

class ReceivedMessages extends Context.Service<ReceivedMessages, Queue.Queue<SyncMessage>>()("test/ReceivedMessages") {}

class NotesNotShown extends Data.TaggedError("NotesNotShown")<{ readonly titles: ReadonlyArray<string> }> {}

const TestLayer = Layer.mergeAll(NotesQuery.layer, DocumentsQuery.layer, Query.layer()).pipe(
  Layer.provide(
    Layer.unwrap(
      Effect.map(Effect.service(ReceivedMessages), (receivedMessages) =>
        AppSyncClient.layer(() => Stream.fromQueue(receivedMessages)),
      ),
    ),
  ),
  Layer.provide(SyncRowStore.layerMemory),
  Layer.provideMerge(Layer.effect(ReceivedMessages, Queue.unbounded<SyncMessage>())),
)

const organizationOne = OrganizationAudience.make({ organizationId: "org_1" })

const notesFrame = (frame: {
  readonly cursor: number
  readonly resets: boolean
  readonly notes: ReadonlyArray<typeof Note.Type>
}) =>
  RowsFrame.make({
    viewName: Notes.name,
    audienceKey: organizationOne.key,
    cursor: SyncVersion.make(frame.cursor),
    resets: frame.resets,
    changed: frame.notes.map((note) => ({ id: note.noteId, row: note })),
    removedIds: [],
    settledMutationIds: [],
  })

const getNotesTitled = (...expectedTitles: ReadonlyArray<string>) =>
  NotesQuery.get({ organizationId: "org_1" }).pipe(
    Effect.flatMap((notes) => {
      const titles = notes.map((note) => note.title)

      return titles.join("|") === expectedTitles.join("|") ? Effect.succeed(notes) : new NotesNotShown({ titles })
    }),
    Effect.retry({ times: 200, schedule: Schedule.spaced("10 millis") }),
  )

it.live("a synced query holds the view's rows for the audience in its args and follows them", () =>
  Effect.gen(function* () {
    const receivedMessages = yield* ReceivedMessages

    yield* Queue.offer(
      receivedMessages,
      notesFrame({ cursor: 1, resets: true, notes: [{ noteId: "note_1", title: "One" }] }),
    )

    expect(yield* getNotesTitled("One")).toEqual([{ noteId: "note_1", title: "One" }])

    yield* Queue.offer(
      receivedMessages,
      notesFrame({ cursor: 2, resets: false, notes: [{ noteId: "note_2", title: "Two" }] }),
    )

    expect(yield* getNotesTitled("One", "Two")).toEqual([
      { noteId: "note_1", title: "One" },
      { noteId: "note_2", title: "Two" },
    ])
  }).pipe(Effect.provide(TestLayer)),
)

it.live("a synced query of a refused audience fails with WatchRefused", () =>
  Effect.gen(function* () {
    const receivedMessages = yield* ReceivedMessages
    const batchOne = BatchAudience.make({ batchId: "batch_1" })

    yield* Queue.offer(receivedMessages, AudienceRefused.make({ audienceKey: batchOne.key }))

    const watchRefused = yield* Effect.flip(DocumentsQuery.get({ batchId: "batch_1" }))

    expect(watchRefused).toBeInstanceOf(WatchRefused)
    expect(watchRefused.audienceKey).toBe(batchOne.key)
  }).pipe(Effect.provide(TestLayer)),
)

class ShortLivedDocumentsQuery extends SyncedQuery.Service<ShortLivedDocumentsQuery>()(
  "documents/ShortLivedDocumentsQuery",
  { syncClient: AppSyncClient, view: Documents, idleTimeToLive: "20 millis" },
) {}

it.live("a synced query stops watching its audience once it has been unused for its idleTimeToLive", () =>
  Effect.gen(function* () {
    const watchEnded = yield* Deferred.make<void>()

    const StubSyncClientLayer = Layer.succeed(
      AppSyncClient,
      AppSyncClient.of({
        clientId: "client_1",
        watch: () =>
          Stream.concat(Stream.make([]), Stream.never).pipe(Stream.ensuring(Deferred.succeed(watchEnded, undefined))),
        watchChanges: () => Stream.never,
        action: (syncedView, definition) => definition.send,
      }),
    )

    const documents = yield* ShortLivedDocumentsQuery.get({ batchId: "batch_1" }).pipe(
      Effect.tap(Deferred.await(watchEnded)),
      Effect.timeout("2 seconds"),
      Effect.provide(
        Layer.merge(ShortLivedDocumentsQuery.layer, Query.layer()).pipe(Layer.provide(StubSyncClientLayer)),
      ),
    )

    expect(documents).toEqual([])
  }),
)
