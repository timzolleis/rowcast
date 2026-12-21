import { PgliteClient } from "@effect/sql-pglite"
import { expect, layer } from "@effect/vitest"
import { Array, Deferred, Duration, Effect, Exit, Layer, Option, Queue, Ref, Stream } from "effect"
import { TestClock } from "effect/testing"
import { SqlClient } from "effect/sql"
import { CurrentMutation } from "../src/current-mutation.ts"
import { RowSelection, ViewPage, viewPageFromRows } from "../src/row-selection.ts"
import { PgSyncStorage } from "../src/server/pg-sync-storage.ts"
import { SyncStorage, SyncStorageError } from "../src/server/sync-storage.ts"
import { messageBufferSize, openSyncStream } from "../src/server/sync-stream.ts"
import type { ViewAudienceReader } from "../src/server/sync-stream.ts"
import { SyncReactivity } from "../src/server/sync-reactivity.ts"
import type { SyncedRow, SyncMessage, SyncRequest } from "../src/sync-message.ts"
import { SyncVersion } from "../src/sync-version.ts"
import {
  AppStore,
  AppSyncServer,
  AppSyncServerLayer,
  BatchAudienceLayer,
  CurrentUser,
  DocumentsLayer,
  Notes,
  NoteWrittenEvent,
  OrganizationAudienceLayer,
} from "./fixtures/notes-app.ts"

const TestLayer = AppSyncServerLayer.pipe(
  Layer.provideMerge(PgSyncStorage.layer),
  Layer.provideMerge(Layer.mergeAll(PgliteClient.layer(), SyncReactivity.layerMemory, AppStore.layer)),
)

const currentUser = CurrentUser.of({ userId: "user_1", organizationIds: ["org_1"], readableBatchIds: ["batch_1"] })

const emptyRequest: SyncRequest = {
  clientId: "client_1",
  cursors: [],
  watchedAudienceKeys: [],
  unsettledMutationIds: [],
}

const reset = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient
  const appStore = yield* AppStore

  yield* sql`truncate rowcast.pending_changes, rowcast.version_counters, rowcast.row_versions, rowcast.mutation_rows,
    rowcast.applied_mutations`.pipe(Effect.orDie)

  yield* Ref.set(appStore.notes, [])
  yield* Ref.set(appStore.documents, [])
})

const writeNote = (note: { readonly noteId: string; readonly title: string }) =>
  Effect.gen(function* () {
    const appStore = yield* AppStore

    yield* Ref.update(appStore.notes, (storedNotes) => [
      ...storedNotes.filter((storedNote) => storedNote.noteId !== note.noteId),
      { ...note, organizationId: "org_1" },
    ])

    yield* Effect.flatMap(Effect.service(AppSyncServer), (syncServer) =>
      syncServer.handleEvent(NoteWrittenEvent.make({ organizationId: "org_1", noteId: note.noteId })),
    )
  })

const deleteNote = (noteId: string) =>
  Effect.gen(function* () {
    const appStore = yield* AppStore

    yield* Ref.update(appStore.notes, (storedNotes) => storedNotes.filter((storedNote) => storedNote.noteId !== noteId))
    yield* Effect.flatMap(Effect.service(AppSyncServer), (syncServer) =>
      syncServer.handleEvent(NoteWrittenEvent.make({ organizationId: "org_1", noteId })),
    )
  })

const syncStream = (request: SyncRequest) =>
  Stream.unwrap(Effect.flatMap(Effect.service(AppSyncServer), (syncServer) => syncServer.getSyncStream(request)))

const syncStreamOnStorage = (syncStorage: SyncStorage["Service"], request: SyncRequest) =>
  syncStream(request).pipe(
    Stream.provide(AppSyncServerLayer.pipe(Layer.provide(Layer.succeed(SyncStorage, syncStorage))), { local: true }),
  )

const firstMessages = (request: SyncRequest, messageCount: number) =>
  syncStream(request).pipe(
    Stream.take(messageCount),
    Stream.runCollect,
    Effect.provideService(CurrentUser, currentUser),
  )

const notesCursor = (cursor: number) => ({
  viewName: "Notes",
  audienceKey: "Organization:org_1",
  cursor: SyncVersion.make(cursor),
})

layer(TestLayer)("SyncServer.getSyncStream", (it) => {
  it.effect("a client whose cursor is older than the deleted versions gets the rows from the start", () =>
    Effect.gen(function* () {
      yield* reset

      const syncStorage = yield* SyncStorage

      yield* writeNote({ noteId: "note_1", title: "One" })
      yield* TestClock.adjust("31 days")
      yield* writeNote({ noteId: "note_2", title: "Two" })
      yield* syncStorage.deleteRecordsOlderThan(Duration.days(30))

      const [staleClientFrame] = yield* firstMessages({ ...emptyRequest, cursors: [notesCursor(0)] }, 1)
      const [currentClientFrame] = yield* firstMessages({ ...emptyRequest, cursors: [notesCursor(1)] }, 1)

      expect(staleClientFrame).toMatchObject({ resets: true, changed: [{ id: "note_1" }, { id: "note_2" }] })
      expect(currentClientFrame).toMatchObject({ resets: false, changed: [{ id: "note_2" }] })
    }),
  )

  it.effect("a client whose cursor is newer than the server's versions gets the rows from the start", () =>
    Effect.gen(function* () {
      yield* reset
      yield* writeNote({ noteId: "note_1", title: "One" })

      const [frame] = yield* firstMessages({ ...emptyRequest, cursors: [notesCursor(7)] }, 1)

      expect(frame).toMatchObject({ resets: true, cursor: 1, changed: [{ id: "note_1" }] })
    }),
  )

  it.effect("a watched key that cannot be decoded is ignored", () =>
    Effect.gen(function* () {
      yield* reset
      yield* writeNote({ noteId: "note_1", title: "One" })

      const [firstFrame] = yield* firstMessages({ ...emptyRequest, watchedAudienceKeys: ["Batch:%E0%A4%A"] }, 1)

      expect(firstFrame).toMatchObject({ viewName: "Notes", changed: [{ id: "note_1" }] })
    }),
  )

  it.effect("a stream whose read dies ends with that defect instead of staying open and silent", () =>
    Effect.gen(function* () {
      yield* reset

      const streamExit = yield* openSyncStream({
        pageSize: 2,
        request: emptyRequest,
        viewReaders: [
          {
            readers: [
              {
                view: { name: "Notes" },
                audience: { key: "Organization:org_1" },
                listRows: () => Effect.die("the read broke"),
              },
            ],
            refusedKeys: [],
          },
        ],
        syncStorage: yield* SyncStorage,
        syncReactivity: yield* SyncReactivity,
      }).pipe(Stream.runCollect, Effect.exit)

      expect(Exit.isFailure(streamExit)).toBe(true)
    }),
  )

  it.effect("a client without a cursor gets the rows in pages, the cursor on the last page", () =>
    Effect.gen(function* () {
      yield* reset
      yield* writeNote({ noteId: "note_1", title: "One" })
      yield* writeNote({ noteId: "note_2", title: "Two" })
      yield* writeNote({ noteId: "note_3", title: "Three" })

      expect(yield* firstMessages(emptyRequest, 2)).toMatchObject([
        {
          viewName: "Notes",
          audienceKey: "Organization:org_1",
          cursor: 0,
          resets: true,
          changed: [
            { id: "note_1", row: { noteId: "note_1", title: "One" } },
            { id: "note_2", row: { noteId: "note_2", title: "Two" } },
          ],
          removedIds: [],
          settledMutationIds: [],
        },
        {
          viewName: "Notes",
          audienceKey: "Organization:org_1",
          cursor: 3,
          resets: false,
          changed: [{ id: "note_3", row: { noteId: "note_3", title: "Three" } }],
          removedIds: [],
          settledMutationIds: [],
        },
      ])
    }),
  )

  it.effect("a view that states its pages can leave rows out of one without ending the first load", () =>
    Effect.gen(function* () {
      yield* reset

      const storedNoteIds = ["note_1", "note_2", "note_3", "note_4", "note_5"]
      const unreadableNoteIds = ["note_1", "note_2", "note_4"]

      const PartlyReadableNotesLayer = Notes.toLayer(
        Effect.succeed({
          list: ({ selection }) =>
            Effect.succeed(
              RowSelection.$match(selection, {
                RowsWithIds: () => new ViewPage({ rows: [], nextPageAfter: Option.none() }),
                RowsPage: ({ lastId, limit }) => {
                  const pageNoteIds = storedNoteIds
                    .filter((noteId) => Option.match(lastId, { onNone: () => true, onSome: (id) => noteId > id }))
                    .slice(0, limit)

                  return new ViewPage({
                    rows: pageNoteIds.flatMap((noteId) =>
                      unreadableNoteIds.includes(noteId) ? [] : [{ noteId, title: noteId }],
                    ),
                    nextPageAfter: pageNoteIds.length < limit ? Option.none() : Array.last(pageNoteIds),
                  })
                },
              }),
            ),
          changes: [],
        }),
      )

      const messages = yield* syncStream(emptyRequest).pipe(
        Stream.take(3),
        Stream.runCollect,
        Effect.provideService(CurrentUser, currentUser),
        Effect.provide(
          AppSyncServer.layer.pipe(
            Layer.provide([PartlyReadableNotesLayer, DocumentsLayer, OrganizationAudienceLayer, BatchAudienceLayer]),
          ),
          { local: true },
        ),
      )

      expect(messages).toMatchObject([
        { resets: true, changed: [] },
        { resets: false, changed: [{ id: "note_3" }] },
        { resets: false, changed: [{ id: "note_5" }] },
      ])
    }),
  )

  it.effect("an audience without rows gets one empty frame that resets it", () =>
    Effect.gen(function* () {
      yield* reset

      expect(yield* firstMessages(emptyRequest, 1)).toMatchObject([
        { viewName: "Notes", cursor: 0, resets: true, changed: [] },
      ])
    }),
  )

  it.effect("a client with a cursor gets only what changed after it, removed rows as ids", () =>
    Effect.gen(function* () {
      yield* reset
      yield* writeNote({ noteId: "note_1", title: "One" })
      yield* writeNote({ noteId: "note_2", title: "Two" })
      yield* writeNote({ noteId: "note_2", title: "Two, edited" })
      yield* deleteNote("note_1")

      expect(yield* firstMessages({ ...emptyRequest, cursors: [notesCursor(2)] }, 1)).toMatchObject([
        {
          viewName: "Notes",
          audienceKey: "Organization:org_1",
          cursor: 4,
          resets: false,
          changed: [{ id: "note_2", row: { noteId: "note_2", title: "Two, edited" } }],
          removedIds: ["note_1"],
          settledMutationIds: [],
        },
      ])
    }),
  )

  it.effect("a change published while the stream is open arrives on it", () =>
    Effect.gen(function* () {
      yield* reset

      const messages = yield* Queue.unbounded<SyncMessage>()

      yield* Effect.forkScoped(
        Stream.runForEach(syncStream(emptyRequest), (message) => Queue.offer(messages, message)).pipe(
          Effect.provideService(CurrentUser, currentUser),
        ),
      )

      expect(yield* Queue.take(messages)).toMatchObject({ cursor: 0, resets: true, changed: [] })

      yield* writeNote({ noteId: "note_1", title: "One" })

      expect(yield* Queue.take(messages)).toMatchObject({
        cursor: 1,
        resets: false,
        changed: [{ id: "note_1", row: { noteId: "note_1", title: "One" } }],
      })
    }).pipe(Effect.scoped),
  )

  it.effect("a client's own write is confirmed in the frame that brings its row", () =>
    Effect.gen(function* () {
      yield* reset
      yield* writeNote({ noteId: "note_1", title: "One" })

      yield* writeNote({ noteId: "note_1", title: "One, renamed" }).pipe(
        Effect.provideService(CurrentMutation, Option.some({ clientId: "client_1", mutationId: "write_1" })),
      )

      expect(yield* firstMessages({ ...emptyRequest, cursors: [notesCursor(1)] }, 1)).toMatchObject([
        { cursor: 2, settledMutationIds: ["write_1"] },
      ])
    }),
  )

  it.effect("a watched audience the user may access is loaded, one it may not is refused", () =>
    Effect.gen(function* () {
      yield* reset

      const appStore = yield* AppStore

      yield* Ref.set(appStore.documents, [{ batchId: "batch_1", documentId: "document_1", text: "Invoice" }])

      const messages = yield* firstMessages(
        { ...emptyRequest, watchedAudienceKeys: ["Batch:batch_1", "Batch:batch_2"] },
        3,
      )

      expect(messages).toMatchObject([
        { audienceKey: "Batch:batch_2" },
        { viewName: "Notes", audienceKey: "Organization:org_1" },
        {
          viewName: "Documents",
          audienceKey: "Batch:batch_1",
          changed: [{ id: "document_1", row: { documentId: "document_1", text: "Invoice" } }],
        },
      ])
    }),
  )

  it.effect("a cursor for an audience the client no longer holds is dropped", () =>
    Effect.gen(function* () {
      yield* reset

      const messages = yield* firstMessages(
        {
          ...emptyRequest,
          cursors: [{ viewName: "Notes", audienceKey: "Organization:org_9", cursor: SyncVersion.make(5) }],
        },
        1,
      )

      expect(messages).toMatchObject([{ viewName: "Notes", audienceKey: "Organization:org_9" }])
    }),
  )

  it.effect("a reconnecting client learns which of its unconfirmed writes finished", () =>
    Effect.gen(function* () {
      yield* reset

      const syncStorage = yield* SyncStorage

      yield* writeNote({ noteId: "note_1", title: "One" }).pipe(
        Effect.provideService(CurrentMutation, Option.some({ clientId: "client_1", mutationId: "write_1" })),
      )

      yield* syncStorage.insertAppliedMutation({ clientId: "client_1", mutationId: "write_1" })
      yield* syncStorage.insertAppliedMutation({ clientId: "client_1", mutationId: "write_2" })

      const messages = yield* firstMessages(
        { ...emptyRequest, unsettledMutationIds: ["write_1", "write_2", "write_3"] },
        1,
      )

      expect(messages).toMatchObject([
        {
          mutations: [
            { mutationId: "write_1", changedViewAudiences: [{ viewName: "Notes", audienceKey: "Organization:org_1" }] },
            { mutationId: "write_2", changedViewAudiences: [] },
          ],
        },
      ])
    }),
  )

  it.effect("a storage error ends the stream instead of failing it", () =>
    Effect.gen(function* () {
      yield* reset

      const syncStorage = yield* SyncStorage

      const failingStorage = SyncStorage.of({
        ...syncStorage,
        getAppliedMutationSequence: () => Effect.fail(new SyncStorageError()),
      })

      const streamExit = yield* syncStreamOnStorage(failingStorage, emptyRequest).pipe(
        Stream.runCollect,
        Effect.provideService(CurrentUser, currentUser),
        Effect.exit,
      )

      expect(streamExit).toEqual(Exit.succeed([]))
    }),
  )

  it.effect("a storage error while changes are read ends the stream after the frames already sent", () =>
    Effect.gen(function* () {
      yield* reset
      yield* writeNote({ noteId: "note_1", title: "One" })

      const syncStorage = yield* SyncStorage

      const failingStorage = SyncStorage.of({
        ...syncStorage,
        listRowVersionsAfter: () => Effect.fail(new SyncStorageError()),
      })

      const streamExit = yield* syncStreamOnStorage(failingStorage, emptyRequest).pipe(
        Stream.runCollect,
        Effect.provideService(CurrentUser, currentUser),
        Effect.exit,
      )

      expect(Exit.isSuccess(streamExit)).toBe(true)
      expect(Exit.isSuccess(streamExit) ? streamExit.value : []).toMatchObject([
        { resets: true, changed: [{ id: "note_1" }] },
      ])
    }),
  )

  it.effect("a client that stops reading stops the reads after the buffer is full", () =>
    Effect.gen(function* () {
      yield* reset

      const pageReads = yield* Ref.make(0)

      const noteRows: ReadonlyArray<SyncedRow> = Array.makeBy(100, (noteIndex) => ({
        id: `note_${String(noteIndex).padStart(3, "0")}`,
        row: {},
      }))

      const pagingReader: ViewAudienceReader = {
        view: { name: "Notes" },
        audience: { key: "Organization:org_1" },
        listRows: (selection) =>
          Effect.as(
            Ref.update(pageReads, (readCount) => readCount + 1),
            viewPageFromRows({
              selection,
              id: (noteRow) => noteRow.id,
              rows: RowSelection.$match(selection, {
                RowsWithIds: () => [],
                RowsPage: ({ lastId }) =>
                  noteRows
                    .filter(({ id }) =>
                      Option.match(lastId, { onNone: () => true, onSome: (pageLastId) => id > pageLastId }),
                    )
                    .slice(0, 1),
              }),
            }),
          ),
      }

      const pullMessages = yield* Stream.toPull(
        openSyncStream({
          pageSize: 1,
          request: emptyRequest,
          viewReaders: [{ readers: [pagingReader], refusedKeys: [] }],
          syncStorage: yield* SyncStorage,
          syncReactivity: yield* SyncReactivity,
        }),
      )

      yield* pullMessages
      yield* Effect.forEach(Array.range(1, 500), () => Effect.yieldNow, { discard: true })

      expect(yield* Ref.get(pageReads)).toBeLessThanOrEqual(2 * messageBufferSize + 2)
    }).pipe(Effect.scoped),
  )

  it.effect("a burst of changes during a read causes one more read, and none is lost", () =>
    Effect.gen(function* () {
      yield* reset

      const syncStorage = yield* SyncStorage
      const versionReads = yield* Ref.make(0)
      const changeReadStarted = yield* Deferred.make<void>()
      const changeReadReleased = yield* Deferred.make<void>()
      const messages = yield* Queue.unbounded<SyncMessage>()

      const countingStorage = SyncStorage.of({
        ...syncStorage,
        listRowVersionsAfter: (input) =>
          Effect.andThen(
            Ref.update(versionReads, (readCount) => readCount + 1),
            syncStorage.listRowVersionsAfter(input),
          ),
      })

      const gatedReader: ViewAudienceReader = {
        view: { name: "Notes" },
        audience: { key: "Organization:org_1" },
        listRows: (selection) =>
          RowSelection.$match(selection, {
            RowsPage: () => Effect.succeed(new ViewPage({ rows: [], nextPageAfter: Option.none() })),
            RowsWithIds: ({ ids }) =>
              Effect.gen(function* () {
                if (ids.includes("note_1")) {
                  yield* Deferred.succeed(changeReadStarted, undefined)
                  yield* Deferred.await(changeReadReleased)
                }

                return new ViewPage({ rows: ids.map((id) => ({ id, row: {} })), nextPageAfter: Option.none() })
              }),
          }),
      }

      const recordNoteChange = (noteId: string) =>
        syncStorage.appendChanges({
          changes: [{ view: { name: "Notes" }, audience: { key: "Organization:org_1" }, ids: [noteId] }],
          clientMutation: Option.none(),
        })

      const takeChangedIdsUntil = (
        lastNoteId: string,
        takenIds: ReadonlyArray<string> = [],
      ): Effect.Effect<ReadonlyArray<string>> =>
        Effect.flatMap(Queue.take(messages), (message) => {
          const changedIds = [...takenIds, ...("changed" in message ? message.changed.map(({ id }) => id) : [])]

          return changedIds.includes(lastNoteId)
            ? Effect.succeed(changedIds)
            : takeChangedIdsUntil(lastNoteId, changedIds)
        })

      yield* Effect.forkScoped(
        Stream.runForEach(
          openSyncStream({
            pageSize: 100,
            request: emptyRequest,
            viewReaders: [{ readers: [gatedReader], refusedKeys: [] }],
            syncStorage: countingStorage,
            syncReactivity: yield* SyncReactivity,
          }),
          (message) => Queue.offer(messages, message),
        ),
      )

      yield* Queue.take(messages)
      yield* recordNoteChange("note_1")
      yield* Deferred.await(changeReadStarted)

      const burstNoteIds = Array.makeBy(9, (noteIndex) => `note_${noteIndex + 2}`)

      yield* Effect.forEach(burstNoteIds, recordNoteChange, { discard: true })
      yield* Deferred.succeed(changeReadReleased, undefined)

      expect(yield* takeChangedIdsUntil("note_10")).toEqual(["note_1", ...burstNoteIds])

      yield* recordNoteChange("note_11")

      expect(yield* takeChangedIdsUntil("note_11")).toEqual(["note_11"])
      expect(yield* Ref.get(versionReads)).toBeLessThanOrEqual(4)
    }).pipe(Effect.scoped),
  )
})
