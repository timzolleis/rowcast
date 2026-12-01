import { expect, it } from "@effect/vitest"
import { Effect, Layer, Queue, Stream } from "effect"
import { OrganizationAudience, Notes } from "../src/notes-app.ts"
import type { Note } from "../src/notes-app.ts"
import { addNote, AppSyncClient, notesClientLayer, renameNote } from "../src/notes-client.ts"
import { notesServerLayer } from "../src/notes-server.ts"

const port = 41_000 + Math.floor(Math.random() * 1000)

const organizationOne = OrganizationAudience.make({ organizationId: "org_1" })

const takeUntil = (
  noteStates: Queue.Dequeue<ReadonlyArray<Note>>,
  isExpected: (notes: ReadonlyArray<Note>) => boolean,
): Effect.Effect<ReadonlyArray<ReadonlyArray<Note>>> =>
  Effect.gen(function* () {
    const notes = yield* Queue.take(noteStates)

    if (isExpected(notes)) return [notes]

    return [notes, ...(yield* takeUntil(noteStates, isExpected))]
  })

const watchNotes = Effect.gen(function* () {
  const syncClient = yield* AppSyncClient
  const noteStates = yield* Queue.unbounded<ReadonlyArray<Note>>()

  yield* Effect.forkScoped(
    Stream.runForEach(syncClient.watch(Notes, organizationOne), (notes) => Queue.offer(noteStates, notes)).pipe(
      Effect.orDie,
    ),
  )

  return noteStates
})

const titles = (notes: ReadonlyArray<Note>) => notes.map((note) => note.title)

it.live(
  "two clients over HTTP see each other's notes; an optimistic rename gives way to the server's title",
  () =>
    Effect.gen(function* () {
      yield* Layer.build(notesServerLayer(port))

      const firstClient = yield* Layer.build(notesClientLayer(`http://localhost:${port}`))
      const secondClient = yield* Layer.build(notesClientLayer(`http://localhost:${port}`))

      const firstNoteStates = yield* watchNotes.pipe(Effect.provide(firstClient))
      const secondNoteStates = yield* watchNotes.pipe(Effect.provide(secondClient))

      const add = yield* addNote.pipe(Effect.provide(firstClient))
      const rename = yield* renameNote.pipe(Effect.provide(firstClient))

      yield* add({ organizationId: "org_1", noteId: "note_1", title: "Groceries" })

      yield* takeUntil(firstNoteStates, (notes) => titles(notes).join() === "Groceries")
      yield* takeUntil(secondNoteStates, (notes) => titles(notes).join() === "Groceries")

      yield* rename({ noteId: "note_1", title: "  Shopping  " })

      const firstSeen = yield* takeUntil(firstNoteStates, (notes) => titles(notes).join() === "Shopping")
      const secondSeen = yield* takeUntil(secondNoteStates, (notes) => titles(notes).join() === "Shopping")

      expect(firstSeen.map(titles)).toContainEqual(["  Shopping  "])
      expect(secondSeen.map(titles)).not.toContainEqual(["  Shopping  "])
    }).pipe(Effect.scoped),
  30_000,
)
