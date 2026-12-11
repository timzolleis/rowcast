import { PgClient } from "@effect/sql-pg"
import { expect, layer } from "@effect/vitest"
import { Array, Data, Effect, Fiber, Layer, Option, Redacted, Ref } from "effect"
import { SqlClient } from "effect/sql"
import { Client } from "pg"
import { describe } from "vitest"
import { PgSyncStorage } from "../src/server/pg-sync-storage.ts"
import { SyncStorage } from "../src/server/sync-storage.ts"
import type { SyncStorageError } from "../src/server/sync-storage.ts"
import { SyncReactivity } from "../src/server/sync-reactivity.ts"
import { SyncVersion } from "../src/sync-version.ts"

const postgresUrl = process.env.SYNC_TEST_POSTGRES_URL
const notesForOrganizationOne = { view: { name: "Notes" }, audience: { key: "org_1" } }
const noteCount = 200
const writeCount = 400
const writerConcurrency = 8

class WriteRolledBack extends Data.TaggedError("WriteRolledBack")<{}> {}

const runAdminStatement = (statement: string) =>
  Effect.promise(async () => {
    const adminClient = new Client({ connectionString: postgresUrl })

    await adminClient.connect()
    await adminClient.query(statement)
    await adminClient.end()
  })

const TestPostgres = Layer.unwrap(
  Effect.gen(function* () {
    const databaseName = `rowcast_test_${Date.now()}`
    const databaseUrl = new URL(postgresUrl ?? "postgres://localhost/postgres")

    databaseUrl.pathname = `/${databaseName}`

    yield* Effect.acquireRelease(runAdminStatement(`create database ${databaseName}`), () =>
      runAdminStatement(`drop database ${databaseName} with (force)`),
    )

    return PgClient.layer({ url: Redacted.make(databaseUrl.toString()), maxConnections: 12 })
  }),
)

const TestLayer = PgSyncStorage.layer.pipe(Layer.provideMerge(Layer.mergeAll(TestPostgres, SyncReactivity.layerMemory)))

const noteIdAt = (noteIndex: number) => `note_${String(noteIndex).padStart(3, "0")}`

const createNotes = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient

  yield* sql`create table notes (id text primary key, revision int not null)`

  yield* sql`insert into notes ${sql.insert(
    Array.makeBy(noteCount, (noteIndex) => ({ id: noteIdAt(noteIndex), revision: 0 })),
  )}`
}).pipe(Effect.orDie)

const writeNote = (writeIndex: number) =>
  Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient
    const syncStorage = yield* SyncStorage
    const noteId = noteIdAt((writeIndex * 7) % noteCount)

    yield* sql
      .withTransaction(
        Effect.gen(function* () {
          yield* sql`update notes set revision = revision + 1 where id = ${noteId}`

          yield* syncStorage.appendChanges({
            changes: [{ ...notesForOrganizationOne, ids: [noteId] }],
            clientMutation: Option.none(),
          })

          yield* sql`select pg_sleep(${((writeIndex * 13) % 25) / 1000})`

          if (writeIndex % 10 === 9) return yield* new WriteRolledBack()
        }),
      )
      .pipe(
        Effect.catchTag("WriteRolledBack", () => Effect.void),
        Effect.orDie,
      )
  })

const followNoteVersions = (writersFinished: Ref.Ref<boolean>) =>
  Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient
    const syncStorage = yield* SyncStorage
    const revisionPerNoteId = new Map<string, number>()

    const readAfterCursor = (
      cursor: SyncVersion,
    ): Effect.Effect<Map<string, number>, SyncStorageError, SqlClient.SqlClient | SyncStorage> =>
      Effect.gen(function* () {
        const finishedBeforeRead = yield* Ref.get(writersFinished)
        const rowVersions = yield* syncStorage.listRowVersionsAfter({ ...notesForOrganizationOne, cursor, limit: 25 })
        const newestRowVersion = rowVersions.at(-1)

        if (newestRowVersion === undefined) {
          if (finishedBeforeRead) return revisionPerNoteId

          yield* Effect.sleep("1 millis")

          return yield* readAfterCursor(cursor)
        }

        const noteRevisions = yield* sql<{ readonly id: string; readonly revision: number }>`
          select id, revision from notes where id in ${sql.in(rowVersions.map(({ rowId }) => rowId))}`.pipe(
          Effect.orDie,
        )

        for (const { id, revision } of noteRevisions) revisionPerNoteId.set(id, revision)

        return yield* readAfterCursor(newestRowVersion.version)
      })

    return yield* readAfterCursor(SyncVersion.make(0))
  })

describe.skipIf(postgresUrl === undefined)("PgSyncStorage with concurrent writers", () => {
  layer(TestLayer, { timeout: "60 seconds", excludeTestServices: true })((it) => {
    it.effect(
      "a reader ends with every committed write when writers commit out of order",
      () =>
        Effect.gen(function* () {
          yield* createNotes

          const sql = yield* SqlClient.SqlClient
          const writersFinished = yield* Ref.make(false)
          const readerFiber = yield* Effect.forkChild(followNoteVersions(writersFinished))

          yield* Effect.forEach(Array.range(0, writeCount - 1), writeNote, {
            concurrency: writerConcurrency,
            discard: true,
          })

          yield* Ref.set(writersFinished, true)

          const revisionPerNoteId = yield* Fiber.join(readerFiber)

          const writtenNotes = yield* sql<{ readonly id: string; readonly revision: number }>`
            select id, revision from notes where revision > 0`.pipe(Effect.orDie)

          const staleNoteIds = writtenNotes
            .filter(({ id, revision }) => revisionPerNoteId.get(id) !== revision)
            .map(({ id }) => id)

          const [pendingChanges] = yield* sql<{ readonly count: number }>`
            select count(*)::int as "count" from rowcast.pending_changes`.pipe(Effect.orDie)

          expect(staleNoteIds).toEqual([])
          expect(pendingChanges?.count).toBe(0)
        }),
      60_000,
    )
  })
})
