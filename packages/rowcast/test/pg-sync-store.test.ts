import { PgliteClient } from "@effect/sql-pglite"
import { expect, it, layer } from "@effect/vitest"
import { Array, Data, Duration, Effect, Layer, Option, String } from "effect"
import { SqlClient } from "effect/sql"
import { TestClock } from "effect/testing"
import { PgSyncStore } from "../src/server/pg-sync-store.ts"
import { SyncStore } from "../src/server/sync-store.ts"
import { SyncWake } from "../src/server/sync-wake.ts"
import type { ClientWrite, Feed } from "../src/server/sync-store.ts"
import { migratedPgSyncStore } from "./fixtures/pg-sync-store.ts"
import { firstSyncVersion, SyncVersion } from "../src/sync-version.ts"

class WriteRolledBack extends Data.TaggedError("WriteRolledBack")<{}> {}

const notesForOrganizationOne: Feed = { viewName: "Notes", audienceKey: "org_1" }
const membersForOrganizationOne: Feed = { viewName: "Members", audienceKey: "org_1" }
const clientId = "client_1"

const TestLayer = migratedPgSyncStore().pipe(
  Layer.provideMerge(Layer.mergeAll(PgliteClient.layer(), SyncWake.layerMemory)),
)

const reset = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient

  yield* sql`truncate sync_pending_changes, sync_version_counters, sync_row_versions, sync_write_rows,
    sync_finished_writes`.pipe(Effect.orDie)
})

const recordNoteChanges = (input: { readonly ids: ReadonlyArray<string>; readonly writeId: Option.Option<string> }) =>
  Effect.gen(function* () {
    const syncStore = yield* SyncStore

    yield* syncStore.record({
      changes: [{ ...notesForOrganizationOne, rowIds: input.ids }],
      write: Option.map(input.writeId, (writeId): ClientWrite => ({ clientId, writeId })),
    })
  })

const listNoteVersions = (input: { readonly cursor: number; readonly limit: number }) =>
  Effect.gen(function* () {
    const syncStore = yield* SyncStore

    return yield* syncStore.changesAfter(notesForOrganizationOne, {
      cursor: SyncVersion.make(input.cursor),
      limit: input.limit,
    })
  })

const listConfirmedNoteWriteIds = (input: { readonly after: number; readonly through: number }) =>
  Effect.gen(function* () {
    const syncStore = yield* SyncStore

    return yield* syncStore.confirmedWrites(notesForOrganizationOne, {
      clientId,
      after: SyncVersion.make(input.after),
      through: SyncVersion.make(input.through),
    })
  })

layer(TestLayer)("PgSyncStore", (it) => {
  it.effect("a view and audience without changes is at the first version", () =>
    Effect.gen(function* () {
      yield* reset

      const syncStore = yield* SyncStore

      expect(yield* syncStore.cursorRange(notesForOrganizationOne)).toEqual({
        oldest: firstSyncVersion,
        latest: firstSyncVersion,
      })
      expect(yield* listNoteVersions({ cursor: 0, limit: 10 })).toEqual([])
    }),
  )

  it.effect("each changed row gets the next version", () =>
    Effect.gen(function* () {
      yield* reset
      yield* recordNoteChanges({ ids: ["note_1", "note_2"], writeId: Option.none() })
      yield* recordNoteChanges({ ids: ["note_3"], writeId: Option.none() })

      const syncStore = yield* SyncStore

      expect(yield* listNoteVersions({ cursor: 0, limit: 10 })).toEqual([
        { rowId: "note_1", version: 1 },
        { rowId: "note_2", version: 2 },
        { rowId: "note_3", version: 3 },
      ])
      expect(yield* listNoteVersions({ cursor: 2, limit: 10 })).toEqual([{ rowId: "note_3", version: 3 }])
      expect((yield* syncStore.cursorRange(notesForOrganizationOne)).latest).toBe(3)
    }),
  )

  it.effect("a row changed five times has one version, the newest", () =>
    Effect.gen(function* () {
      yield* reset

      yield* Effect.forEach([1, 2, 3, 4, 5], () => recordNoteChanges({ ids: ["note_1"], writeId: Option.none() }), {
        discard: true,
      })

      expect(yield* listNoteVersions({ cursor: 0, limit: 10 })).toEqual([{ rowId: "note_1", version: 5 }])
    }),
  )

  it.effect("each view and audience counts its own versions", () =>
    Effect.gen(function* () {
      yield* reset

      const syncStore = yield* SyncStore

      yield* syncStore.record({
        changes: [
          { ...notesForOrganizationOne, rowIds: ["note_1"] },
          { ...membersForOrganizationOne, rowIds: ["member_1", "member_2"] },
        ],
        write: Option.none(),
      })

      expect((yield* syncStore.cursorRange(notesForOrganizationOne)).latest).toBe(1)
      expect((yield* syncStore.cursorRange(membersForOrganizationOne)).latest).toBe(2)
    }),
  )

  it.effect("changes in a transaction get their versions when it commits", () =>
    Effect.gen(function* () {
      yield* reset

      const sql = yield* SqlClient.SqlClient

      const versionsInsideTransaction = yield* sql.withTransaction(
        Effect.gen(function* () {
          yield* recordNoteChanges({ ids: ["note_1"], writeId: Option.none() })

          return yield* listNoteVersions({ cursor: 0, limit: 10 })
        }),
      )

      expect(versionsInsideTransaction).toEqual([])
      expect(yield* listNoteVersions({ cursor: 0, limit: 10 })).toEqual([{ rowId: "note_1", version: 1 }])
    }),
  )

  it.effect("a rolled back transaction records no change", () =>
    Effect.gen(function* () {
      yield* reset

      const sql = yield* SqlClient.SqlClient
      const syncStore = yield* SyncStore

      yield* sql
        .withTransaction(
          Effect.gen(function* () {
            yield* recordNoteChanges({ ids: ["note_1"], writeId: Option.none() })

            return yield* new WriteRolledBack()
          }),
        )
        .pipe(Effect.catchTag("WriteRolledBack", () => Effect.void))

      yield* syncStore.settle

      expect(yield* listNoteVersions({ cursor: 0, limit: 10 })).toEqual([])
    }),
  )

  it.effect("a committed change that never got its version gets it when the store settles", () =>
    Effect.gen(function* () {
      yield* reset

      const sql = yield* SqlClient.SqlClient
      const syncStore = yield* SyncStore

      yield* sql`insert into sync_pending_changes (view_name, audience_key, row_id)
        values ('Notes', 'org_1', 'note_1')`.pipe(Effect.orDie)

      expect(yield* listNoteVersions({ cursor: 0, limit: 10 })).toEqual([])

      yield* syncStore.settle

      expect(yield* listNoteVersions({ cursor: 0, limit: 10 })).toEqual([{ rowId: "note_1", version: 1 }])
    }),
  )

  it.effect("a change whose versioning fails after commit is recorded, and versioned when the store settles", () =>
    Effect.gen(function* () {
      yield* reset

      const sql = yield* SqlClient.SqlClient
      const syncStore = yield* SyncStore

      yield* sql`alter table sync_version_counters rename to sync_version_counters_away`.pipe(Effect.orDie)
      yield* recordNoteChanges({ ids: ["note_1"], writeId: Option.none() })
      yield* sql`alter table sync_version_counters_away rename to sync_version_counters`.pipe(Effect.orDie)

      const versionsBeforeUpkeep = yield* listNoteVersions({ cursor: 0, limit: 10 })

      yield* syncStore.settle

      expect(versionsBeforeUpkeep).toEqual([])
      expect(yield* listNoteVersions({ cursor: 0, limit: 10 })).toEqual([{ rowId: "note_1", version: 1 }])
    }),
  )

  it.effect("a write is confirmed in the frame that brings its last row", () =>
    Effect.gen(function* () {
      yield* reset
      yield* recordNoteChanges({ ids: ["note_1", "note_2"], writeId: Option.some("write_1") })

      expect(yield* listConfirmedNoteWriteIds({ after: 0, through: 1 })).toEqual([])
      expect(yield* listConfirmedNoteWriteIds({ after: 1, through: 2 })).toEqual(["write_1"])
    }),
  )

  it.effect("a confirmation follows its row when a later write moves the row", () =>
    Effect.gen(function* () {
      yield* reset
      yield* recordNoteChanges({ ids: ["note_1"], writeId: Option.some("write_1") })
      yield* recordNoteChanges({ ids: ["note_2"], writeId: Option.none() })
      yield* recordNoteChanges({ ids: ["note_1"], writeId: Option.none() })

      expect(yield* listNoteVersions({ cursor: 0, limit: 1 })).toEqual([{ rowId: "note_2", version: 2 }])
      expect(yield* listConfirmedNoteWriteIds({ after: 0, through: 2 })).toEqual([])
      expect(yield* listNoteVersions({ cursor: 2, limit: 1 })).toEqual([{ rowId: "note_1", version: 3 }])
      expect(yield* listConfirmedNoteWriteIds({ after: 2, through: 3 })).toEqual(["write_1"])
    }),
  )

  it.effect("a write is confirmed only to the client that made it", () =>
    Effect.gen(function* () {
      yield* reset

      const syncStore = yield* SyncStore

      yield* syncStore.record({
        changes: [{ ...notesForOrganizationOne, rowIds: ["note_1"] }],
        write: Option.some({ clientId: "client_2", writeId: "write_9" }),
      })

      expect(yield* listConfirmedNoteWriteIds({ after: 0, through: 1 })).toEqual([])
    }),
  )

  it.effect("a finished write lists the feeds it changed", () =>
    Effect.gen(function* () {
      yield* reset

      const syncStore = yield* SyncStore

      yield* recordNoteChanges({ ids: ["note_1"], writeId: Option.some("write_1") })
      yield* syncStore.finishWrite({ clientId, writeId: "write_1" })
      yield* syncStore.finishWrite({ clientId, writeId: "write_2" })
      yield* recordNoteChanges({ ids: ["note_2"], writeId: Option.some("write_3") })

      const finishedWrites = yield* syncStore.finishedWrites({ clientId, writeIds: ["write_1", "write_2", "write_3"] })

      expect(finishedWrites.writes).toEqual([
        { writeId: "write_1", changedFeeds: [{ viewName: "Notes", audienceKey: "org_1" }] },
        { writeId: "write_2", changedFeeds: [] },
      ])
      expect(finishedWrites.position).toBe(2)
    }),
  )

  it.effect("row versions older than the retention are deleted", () =>
    Effect.gen(function* () {
      yield* reset

      const syncStore = yield* SyncStore

      yield* recordNoteChanges({ ids: ["note_1"], writeId: Option.none() })
      yield* TestClock.adjust("31 days")
      yield* recordNoteChanges({ ids: ["note_2"], writeId: Option.none() })
      yield* syncStore.prune(Duration.days(30))

      expect(yield* listNoteVersions({ cursor: 0, limit: 10 })).toEqual([{ rowId: "note_2", version: 2 }])
    }),
  )

  it.effect("versions from 10 up are listed in number order", () =>
    Effect.gen(function* () {
      yield* reset

      const noteIds = Array.makeBy(12, (noteIndex) => `note_${noteIndex + 1}`)

      yield* Effect.forEach(noteIds, (noteId) => recordNoteChanges({ ids: [noteId], writeId: Option.none() }), {
        discard: true,
      })

      const firstPage = yield* listNoteVersions({ cursor: 0, limit: 10 })

      expect(firstPage.map(({ version }) => version)).toEqual(Array.range(1, 10))
      expect(yield* listNoteVersions({ cursor: 10, limit: 10 })).toEqual([
        { rowId: "note_11", version: 11 },
        { rowId: "note_12", version: 12 },
      ])
    }),
  )

  it.effect("finished writes from 10 up end at the newest position", () =>
    Effect.gen(function* () {
      yield* reset

      const syncStore = yield* SyncStore
      const writeIds = Array.makeBy(12, (writeIndex) => `write_${writeIndex + 1}`)

      yield* Effect.forEach(writeIds, (writeId) => syncStore.finishWrite({ clientId, writeId }), {
        discard: true,
      })

      const newlyFinished = yield* syncStore.finishedWritesAfter({ clientId, position: 0 })
      const { position } = yield* syncStore.finishedWrites({ clientId, writeIds: [] })

      expect(newlyFinished.writes.map(({ writeId }) => writeId)).toEqual(writeIds)
      expect(newlyFinished.position).toBe(position)
    }),
  )

  it.effect("the migration creates the sync tables, and nothing else", () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient

      const tables = yield* sql<{ readonly tableName: string }>`
        select table_name as "tableName" from information_schema.tables
        where table_schema = 'public' and table_name like 'sync%'
        order by table_name`.pipe(Effect.orDie)

      expect(tables.map(({ tableName }) => tableName)).toEqual([
        "sync_finished_writes",
        "sync_pending_changes",
        "sync_row_versions",
        "sync_version_counters",
        "sync_write_rows",
      ])
    }),
  )
})

it("a table prefix that Postgres would cut or read as a schema is refused", () => {
  expect(() => PgSyncStore.layer({ tablePrefix: "app.sync" })).toThrow()
  expect(() => PgSyncStore.schemaSql({ tablePrefix: "a_prefix_far_too_long_for_postgres_names" })).toThrow()
})

it.effect("with a prefix and a client that transforms names, storage keeps its own tables and columns", () =>
  Effect.gen(function* () {
    const sql = (yield* SqlClient.SqlClient).withoutTransforms()
    const syncStore = yield* SyncStore

    yield* syncStore.record({
      changes: [{ ...notesForOrganizationOne, rowIds: ["note_1"] }],
      write: Option.none(),
    })

    const tables = yield* sql<{ readonly table_name: string }>`
      select table_name from information_schema.tables
      where table_schema = 'public' and table_name like 'rowcast%'
      order by table_name`.pipe(Effect.orDie)

    expect(tables.map((table) => table.table_name)).toContain("rowcast_row_versions")

    expect(yield* syncStore.changesAfter(notesForOrganizationOne, { cursor: firstSyncVersion, limit: 10 })).toEqual([
      { rowId: "note_1", version: 1 },
    ])
  }).pipe(
    Effect.provide(
      migratedPgSyncStore({ tablePrefix: "rowcast" }).pipe(
        Layer.provideMerge(
          Layer.mergeAll(
            PgliteClient.layer({ transformQueryNames: String.snakeToCamel, transformResultNames: String.snakeToCamel }),
            SyncWake.layerMemory,
          ),
        ),
      ),
    ),
  ),
)

it.effect("the schema SQL creates the same tables as the migration, and can run twice", () =>
  Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient
    const schemaSql = PgSyncStore.schemaSql({ tablePrefix: "from_sql" })

    // A migration tool sends the file as is; Pglite takes one statement per query.
    const statements = schemaSql.split(";\n").filter((statement) => statement.trim() !== "")
    const runSchemaSql = Effect.forEach(statements, (statement) => sql.unsafe(statement), { discard: true })

    yield* runSchemaSql.pipe(Effect.orDie)
    yield* runSchemaSql.pipe(Effect.orDie)
    yield* PgSyncStore.migration({ tablePrefix: "from_migration" }).pipe(Effect.orDie)

    const tablesWithPrefix = (tablePrefix: string) =>
      sql<{ readonly tableName: string }>`
        select substring(table_name from ${tablePrefix.length + 2}) as "tableName"
        from information_schema.tables
        where table_schema = 'public' and table_name like ${`${tablePrefix}\\_%`}
        order by table_name`.pipe(Effect.orDie)

    const tablesFromSql = yield* tablesWithPrefix("from_sql")

    expect(tablesFromSql).toHaveLength(5)
    expect(tablesFromSql).toEqual(yield* tablesWithPrefix("from_migration"))
  }).pipe(Effect.provide(PgliteClient.layer())),
)
