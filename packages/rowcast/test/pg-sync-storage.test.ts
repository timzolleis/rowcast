import { readFileSync } from "node:fs"
import { PgliteClient } from "@effect/sql-pglite"
import { expect, it, layer } from "@effect/vitest"
import { Array, Context, Data, Duration, Effect, Layer, Option, String } from "effect"
import { Migrator, SqlClient } from "effect/sql"
import { TestClock } from "effect/testing"
import { PgSyncStorage } from "../src/server/pg-sync-storage.ts"
import { SyncStorage } from "../src/server/sync-storage.ts"
import { SyncReactivity } from "../src/server/sync-reactivity.ts"
import type { ClientMutation } from "../src/server/sync-storage.ts"
import { firstSyncVersion, SyncVersion } from "../src/sync-version.ts"

class WriteRolledBack extends Data.TaggedError("WriteRolledBack")<{}> {}

const notesForOrganizationOne = { view: { name: "Notes" }, audience: { key: "org_1" } }
const membersForOrganizationOne = { view: { name: "Members" }, audience: { key: "org_1" } }
const clientId = "client_1"

const TestLayer = PgSyncStorage.layer.pipe(
  Layer.provideMerge(Layer.mergeAll(PgliteClient.layer(), SyncReactivity.layerMemory)),
)

const reset = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient

  yield* sql`truncate rowcast.pending_changes, rowcast.version_counters, rowcast.row_versions, rowcast.mutation_rows,
    rowcast.applied_mutations`.pipe(Effect.orDie)
})

const recordNoteChanges = (input: {
  readonly ids: ReadonlyArray<string>
  readonly mutationId: Option.Option<string>
}) =>
  Effect.gen(function* () {
    const syncStorage = yield* SyncStorage

    yield* syncStorage.appendChanges({
      changes: [{ ...notesForOrganizationOne, ids: input.ids }],
      clientMutation: Option.map(input.mutationId, (mutationId): ClientMutation => ({ clientId, mutationId })),
    })
  })

const listNoteVersions = (input: { readonly cursor: number; readonly limit: number }) =>
  Effect.gen(function* () {
    const syncStorage = yield* SyncStorage

    return yield* syncStorage.listRowVersionsAfter({
      ...notesForOrganizationOne,
      cursor: SyncVersion.make(input.cursor),
      limit: input.limit,
    })
  })

const listSettledNoteMutationIds = (input: { readonly cursor: number; readonly frameCursor: number }) =>
  Effect.gen(function* () {
    const syncStorage = yield* SyncStorage

    return yield* syncStorage.listSettledMutationIds({
      ...notesForOrganizationOne,
      clientId,
      cursor: SyncVersion.make(input.cursor),
      frameCursor: SyncVersion.make(input.frameCursor),
    })
  })

layer(TestLayer)("PgSyncStorage", (it) => {
  it.effect("a view and audience without changes is at the first version", () =>
    Effect.gen(function* () {
      yield* reset

      const syncStorage = yield* SyncStorage

      expect(yield* syncStorage.getLatestVersion(notesForOrganizationOne)).toBe(firstSyncVersion)
      expect(yield* listNoteVersions({ cursor: 0, limit: 10 })).toEqual([])
    }),
  )

  it.effect("each changed row gets the next version", () =>
    Effect.gen(function* () {
      yield* reset
      yield* recordNoteChanges({ ids: ["note_1", "note_2"], mutationId: Option.none() })
      yield* recordNoteChanges({ ids: ["note_3"], mutationId: Option.none() })

      const syncStorage = yield* SyncStorage

      expect(yield* listNoteVersions({ cursor: 0, limit: 10 })).toEqual([
        { rowId: "note_1", version: 1 },
        { rowId: "note_2", version: 2 },
        { rowId: "note_3", version: 3 },
      ])
      expect(yield* listNoteVersions({ cursor: 2, limit: 10 })).toEqual([{ rowId: "note_3", version: 3 }])
      expect(yield* syncStorage.getLatestVersion(notesForOrganizationOne)).toBe(3)
    }),
  )

  it.effect("a row changed five times has one version, the newest", () =>
    Effect.gen(function* () {
      yield* reset

      yield* Effect.forEach([1, 2, 3, 4, 5], () => recordNoteChanges({ ids: ["note_1"], mutationId: Option.none() }), {
        discard: true,
      })

      expect(yield* listNoteVersions({ cursor: 0, limit: 10 })).toEqual([{ rowId: "note_1", version: 5 }])
    }),
  )

  it.effect("each view and audience counts its own versions", () =>
    Effect.gen(function* () {
      yield* reset

      const syncStorage = yield* SyncStorage

      yield* syncStorage.appendChanges({
        changes: [
          { ...notesForOrganizationOne, ids: ["note_1"] },
          { ...membersForOrganizationOne, ids: ["member_1", "member_2"] },
        ],
        clientMutation: Option.none(),
      })

      expect(yield* syncStorage.getLatestVersion(notesForOrganizationOne)).toBe(1)
      expect(yield* syncStorage.getLatestVersion(membersForOrganizationOne)).toBe(2)
    }),
  )

  it.effect("changes in a transaction get their versions when it commits", () =>
    Effect.gen(function* () {
      yield* reset

      const sql = yield* SqlClient.SqlClient

      const versionsInsideTransaction = yield* sql.withTransaction(
        Effect.gen(function* () {
          yield* recordNoteChanges({ ids: ["note_1"], mutationId: Option.none() })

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
      const syncStorage = yield* SyncStorage

      yield* sql
        .withTransaction(
          Effect.gen(function* () {
            yield* recordNoteChanges({ ids: ["note_1"], mutationId: Option.none() })

            return yield* new WriteRolledBack()
          }),
        )
        .pipe(Effect.catchTag("WriteRolledBack", () => Effect.void))

      yield* syncStorage.numberLeftoverChanges

      expect(yield* listNoteVersions({ cursor: 0, limit: 10 })).toEqual([])
    }),
  )

  it.effect("a committed change whose numbering never ran is numbered as a leftover", () =>
    Effect.gen(function* () {
      yield* reset

      const sql = yield* SqlClient.SqlClient
      const syncStorage = yield* SyncStorage

      yield* sql`insert into rowcast.pending_changes (view_name, audience_key, row_id)
        values ('Notes', 'org_1', 'note_1')`.pipe(Effect.orDie)

      expect(yield* listNoteVersions({ cursor: 0, limit: 10 })).toEqual([])

      yield* syncStorage.numberLeftoverChanges

      expect(yield* listNoteVersions({ cursor: 0, limit: 10 })).toEqual([{ rowId: "note_1", version: 1 }])
    }),
  )

  it.effect("a change whose numbering fails after commit is recorded, and numbered as a leftover later", () =>
    Effect.gen(function* () {
      yield* reset

      const sql = yield* SqlClient.SqlClient
      const syncStorage = yield* SyncStorage

      yield* sql`alter table rowcast.version_counters rename to version_counters_away`.pipe(Effect.orDie)
      yield* recordNoteChanges({ ids: ["note_1"], mutationId: Option.none() })
      yield* sql`alter table rowcast.version_counters_away rename to version_counters`.pipe(Effect.orDie)

      const versionsBeforeUpkeep = yield* listNoteVersions({ cursor: 0, limit: 10 })

      yield* syncStorage.numberLeftoverChanges

      expect(versionsBeforeUpkeep).toEqual([])
      expect(yield* listNoteVersions({ cursor: 0, limit: 10 })).toEqual([{ rowId: "note_1", version: 1 }])
    }),
  )

  it.effect("a write is confirmed in the frame that brings its last row", () =>
    Effect.gen(function* () {
      yield* reset
      yield* recordNoteChanges({ ids: ["note_1", "note_2"], mutationId: Option.some("write_1") })

      expect(yield* listSettledNoteMutationIds({ cursor: 0, frameCursor: 1 })).toEqual([])
      expect(yield* listSettledNoteMutationIds({ cursor: 1, frameCursor: 2 })).toEqual(["write_1"])
    }),
  )

  it.effect("a confirmation follows its row when a later write moves the row", () =>
    Effect.gen(function* () {
      yield* reset
      yield* recordNoteChanges({ ids: ["note_1"], mutationId: Option.some("write_1") })
      yield* recordNoteChanges({ ids: ["note_2"], mutationId: Option.none() })
      yield* recordNoteChanges({ ids: ["note_1"], mutationId: Option.none() })

      expect(yield* listNoteVersions({ cursor: 0, limit: 1 })).toEqual([{ rowId: "note_2", version: 2 }])
      expect(yield* listSettledNoteMutationIds({ cursor: 0, frameCursor: 2 })).toEqual([])
      expect(yield* listNoteVersions({ cursor: 2, limit: 1 })).toEqual([{ rowId: "note_1", version: 3 }])
      expect(yield* listSettledNoteMutationIds({ cursor: 2, frameCursor: 3 })).toEqual(["write_1"])
    }),
  )

  it.effect("a write is confirmed only to the client that made it", () =>
    Effect.gen(function* () {
      yield* reset

      const syncStorage = yield* SyncStorage

      yield* syncStorage.appendChanges({
        changes: [{ ...notesForOrganizationOne, ids: ["note_1"] }],
        clientMutation: Option.some({ clientId: "client_2", mutationId: "write_9" }),
      })

      expect(yield* listSettledNoteMutationIds({ cursor: 0, frameCursor: 1 })).toEqual([])
    }),
  )

  it.effect("a finished write lists the views and audiences it changed", () =>
    Effect.gen(function* () {
      yield* reset

      const syncStorage = yield* SyncStorage

      yield* recordNoteChanges({ ids: ["note_1"], mutationId: Option.some("write_1") })
      yield* syncStorage.insertAppliedMutation({ clientId, mutationId: "write_1" })
      yield* syncStorage.insertAppliedMutation({ clientId, mutationId: "write_2" })
      yield* recordNoteChanges({ ids: ["note_2"], mutationId: Option.some("write_3") })

      expect(
        yield* syncStorage.listAppliedMutations({ clientId, mutationIds: ["write_1", "write_2", "write_3"] }),
      ).toEqual([
        { mutationId: "write_1", changedViewAudiences: [{ viewName: "Notes", audienceKey: "org_1" }] },
        { mutationId: "write_2", changedViewAudiences: [] },
      ])
    }),
  )

  it.effect("row versions older than the retention are deleted", () =>
    Effect.gen(function* () {
      yield* reset

      const syncStorage = yield* SyncStorage

      yield* recordNoteChanges({ ids: ["note_1"], mutationId: Option.none() })
      yield* TestClock.adjust("31 days")
      yield* recordNoteChanges({ ids: ["note_2"], mutationId: Option.none() })
      yield* syncStorage.deleteRecordsOlderThan(Duration.days(30))

      expect(yield* listNoteVersions({ cursor: 0, limit: 10 })).toEqual([{ rowId: "note_2", version: 2 }])
    }),
  )

  it.effect("versions from 10 up are listed in number order", () =>
    Effect.gen(function* () {
      yield* reset

      const noteIds = Array.makeBy(12, (noteIndex) => `note_${noteIndex + 1}`)

      yield* Effect.forEach(noteIds, (noteId) => recordNoteChanges({ ids: [noteId], mutationId: Option.none() }), {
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

  it.effect("finished writes from 10 up end at the newest sequence", () =>
    Effect.gen(function* () {
      yield* reset

      const syncStorage = yield* SyncStorage
      const mutationIds = Array.makeBy(12, (writeIndex) => `write_${writeIndex + 1}`)

      yield* Effect.forEach(mutationIds, (mutationId) => syncStorage.insertAppliedMutation({ clientId, mutationId }), {
        discard: true,
      })

      const newlyFinished = yield* syncStorage.listAppliedMutationsAfter({ clientId, sequence: 0 })

      expect(newlyFinished.appliedMutations.map(({ mutationId }) => mutationId)).toEqual(mutationIds)
      expect(newlyFinished.sequence).toBe(yield* syncStorage.getAppliedMutationSequence(clientId))
    }),
  )

  it.effect("the migrations create the sync tables in the schema rowcast", () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient

      const tables = yield* sql<{ readonly tableName: string }>`
        select table_name as "tableName" from information_schema.tables
        where table_schema = 'rowcast'
        order by table_name`.pipe(Effect.orDie)

      expect(tables.map(({ tableName }) => tableName)).toEqual([
        "applied_mutations",
        "migrations",
        "mutation_rows",
        "pending_changes",
        "row_versions",
        "version_counters",
      ])
    }),
  )

  it.effect("the migrations put nothing in public", () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient

      const objectsInPublic = yield* sql<{ readonly name: string }>`
        select relname as "name" from pg_class
        join pg_namespace on pg_namespace.oid = pg_class.relnamespace
        where pg_namespace.nspname = 'public'`.pipe(Effect.orDie)

      expect(objectsInPublic).toEqual([])
    }),
  )
})

const createTablesBeforeMutations = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient

  yield* sql`create table sync_pending_changes (
    id bigserial primary key, view_name text not null, audience_key text not null, row_id text not null,
    client_id text, write_id text)`
  yield* sql`create index sync_pending_changes_view_audience on sync_pending_changes (view_name, audience_key)`
  yield* sql`create table sync_version_counters (
    view_name text not null, audience_key text not null, latest_version bigint not null,
    purged_version bigint not null default 0, primary key (view_name, audience_key))`
  yield* sql`create table sync_row_versions (
    view_name text not null, audience_key text not null, row_id text not null, version bigint not null,
    changed_at timestamptz not null, primary key (view_name, audience_key, row_id),
    unique (view_name, audience_key, version))`
  yield* sql`create table sync_write_rows (
    client_id text not null, write_id text not null, view_name text not null, audience_key text not null,
    row_id text not null, recorded_at timestamptz not null,
    primary key (client_id, write_id, view_name, audience_key, row_id))`
  yield* sql`create table sync_finished_writes (
    sequence bigserial not null, client_id text not null, write_id text not null,
    finished_at timestamptz not null, primary key (client_id, write_id))`

  yield* sql`insert into sync_version_counters values ('Notes', 'org_1', 1, 0)`
  yield* sql`insert into sync_row_versions values ('Notes', 'org_1', 'note_1', 1, now())`
  yield* sql`insert into sync_write_rows values ('client_1', 'write_1', 'Notes', 'org_1', 'note_1', now())`
  yield* sql`insert into sync_finished_writes (client_id, write_id, finished_at) values ('client_1', 'write_1', now())`
})

it.effect(
  "a database from before the mutation rename, placed in public with the prefix sync, keeps its applied mutations",
  () =>
    Effect.gen(function* () {
      yield* Migrator.make({})({
        loader: Migrator.fromRecord({ "0001_create_tables": createTablesBeforeMutations }),
        table: "sync_migrations",
      }).pipe(Effect.orDie)

      const syncStorage = Context.get(
        yield* Layer.build(PgSyncStorage.layerOptions({ schema: "public", prefix: "sync" })),
        SyncStorage,
      )

      expect(yield* syncStorage.listAppliedMutations({ clientId, mutationIds: ["write_1"] })).toEqual([
        { mutationId: "write_1", changedViewAudiences: [{ viewName: "Notes", audienceKey: "org_1" }] },
      ])
      expect(
        yield* syncStorage.listSettledMutationIds({
          ...notesForOrganizationOne,
          clientId,
          cursor: firstSyncVersion,
          frameCursor: SyncVersion.make(1),
        }),
      ).toEqual(["write_1"])
      expect(yield* syncStorage.getAppliedMutationSequence(clientId)).toBe(1)

      yield* syncStorage.insertAppliedMutation({ clientId, mutationId: "write_2" })

      expect(yield* syncStorage.getAppliedMutationSequence(clientId)).toBe(2)
    }).pipe(Effect.scoped, Effect.provide(Layer.mergeAll(PgliteClient.layer(), SyncReactivity.layerMemory))),
)

it("a placement that Postgres would cut or read as a qualified name is refused when the layer is made", () => {
  expect(() => PgSyncStorage.layerOptions({ schema: "app.sync" })).toThrow("lowercase letters")
  expect(() => PgSyncStorage.layerStorage({ prefix: "a_prefix_far_too_long_for_postgres_names" })).toThrow("63 bytes")
  expect(() => PgSyncStorage.layerMigrations({ schema: "Rowcast" })).toThrow("lowercase letters")
})

it.effect("with a schema, a prefix and a client that transforms names, storage keeps its own tables and columns", () =>
  Effect.gen(function* () {
    const sql = (yield* SqlClient.SqlClient).withoutTransforms()
    const syncStorage = yield* SyncStorage

    yield* syncStorage.appendChanges({
      changes: [{ ...notesForOrganizationOne, ids: ["note_1"] }],
      clientMutation: Option.none(),
    })

    const tables = yield* sql<{ readonly table_name: string }>`
      select table_name from information_schema.tables
      where table_schema = 'app_sync'
      order by table_name`.pipe(Effect.orDie)

    expect(tables.map((table) => table.table_name)).toContain("rowcast_row_versions")
    expect(tables.map((table) => table.table_name)).toContain("rowcast_migrations")

    expect(
      yield* syncStorage.listRowVersionsAfter({ ...notesForOrganizationOne, cursor: firstSyncVersion, limit: 10 }),
    ).toEqual([{ rowId: "note_1", version: 1 }])
  }).pipe(
    Effect.provide(
      PgSyncStorage.layerOptions({ schema: "app_sync", prefix: "rowcast" }).pipe(
        Layer.provideMerge(
          Layer.mergeAll(
            PgliteClient.layer({ transformQueryNames: String.snakeToCamel, transformResultNames: String.snakeToCamel }),
            SyncReactivity.layerMemory,
          ),
        ),
      ),
    ),
  ),
)

const readmeMoveSql = Effect.sync(() => {
  const readme = readFileSync(new URL("../../../README.md", import.meta.url), "utf8")
  const moveSql = /```sql\n([\s\S]*?)```/.exec(readme)?.[1]

  if (moveSql === undefined) throw new Error("the README has no sql block")

  return moveSql
})

it.effect("a database from before the schema rowcast, moved with the README's SQL, keeps its rows", () =>
  Effect.gen(function* () {
    const pgliteClient = yield* PgliteClient.PgliteClient
    const moveSql = yield* readmeMoveSql

    yield* Migrator.make({})({
      loader: Migrator.fromRecord({ "0001_create_tables": createTablesBeforeMutations }),
      table: "sync_migrations",
    }).pipe(Effect.orDie)

    yield* Effect.promise(() => pgliteClient.pglite.exec(moveSql))

    const objectsInPublic = yield* pgliteClient<{ readonly name: string }>`
      select relname as "name" from pg_class
      join pg_namespace on pg_namespace.oid = pg_class.relnamespace
      where pg_namespace.nspname = 'public'`.pipe(Effect.orDie)

    const syncStorage = Context.get(yield* Layer.build(PgSyncStorage.layer), SyncStorage)

    expect(objectsInPublic).toEqual([])
    expect(yield* syncStorage.getLatestVersion(notesForOrganizationOne)).toBe(1)
    expect(yield* syncStorage.listAppliedMutations({ clientId, mutationIds: ["write_1"] })).toEqual([
      { mutationId: "write_1", changedViewAudiences: [{ viewName: "Notes", audienceKey: "org_1" }] },
    ])

    yield* syncStorage.insertAppliedMutation({ clientId, mutationId: "write_2" })

    expect(yield* syncStorage.getAppliedMutationSequence(clientId)).toBe(2)
  }).pipe(Effect.scoped, Effect.provide(Layer.mergeAll(PgliteClient.layer(), SyncReactivity.layerMemory))),
)

const syncStorageInSchema = (schema: string) =>
  Effect.map(Layer.build(PgSyncStorage.layerOptions({ schema })), Context.get(SyncStorage))

it.effect("two storages in one database, each in its own schema, do not touch each other's rows", () =>
  Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient
    const ordersStorage = yield* syncStorageInSchema("rowcast_orders")
    const billingStorage = yield* syncStorageInSchema("rowcast_billing")

    yield* ordersStorage.appendChanges({
      changes: [{ ...notesForOrganizationOne, ids: ["note_1", "note_2"] }],
      clientMutation: Option.some({ clientId, mutationId: "mutation_1" }),
    })
    yield* ordersStorage.insertAppliedMutation({ clientId, mutationId: "mutation_1" })

    const billingRowCounts = yield* sql<{ readonly rowCount: number }>`
      select (select count(*) from rowcast_billing.pending_changes)::int
        + (select count(*) from rowcast_billing.version_counters)::int
        + (select count(*) from rowcast_billing.row_versions)::int
        + (select count(*) from rowcast_billing.mutation_rows)::int
        + (select count(*) from rowcast_billing.applied_mutations)::int as "rowCount"`.pipe(Effect.orDie)

    expect(yield* ordersStorage.getLatestVersion(notesForOrganizationOne)).toBe(2)
    expect(yield* ordersStorage.getAppliedMutationSequence(clientId)).toBe(1)
    expect(billingRowCounts).toEqual([{ rowCount: 0 }])
    expect(yield* billingStorage.getLatestVersion(notesForOrganizationOne)).toBe(firstSyncVersion)
    expect(yield* billingStorage.getAppliedMutationSequence(clientId)).toBe(0)
  }).pipe(Effect.scoped, Effect.provide(Layer.mergeAll(PgliteClient.layer(), SyncReactivity.layerMemory))),
)
