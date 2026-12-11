import { PgClient } from "@effect/sql-pg"
import { expect, it } from "@effect/vitest"
import { Cause, Context, Effect, Layer, Option, Redacted } from "effect"
import { SqlClient } from "effect/sql"
import { Client } from "pg"
import { describe } from "vitest"
import { PgSyncStorage } from "../src/server/pg-sync-storage.ts"
import { SyncStorage } from "../src/server/sync-storage.ts"
import { SyncReactivity } from "../src/server/sync-reactivity.ts"

const postgresUrl = process.env.SYNC_TEST_POSTGRES_URL
const notesForOrganizationOne = { view: { name: "Notes" }, audience: { key: "org_1" } }

const runStatement = (databaseUrl: string, statement: string) =>
  Effect.promise(async () => {
    const adminClient = new Client({ connectionString: databaseUrl })

    await adminClient.connect()
    await adminClient.query(statement)
    await adminClient.end()
  })

const scratchName = (kind: string) => `rowcast_test_${kind}_${Date.now()}_${Math.floor(Math.random() * 1_000_000)}`

const schemaOwnerDatabase = Effect.gen(function* () {
  const adminUrl = postgresUrl ?? "postgres://localhost/postgres"
  const databaseName = scratchName("rights")
  const roleName = scratchName("owner")
  const rolePassword = "rowcast_test_password"
  const databaseUrl = new URL(adminUrl)
  const roleUrl = new URL(adminUrl)

  databaseUrl.pathname = `/${databaseName}`
  roleUrl.pathname = `/${databaseName}`
  roleUrl.username = roleName
  roleUrl.password = rolePassword

  yield* Effect.acquireRelease(runStatement(adminUrl, `create role ${roleName} login password '${rolePassword}'`), () =>
    runStatement(adminUrl, `drop role ${roleName}`),
  )

  yield* Effect.acquireRelease(runStatement(adminUrl, `create database ${databaseName}`), () =>
    runStatement(adminUrl, `drop database ${databaseName} with (force)`),
  )

  yield* runStatement(databaseUrl.toString(), `create schema orders authorization ${roleName}`)

  return Layer.mergeAll(
    PgClient.layer({ url: Redacted.make(roleUrl.toString()), maxConnections: 4 }),
    SyncReactivity.layerMemory,
  )
})

describe.skipIf(postgresUrl === undefined)("PgSyncStorage for a role that owns only its schema", () => {
  it.live(
    "create schema if not exists fails for that role even though the schema exists",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const roleLayer = yield* schemaOwnerDatabase

          const createError = yield* Effect.gen(function* () {
            const sql = yield* SqlClient.SqlClient

            return yield* Effect.flip(sql`create schema if not exists orders`)
          }).pipe(Effect.provide(roleLayer))

          expect(createError.reason._tag).toBe("AuthorizationError")
          expect(String(createError.reason.cause)).toContain("permission denied for database")
        }),
      ),
    30_000,
  )

  it.live(
    "migrates into its own schema with a prefix",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const roleLayer = yield* schemaOwnerDatabase

          const tableNames = yield* Effect.gen(function* () {
            const sql = yield* SqlClient.SqlClient

            const syncStorage = Context.get(
              yield* Layer.build(PgSyncStorage.layerOptions({ schema: "orders", prefix: "sync" })),
              SyncStorage,
            )

            yield* syncStorage.appendChanges({
              changes: [{ ...notesForOrganizationOne, ids: ["note_1"] }],
              clientMutation: Option.none(),
            })

            expect(yield* syncStorage.getLatestVersion(notesForOrganizationOne)).toBe(1)

            const tables = yield* sql<{ readonly tableName: string }>`
              select table_name as "tableName" from information_schema.tables
              where table_schema = 'orders' order by table_name`

            return tables.map(({ tableName }) => tableName)
          }).pipe(Effect.provide(roleLayer))

          expect(tableNames).toEqual([
            "sync_applied_mutations",
            "sync_migrations",
            "sync_mutation_rows",
            "sync_pending_changes",
            "sync_row_versions",
            "sync_version_counters",
          ])
        }),
      ),
    30_000,
  )

  it.live(
    "with the defaults fails with a message that names the missing CREATE right",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const roleLayer = yield* schemaOwnerDatabase

          const defect = yield* Layer.build(PgSyncStorage.layer).pipe(
            Effect.andThen(Effect.die("the default placement migrated")),
            Effect.catchDefect(Effect.succeed),
            Effect.provide(roleLayer),
          )

          expect(Cause.pretty(Cause.die(defect))).toContain(
            'the schema "rowcast" does not exist, and this role lacks the CREATE right on the database',
          )
        }),
      ),
    30_000,
  )
})
