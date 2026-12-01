import { PgClient } from "@effect/sql-pg"
import { expect, it } from "@effect/vitest"
import { Array, Context, Effect, Equal, Layer, PubSub, Redacted } from "effect"
import { Client } from "pg"
import { describe } from "vitest"
import { PgSyncWake } from "../src/server/pg-sync-wake.ts"
import { everyStreamWakeKey, SyncWake, viewAudienceWakeKey } from "../src/server/sync-wake.ts"
import type { SyncWakeKey } from "../src/server/sync-wake.ts"

const postgresUrl = process.env.SYNC_TEST_POSTGRES_URL
const notesForOrganizationOne = viewAudienceWakeKey({ viewName: "Notes", audienceKey: "org_1" })
const doneMarkerKey = viewAudienceWakeKey({ viewName: "Marker", audienceKey: "done" })

const runStatement = (databaseUrl: string, statement: string) =>
  Effect.promise(async () => {
    const adminClient = new Client({ connectionString: databaseUrl })

    await adminClient.connect()
    await adminClient.query(statement)
    await adminClient.end()
  })

const scratchDatabaseUrl = Effect.gen(function* () {
  const databaseName = `rowcast_test_wake_${Date.now()}_${Math.floor(Math.random() * 1_000_000)}`
  const adminUrl = postgresUrl ?? "postgres://localhost/postgres"
  const databaseUrl = new URL(adminUrl)

  databaseUrl.pathname = `/${databaseName}`

  yield* Effect.acquireRelease(runStatement(adminUrl, `create database ${databaseName}`), () =>
    runStatement(adminUrl, `drop database ${databaseName} with (force)`),
  )

  return databaseUrl.toString()
})

const serverSyncWake = (databaseUrl: string) =>
  Effect.map(
    Layer.build(
      PgSyncWake.layer.pipe(Layer.provide(PgClient.layer({ url: Redacted.make(databaseUrl), maxConnections: 4 }))),
    ),
    Context.get(SyncWake),
  )

const twoServers = Effect.gen(function* () {
  const databaseUrl = yield* scratchDatabaseUrl
  const firstServer = yield* serverSyncWake(databaseUrl)
  const secondServer = yield* serverSyncWake(databaseUrl)

  return { databaseUrl, firstServer, secondServer }
})

const takeUntilMarker = (wakeKeys: PubSub.Subscription<SyncWakeKey>, takenKeys: ReadonlyArray<SyncWakeKey> = []) =>
  Effect.flatMap(PubSub.take(wakeKeys), (wakeKey): Effect.Effect<ReadonlyArray<SyncWakeKey>> =>
    Equal.equals(wakeKey, doneMarkerKey)
      ? Effect.succeed([...takenKeys, wakeKey])
      : takeUntilMarker(wakeKeys, [...takenKeys, wakeKey]),
  )

describe.skipIf(postgresUrl === undefined)("PgSyncWake", () => {
  it.live(
    "a notify on one server wakes a subscriber on another server",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const { firstServer, secondServer } = yield* twoServers
          const secondWakeKeys = yield* secondServer.subscribe

          yield* firstServer.notify([notesForOrganizationOne])

          expect(yield* PubSub.take(secondWakeKeys)).toEqual(notesForOrganizationOne)
        }),
      ),
    30_000,
  )

  it.live(
    "the notifying server's own subscriber gets the key once",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const { firstServer, secondServer } = yield* twoServers
          const firstWakeKeys = yield* firstServer.subscribe

          yield* firstServer.notify([notesForOrganizationOne])
          yield* secondServer.notify([doneMarkerKey])

          expect(yield* takeUntilMarker(firstWakeKeys)).toEqual([notesForOrganizationOne, doneMarkerKey])
        }),
      ),
    30_000,
  )

  it.live(
    "a key list above the payload limit arrives complete",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const { firstServer, secondServer } = yield* twoServers
          const secondWakeKeys = yield* secondServer.subscribe

          const manyKeys = Array.makeBy(2000, (keyIndex) =>
            viewAudienceWakeKey({ viewName: "Notizen", audienceKey: `organisation_ä_${keyIndex}` }),
          )

          yield* firstServer.notify([...manyKeys, doneMarkerKey])

          expect(yield* takeUntilMarker(secondWakeKeys)).toEqual([...manyKeys, doneMarkerKey])
        }),
      ),
    30_000,
  )

  it.live(
    "after the LISTEN connection drops, the server reconnects and wakes every stream",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const { databaseUrl, firstServer, secondServer } = yield* twoServers
          const secondWakeKeys = yield* secondServer.subscribe

          yield* runStatement(
            databaseUrl,
            `select pg_terminate_backend(pid) from pg_stat_activity
             where datname = current_database() and pid <> pg_backend_pid() and query like 'LISTEN%'`,
          )

          expect(yield* PubSub.take(secondWakeKeys)).toEqual(everyStreamWakeKey)

          yield* firstServer.notify([notesForOrganizationOne])

          expect(yield* PubSub.take(secondWakeKeys)).toEqual(notesForOrganizationOne)
        }),
      ),
    30_000,
  )
})
