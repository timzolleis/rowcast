import { PgClient } from "@effect/sql-pg"
import { expect, it } from "@effect/vitest"
import { Array, Context, Effect, Layer, Queue, Redacted } from "effect"
import { Client } from "pg"
import { describe } from "vitest"
import type { Reactivity } from "effect/reactivity"
import { PgSyncReactivity } from "../src/server/pg-sync-reactivity.ts"
import type { SyncTablePlacementOptions } from "../src/server/sync-table-placement.ts"
import { everyStreamSyncKey, SyncReactivity, viewAudienceSyncKey } from "../src/server/sync-reactivity.ts"

const postgresUrl = process.env.SYNC_TEST_POSTGRES_URL
const notesForOrganizationOne = viewAudienceSyncKey({ viewName: "Notes", audienceKey: "org_1" })
const doneMarkerKey = viewAudienceSyncKey({ viewName: "Marker", audienceKey: "done" })

const runStatement = (databaseUrl: string, statement: string) =>
  Effect.promise(async () => {
    const adminClient = new Client({ connectionString: databaseUrl })

    await adminClient.connect()
    await adminClient.query(statement)
    await adminClient.end()
  })

const scratchDatabaseUrl = Effect.gen(function* () {
  const databaseName = `rowcast_test_reactivity_${Date.now()}_${Math.floor(Math.random() * 1_000_000)}`
  const adminUrl = postgresUrl ?? "postgres://localhost/postgres"
  const databaseUrl = new URL(adminUrl)

  databaseUrl.pathname = `/${databaseName}`

  yield* Effect.acquireRelease(runStatement(adminUrl, `create database ${databaseName}`), () =>
    runStatement(adminUrl, `drop database ${databaseName} with (force)`),
  )

  return databaseUrl.toString()
})

const serverSyncReactivity = (databaseUrl: string, placement: SyncTablePlacementOptions = {}) =>
  Effect.map(
    Layer.build(
      PgSyncReactivity.layerOptions(placement).pipe(
        Layer.provide(PgClient.layer({ url: Redacted.make(databaseUrl), maxConnections: 4 })),
      ),
    ),
    Context.get(SyncReactivity),
  )

const twoServers = Effect.gen(function* () {
  const databaseUrl = yield* scratchDatabaseUrl
  const firstServer = yield* serverSyncReactivity(databaseUrl)
  const secondServer = yield* serverSyncReactivity(databaseUrl)

  return { databaseUrl, firstServer, secondServer }
})

const invalidatedKeys = (reactivity: Reactivity.Reactivity, keys: ReadonlyArray<string>) =>
  Effect.gen(function* () {
    const invalidations = yield* Queue.unbounded<string>()

    yield* Effect.acquireRelease(
      Effect.sync(() =>
        keys.map((key) =>
          reactivity.registerUnsafe([key], () => {
            Queue.offerUnsafe(invalidations, key)
          }),
        ),
      ),
      (unregisters) => Effect.sync(() => unregisters.forEach((unregister) => unregister())),
    )

    return invalidations
  })

const takeUntilMarker = (invalidations: Queue.Dequeue<string>, takenKeys: ReadonlyArray<string> = []) =>
  Effect.flatMap(Queue.take(invalidations), (key): Effect.Effect<ReadonlyArray<string>> =>
    key === doneMarkerKey ? Effect.succeed([...takenKeys, key]) : takeUntilMarker(invalidations, [...takenKeys, key]),
  )

describe.skipIf(postgresUrl === undefined)("PgSyncReactivity", () => {
  it.live(
    "an invalidation on one server runs a handler on another server",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const { firstServer, secondServer } = yield* twoServers
          const secondInvalidations = yield* invalidatedKeys(secondServer, [notesForOrganizationOne])

          yield* firstServer.invalidate([notesForOrganizationOne])

          expect(yield* Queue.take(secondInvalidations)).toEqual(notesForOrganizationOne)
        }),
      ),
    30_000,
  )

  it.live(
    "invalidateUnsafe and mutation on one server run handlers on another server",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const { firstServer, secondServer } = yield* twoServers

          const secondInvalidations = yield* invalidatedKeys(secondServer, [notesForOrganizationOne, doneMarkerKey])

          firstServer.invalidateUnsafe([notesForOrganizationOne])

          expect(yield* Queue.take(secondInvalidations)).toEqual(notesForOrganizationOne)

          yield* firstServer.mutation([doneMarkerKey], Effect.void)

          expect(yield* Queue.take(secondInvalidations)).toEqual(doneMarkerKey)
        }),
      ),
    30_000,
  )

  it.live(
    "the invalidating server's own handler runs once",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const { firstServer, secondServer } = yield* twoServers
          const firstInvalidations = yield* invalidatedKeys(firstServer, [notesForOrganizationOne, doneMarkerKey])

          yield* firstServer.invalidate([notesForOrganizationOne])
          yield* secondServer.invalidate([doneMarkerKey])

          expect(yield* takeUntilMarker(firstInvalidations)).toEqual([notesForOrganizationOne, doneMarkerKey])
        }),
      ),
    30_000,
  )

  it.live(
    "an invalidation reaches only the servers with the same placement",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const { databaseUrl, firstServer, secondServer } = yield* twoServers
          const firstOrdersServer = yield* serverSyncReactivity(databaseUrl, { schema: "rowcast_orders" })
          const secondOrdersServer = yield* serverSyncReactivity(databaseUrl, { schema: "rowcast_orders" })
          const secondInvalidations = yield* invalidatedKeys(secondServer, [notesForOrganizationOne, doneMarkerKey])
          const secondOrdersInvalidations = yield* invalidatedKeys(secondOrdersServer, [notesForOrganizationOne])

          yield* firstOrdersServer.invalidate([notesForOrganizationOne])

          expect(yield* Queue.take(secondOrdersInvalidations)).toEqual(notesForOrganizationOne)

          yield* firstServer.invalidate([doneMarkerKey])

          expect(yield* takeUntilMarker(secondInvalidations)).toEqual([doneMarkerKey])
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

          const manyKeys = Array.makeBy(2000, (keyIndex) =>
            viewAudienceSyncKey({ viewName: "Notizen", audienceKey: `organisation_ä_${keyIndex}` }),
          )

          const secondInvalidations = yield* invalidatedKeys(secondServer, [...manyKeys, doneMarkerKey])

          yield* firstServer.invalidate([...manyKeys, doneMarkerKey])

          expect(yield* takeUntilMarker(secondInvalidations)).toEqual([...manyKeys, doneMarkerKey])
        }),
      ),
    30_000,
  )

  it.live(
    "after the LISTEN connection drops, the server reconnects and invalidates every stream",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const { databaseUrl, firstServer, secondServer } = yield* twoServers

          const secondInvalidations = yield* invalidatedKeys(secondServer, [
            everyStreamSyncKey,
            notesForOrganizationOne,
          ])

          yield* runStatement(
            databaseUrl,
            `select pg_terminate_backend(pid) from pg_stat_activity
             where datname = current_database() and pid <> pg_backend_pid() and query like 'LISTEN%'`,
          )

          expect(yield* Queue.take(secondInvalidations)).toEqual(everyStreamSyncKey)

          yield* firstServer.invalidate([notesForOrganizationOne])

          expect(yield* Queue.take(secondInvalidations)).toEqual(notesForOrganizationOne)
        }),
      ),
    30_000,
  )
})
