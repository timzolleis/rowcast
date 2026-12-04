import { Array, Data, DateTime, Effect, Layer, Option, Order, Schema } from "effect"
import { SqlClient, SqlSchema } from "effect/sql"
import type { SqlError } from "effect/sql"
import { SyncStore, SyncStoreError } from "./sync-store.ts"
import type { Feed, FeedChange, FinishedWrite } from "./sync-store.ts"
import { clientWakeKey, SyncWake, viewAudienceWakeKey } from "./sync-wake.ts"
import { SyncVersion } from "../sync-version.ts"

export type PgSyncStoreOptions = {
  /** Starts the name of each table: `sync` by default, so `sync_row_versions` and so on. */
  readonly tablePrefix?: string | undefined
}

type WriteRowRecord = {
  readonly client_id: string
  readonly write_id: string
  readonly view_name: string
  readonly audience_key: string
  readonly row_id: string
  readonly recorded_at: Date
}

type PendingChangeRecord = {
  readonly view_name: string
  readonly audience_key: string
  readonly row_id: string
  readonly client_id: string | null
  readonly write_id: string | null
}

const defaultTablePrefix = "sync"

const isTablePrefix = Schema.is(Schema.String.check(Schema.isPattern(/^[a-z_][a-z0-9_]{0,27}$/)))

export class TablePrefixRefused extends Data.TaggedError("TablePrefixRefused")<{ readonly tablePrefix: string }> {
  override readonly message = "A table prefix is lowercase letters, digits and underscores, at most 28 characters."
}

const SyncVersionFromText = Schema.NumberFromString.pipe(Schema.decodeTo(SyncVersion))

const FeedRecord = Schema.Struct({ viewName: Schema.String, audienceKey: Schema.String })

const tableNames = (options?: PgSyncStoreOptions) => {
  const tablePrefix = options?.tablePrefix ?? defaultTablePrefix

  if (!isTablePrefix(tablePrefix)) throw new TablePrefixRefused({ tablePrefix })

  return {
    pendingChanges: `${tablePrefix}_pending_changes`,
    pendingChangesIndex: `${tablePrefix}_pending_changes_view_audience`,
    versionCounters: `${tablePrefix}_version_counters`,
    rowVersions: `${tablePrefix}_row_versions`,
    writeRows: `${tablePrefix}_write_rows`,
    finishedWrites: `${tablePrefix}_finished_writes`,
  }
}

const schemaStatements = (options?: PgSyncStoreOptions): ReadonlyArray<string> => {
  const tables = tableNames(options)

  return [
    `create table if not exists ${tables.pendingChanges} (
  id bigserial primary key,
  view_name text not null,
  audience_key text not null,
  row_id text not null,
  client_id text,
  write_id text
)`,
    `create index if not exists ${tables.pendingChangesIndex}
  on ${tables.pendingChanges} (view_name, audience_key)`,
    `create table if not exists ${tables.versionCounters} (
  view_name text not null,
  audience_key text not null,
  latest_version bigint not null,
  purged_version bigint not null default 0,
  primary key (view_name, audience_key)
)`,
    `create table if not exists ${tables.rowVersions} (
  view_name text not null,
  audience_key text not null,
  row_id text not null,
  version bigint not null,
  changed_at timestamptz not null,
  primary key (view_name, audience_key, row_id),
  unique (view_name, audience_key, version)
)`,
    `create table if not exists ${tables.writeRows} (
  client_id text not null,
  write_id text not null,
  view_name text not null,
  audience_key text not null,
  row_id text not null,
  recorded_at timestamptz not null,
  primary key (client_id, write_id, view_name, audience_key, row_id)
)`,
    `create table if not exists ${tables.finishedWrites} (
  sequence bigserial not null,
  client_id text not null,
  write_id text not null,
  finished_at timestamptz not null,
  primary key (client_id, write_id)
)`,
  ]
}

/** The tables as SQL, for a migration tool of your own. Every statement is `if not exists`. */
const schemaSql = (options?: PgSyncStoreOptions): string =>
  schemaStatements(options)
    .map((statement) => `${statement};\n`)
    .join("\n")

/** Creates the tables, as one step of your `Migrator` or deploy. Every statement is `if not exists`. */
const migration = (options?: PgSyncStoreOptions): Effect.Effect<void, SqlError.SqlError, SqlClient.SqlClient> => {
  const statements = schemaStatements(options)

  return Effect.flatMap(Effect.service(SqlClient.SqlClient), (sql) =>
    Effect.forEach(statements, (statement) => sql.unsafe(statement), { discard: true }),
  )
}

const feedOrder = Order.combine(
  Order.mapInput(Order.String, (feed: Feed) => feed.viewName),
  Order.mapInput(Order.String, (feed: Feed) => feed.audienceKey),
)

const makeStore = (options?: PgSyncStoreOptions) =>
  Effect.gen(function* () {
    const sql = (yield* SqlClient.SqlClient).withoutTransforms()
    const syncWake = yield* SyncWake
    const tables = tableNames(options)
    const pendingChangesTable = sql(tables.pendingChanges)
    const versionCountersTable = sql(tables.versionCounters)
    const rowVersionsTable = sql(tables.rowVersions)
    const writeRowsTable = sql(tables.writeRows)
    const finishedWritesTable = sql(tables.finishedWrites)

    const raiseLatestVersion = SqlSchema.findOne({
      Request: Schema.Struct({ ...FeedRecord.fields, rowCount: Schema.Number }),
      Result: Schema.Struct({ latestVersion: SyncVersionFromText }),
      execute: (input) => sql`
        insert into ${versionCountersTable} (view_name, audience_key, latest_version)
        values (${input.viewName}, ${input.audienceKey}, ${input.rowCount})
        on conflict (view_name, audience_key)
        do update set latest_version = ${versionCountersTable}.latest_version + ${input.rowCount}
        returning latest_version::text as "latestVersion"`,
    })

    const findVersionCounter = SqlSchema.findOneOption({
      Request: FeedRecord,
      Result: Schema.Struct({ latest: SyncVersionFromText, oldest: SyncVersionFromText }),
      execute: (feed) => sql`
        select latest_version::text as "latest", purged_version::text as "oldest"
        from ${versionCountersTable}
        where view_name = ${feed.viewName} and audience_key = ${feed.audienceKey}`,
    })

    const findChangesAfter = SqlSchema.findAll({
      Request: Schema.Struct({ ...FeedRecord.fields, cursor: SyncVersion, limit: Schema.Number }),
      Result: Schema.Struct({ rowId: Schema.String, version: SyncVersionFromText }),
      execute: (input) => sql`
        select row_id as "rowId", version::text as "version" from ${rowVersionsTable}
        where view_name = ${input.viewName}
          and audience_key = ${input.audienceKey}
          and version > ${input.cursor}
        order by ${rowVersionsTable}.version asc
        limit ${input.limit}`,
    })

    const findFinishedWritesAfter = SqlSchema.findAll({
      Request: Schema.Struct({ clientId: Schema.String, position: Schema.Number }),
      Result: Schema.Struct({ writeId: Schema.String, position: Schema.NumberFromString }),
      execute: (input) => sql`
        select write_id as "writeId", sequence::text as "position" from ${finishedWritesTable}
        where client_id = ${input.clientId} and sequence > ${input.position}
        order by ${finishedWritesTable}.sequence`,
    })

    const findLatestPosition = SqlSchema.findOne({
      Request: Schema.String,
      Result: Schema.Struct({ position: Schema.NumberFromString }),
      execute: (clientId) => sql`
        select coalesce(max(sequence), 0)::text as "position" from ${finishedWritesTable}
        where client_id = ${clientId}`,
    })

    // Changes wait in pending_changes until their transaction commits; then one short transaction per feed
    // gives them versions. Writers never wait on a feed's counter while their own transaction is open.
    const versionPending = (feed: Feed) =>
      sql
        .withTransaction(
          Effect.gen(function* () {
            yield* raiseLatestVersion({ ...feed, rowCount: 0 })

            const pendingChanges = yield* sql<{
              readonly rowId: string
              readonly clientId: string | null
              readonly writeId: string | null
            }>`
              delete from ${pendingChangesTable}
              where view_name = ${feed.viewName} and audience_key = ${feed.audienceKey}
              returning row_id as "rowId", client_id as "clientId", write_id as "writeId"`

            const rowIds = Array.dedupe(pendingChanges.map(({ rowId }) => rowId))

            if (!Array.isReadonlyArrayNonEmpty(rowIds)) return false

            const { latestVersion } = yield* raiseLatestVersion({ ...feed, rowCount: rowIds.length })
            const changedAt = DateTime.toDateUtc(yield* DateTime.now)

            yield* sql`
              insert into ${rowVersionsTable} ${sql.insert(
                Array.map(rowIds, (rowId, rowIndex) => ({
                  view_name: feed.viewName,
                  audience_key: feed.audienceKey,
                  row_id: rowId,
                  version: latestVersion - rowIds.length + rowIndex + 1,
                  changed_at: changedAt,
                })),
              )}
              on conflict (view_name, audience_key, row_id)
              do update set version = excluded.version, changed_at = excluded.changed_at`

            const writeRows: ReadonlyArray<WriteRowRecord> = Array.getSomes(
              pendingChanges.map(({ rowId, clientId, writeId }) =>
                clientId === null || writeId === null
                  ? Option.none()
                  : Option.some({
                      client_id: clientId,
                      write_id: writeId,
                      view_name: feed.viewName,
                      audience_key: feed.audienceKey,
                      row_id: rowId,
                      recorded_at: changedAt,
                    }),
              ),
            )

            if (!Array.isReadonlyArrayNonEmpty(writeRows)) return true

            yield* sql`insert into ${writeRowsTable} ${sql.insert(writeRows)} on conflict do nothing`

            return true
          }),
        )
        .pipe(
          SyncStoreError.wrap,
          Effect.flatMap((versioned) => (versioned ? syncWake.notify([viewAudienceWakeKey(feed)]) : Effect.void)),
        )

    const versionPendingAfterCommit = (feed: Feed) =>
      versionPending(feed).pipe(
        Effect.catch((error) =>
          Effect.logWarning("rowcast: versioning changes after commit failed, SyncMaintenance settles them", error),
        ),
      )

    const pendingChangeRecords = (input: {
      readonly change: FeedChange
      readonly clientId: string | null
      readonly writeId: string | null
    }): ReadonlyArray<PendingChangeRecord> =>
      Array.dedupe(input.change.rowIds).map((rowId) => ({
        view_name: input.change.viewName,
        audience_key: input.change.audienceKey,
        row_id: rowId,
        client_id: input.clientId,
        write_id: input.writeId,
      }))

    const lookUpFinishedWrites = (input: {
      readonly clientId: string
      readonly writeIds: ReadonlyArray<string>
    }): Effect.Effect<ReadonlyArray<FinishedWrite>, SyncStoreError> =>
      Effect.gen(function* () {
        const { clientId, writeIds } = input

        if (!Array.isReadonlyArrayNonEmpty(writeIds)) return []

        const finishedWrites = yield* sql<{ readonly writeId: string }>`
          select write_id as "writeId" from ${finishedWritesTable}
          where client_id = ${clientId} and write_id in ${sql.in(writeIds)}
          order by sequence`

        const changedFeeds = yield* sql<Feed & { readonly writeId: string }>`
          select write_id as "writeId", view_name as "viewName", audience_key as "audienceKey"
          from ${writeRowsTable}
          where client_id = ${clientId} and write_id in ${sql.in(writeIds)}
          union
          select write_id as "writeId", view_name as "viewName", audience_key as "audienceKey"
          from ${pendingChangesTable}
          where client_id = ${clientId} and write_id in ${sql.in(writeIds)}
          order by "viewName", "audienceKey"`

        return finishedWrites.map(({ writeId }) => ({
          writeId,
          changedFeeds: changedFeeds
            .filter((changedFeed) => changedFeed.writeId === writeId)
            .map(({ viewName, audienceKey }) => ({ viewName, audienceKey })),
        }))
      }).pipe(SyncStoreError.wrap)

    return SyncStore.of({
      record: Effect.fn("PgSyncStore.record")(function* ({ changes, write }) {
        const clientId = Option.getOrNull(Option.map(write, ({ clientId }) => clientId))
        const writeId = Option.getOrNull(Option.map(write, ({ writeId }) => writeId))

        const records: ReadonlyArray<PendingChangeRecord> = changes.flatMap((change) =>
          pendingChangeRecords({ change, clientId, writeId }),
        )

        if (!Array.isReadonlyArrayNonEmpty(records)) return

        yield* sql`insert into ${pendingChangesTable} ${sql.insert(records)}`.pipe(SyncStoreError.wrap)

        const changedFeeds = Array.sort(
          Array.dedupeWith(
            changes.map(({ viewName, audienceKey }) => ({ viewName, audienceKey })),
            (first, second) => feedOrder(first, second) === 0,
          ),
          feedOrder,
        )

        yield* sql.afterCommit(Effect.forEach(changedFeeds, versionPendingAfterCommit, { discard: true }))
      }),
      changesAfter: Effect.fn("PgSyncStore.changesAfter")(function* (feed, { cursor, limit }) {
        return yield* findChangesAfter({ ...feed, cursor, limit }).pipe(SyncStoreError.wrap)
      }),
      cursorRange: Effect.fn("PgSyncStore.cursorRange")(function* (feed) {
        const versionCounter = yield* findVersionCounter(feed).pipe(SyncStoreError.wrap)

        return Option.getOrElse(versionCounter, () => ({ oldest: SyncVersion.make(0), latest: SyncVersion.make(0) }))
      }),
      confirmedWrites: Effect.fn("PgSyncStore.confirmedWrites")(function* (feed, { clientId, after, through }) {
        const confirmedWrites = yield* sql<{ readonly writeId: string }>`
          select write_rows.write_id as "writeId"
          from ${writeRowsTable} write_rows
          join ${rowVersionsTable} row_versions
            on row_versions.view_name = write_rows.view_name
            and row_versions.audience_key = write_rows.audience_key
            and row_versions.row_id = write_rows.row_id
          where write_rows.view_name = ${feed.viewName}
            and write_rows.audience_key = ${feed.audienceKey}
            and write_rows.client_id = ${clientId}
          group by write_rows.write_id
          having max(row_versions.version) > ${after} and max(row_versions.version) <= ${through}
          order by write_rows.write_id`.pipe(SyncStoreError.wrap)

        return confirmedWrites.map(({ writeId }) => writeId)
      }),
      finishWrite: Effect.fn("PgSyncStore.finishWrite")(function* ({ clientId, writeId }) {
        const finishedAt = DateTime.toDateUtc(yield* DateTime.now)

        // The lock keeps a client's sequence in commit order, so no stream reads past a write still committing.
        yield* sql
          .withTransaction(
            Effect.andThen(
              sql`select pg_advisory_xact_lock(hashtext(${clientId}))`,
              sql`
                insert into ${finishedWritesTable} (client_id, write_id, finished_at)
                values (${clientId}, ${writeId}, ${finishedAt})
                on conflict do nothing`,
            ),
          )
          .pipe(SyncStoreError.wrap)

        yield* sql.afterCommit(syncWake.notify([clientWakeKey(clientId)]))
      }),
      finishedWrites: Effect.fn("PgSyncStore.finishedWrites")(function* (input) {
        const { position } = yield* findLatestPosition(input.clientId).pipe(SyncStoreError.wrap)

        return { writes: yield* lookUpFinishedWrites(input), position }
      }),
      finishedWritesAfter: Effect.fn("PgSyncStore.finishedWritesAfter")(function* ({ clientId, position }) {
        const newlyFinished = yield* findFinishedWritesAfter({ clientId, position }).pipe(SyncStoreError.wrap)

        return {
          writes: yield* lookUpFinishedWrites({ clientId, writeIds: newlyFinished.map(({ writeId }) => writeId) }),
          position: newlyFinished.at(-1)?.position ?? position,
        }
      }),
      settle: Effect.gen(function* () {
        const pendingFeeds = yield* sql<Feed>`
          select distinct view_name as "viewName", audience_key as "audienceKey"
          from ${pendingChangesTable}`.pipe(SyncStoreError.wrap)

        yield* Effect.forEach(pendingFeeds, versionPending, { discard: true })
      }),
      prune: Effect.fn("PgSyncStore.prune")(function* (age) {
        const oldestKept = DateTime.toDateUtc(DateTime.subtractDuration(yield* DateTime.now, age))

        yield* sql`
          with deleted_versions as (
            delete from ${rowVersionsTable} where changed_at < ${oldestKept}
            returning view_name, audience_key, version
          ), newest_deleted as (
            select view_name, audience_key, max(version) as version from deleted_versions
            group by view_name, audience_key
          )
          update ${versionCountersTable} counters
          set purged_version = greatest(counters.purged_version, newest_deleted.version)
          from newest_deleted
          where counters.view_name = newest_deleted.view_name
            and counters.audience_key = newest_deleted.audience_key`.pipe(SyncStoreError.wrap)

        yield* sql`delete from ${writeRowsTable} where recorded_at < ${oldestKept}`.pipe(SyncStoreError.wrap)
        yield* sql`delete from ${finishedWritesTable} where finished_at < ${oldestKept}`.pipe(SyncStoreError.wrap)
      }),
    })
  })

/**
 * Serves `SyncStore` from Postgres through your `SqlClient`, so `record` joins your transactions. It does not
 * create its tables: run `migration` or `schemaSql` in your own migrations first.
 */
const layer = (options?: PgSyncStoreOptions): Layer.Layer<SyncStore, never, SqlClient.SqlClient | SyncWake> => {
  tableNames(options)

  return Layer.effect(SyncStore, makeStore(options))
}

export const PgSyncStore = { layer, migration, schemaSql }
