import { Array, Data, DateTime, Effect, Layer, Option, Order, Schema } from "effect"
import { Migrator, SqlClient, SqlSchema } from "effect/sql"
import type { SqlError } from "effect/sql"
import { SyncStorage, SyncStorageError } from "./sync-storage.ts"
import { SyncReactivity, viewAudienceSyncKey } from "./sync-reactivity.ts"
import type { ViewChange } from "./sync-storage.ts"
import { syncTablePlacement } from "./sync-table-placement.ts"
import type { SyncTablePlacement, SyncTablePlacementOptions } from "./sync-table-placement.ts"
import { SyncVersion } from "../sync-version.ts"

type ViewAudienceKey = { readonly viewName: string; readonly audienceKey: string }

type PendingChangeRecord = {
  readonly view_name: string
  readonly audience_key: string
  readonly row_id: string
}

export class SyncSchemaCreationRefused extends Data.TaggedError("SyncSchemaCreationRefused")<{
  readonly schema: string
  readonly cause: SqlError.AuthorizationError
}> {
  override readonly message = `rowcast: the schema "${this.schema}" does not exist, and this role lacks the CREATE right on the database to create it. Create the schema with a role that has it, or place rowcast in a schema this role owns: PgSyncStorage.layerOptions({ schema, prefix }).`
}

const SyncVersionFromText = Schema.NumberFromString.pipe(Schema.decodeTo(SyncVersion))

const ViewAudienceKeyRecord = Schema.Struct({ viewName: Schema.String, audienceKey: Schema.String })

const migrations = (placement: SyncTablePlacement) => {
  const tables = placement.qualifiedNames
  const localNames = placement.localNames

  return Migrator.fromRecord({
    "0001_create_tables": Effect.gen(function* () {
      const sql = (yield* SqlClient.SqlClient).withoutTransforms()

      yield* sql`create table if not exists ${sql(tables.pendingChanges)} (
        id bigserial primary key,
        view_name text not null,
        audience_key text not null,
        row_id text not null,
        client_id text,
        write_id text
      )`

      yield* sql`create index if not exists ${sql(localNames.pendingChangesIndex)}
        on ${sql(tables.pendingChanges)} (view_name, audience_key)`

      yield* sql`create table if not exists ${sql(tables.versionCounters)} (
        view_name text not null,
        audience_key text not null,
        latest_version bigint not null,
        purged_version bigint not null default 0,
        primary key (view_name, audience_key)
      )`

      yield* sql`create table if not exists ${sql(tables.rowVersions)} (
        view_name text not null,
        audience_key text not null,
        row_id text not null,
        version bigint not null,
        changed_at timestamptz not null,
        primary key (view_name, audience_key, row_id),
        unique (view_name, audience_key, version)
      )`

      yield* sql`create table if not exists ${sql(tables.writeRowsBeforeMutations)} (
        client_id text not null,
        write_id text not null,
        view_name text not null,
        audience_key text not null,
        row_id text not null,
        recorded_at timestamptz not null,
        primary key (client_id, write_id, view_name, audience_key, row_id)
      )`

      yield* sql`create table if not exists ${sql(tables.finishedWritesBeforeMutations)} (
        sequence bigserial not null,
        client_id text not null,
        write_id text not null,
        finished_at timestamptz not null,
        primary key (client_id, write_id)
      )`
    }),
    "0002_rename_writes_to_mutations": Effect.gen(function* () {
      const sql = (yield* SqlClient.SqlClient).withoutTransforms()

      yield* sql`alter table ${sql(tables.pendingChanges)} rename column write_id to mutation_id`

      yield* sql`alter table ${sql(tables.writeRowsBeforeMutations)} rename to ${sql(localNames.mutationRows)}`
      yield* sql`alter table ${sql(tables.mutationRows)} rename column write_id to mutation_id`
      yield* sql`alter index ${sql(tables.writeRowsKeyBeforeMutations)} rename to ${sql(localNames.mutationRowsKey)}`

      yield* sql`alter table ${sql(tables.finishedWritesBeforeMutations)} rename to ${sql(localNames.appliedMutations)}`
      yield* sql`alter table ${sql(tables.appliedMutations)} rename column write_id to mutation_id`
      yield* sql`alter table ${sql(tables.appliedMutations)} rename column finished_at to applied_at`
      yield* sql`alter index ${sql(tables.finishedWritesKeyBeforeMutations)}
        rename to ${sql(localNames.appliedMutationsKey)}`
      yield* sql`alter sequence ${sql(tables.finishedWritesSequenceBeforeMutations)}
        rename to ${sql(localNames.appliedMutationsSequence)}`
    }),
    "0003_drop_mutations": Effect.gen(function* () {
      const sql = (yield* SqlClient.SqlClient).withoutTransforms()

      yield* sql`drop table ${sql(tables.mutationRows)}`
      yield* sql`drop table ${sql(tables.appliedMutations)}`
      yield* sql`alter table ${sql(tables.pendingChanges)} drop column client_id, drop column mutation_id`
    }),
  })
}

const schemaExists = (schema: string) =>
  Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient
    const schemas = yield* sql`select 1 from pg_namespace where nspname = ${schema}`

    return schemas.length > 0
  })

const createSchemaWhenMissing = (schema: string) =>
  Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient

    if (yield* schemaExists(schema)) return

    yield* sql`create schema ${sql(schema)}`.pipe(
      Effect.catch((error) =>
        Effect.flatMap(schemaExists(schema), (createdMeanwhile) =>
          createdMeanwhile ? Effect.void : Effect.fail(error),
        ),
      ),
      Effect.catchReason("SqlError", "AuthorizationError", (authorizationError) =>
        Effect.fail(new SyncSchemaCreationRefused({ schema, cause: authorizationError })),
      ),
    )
  })

const runMigrations = (placement: SyncTablePlacement) =>
  Effect.flatMap(Effect.service(SqlClient.SqlClient), (sql) =>
    createSchemaWhenMissing(placement.schema).pipe(
      Effect.andThen(Migrator.make({})({ loader: migrations(placement), table: placement.qualifiedNames.migrations })),
      Effect.provideService(SqlClient.SqlClient, sql.withoutTransforms()),
      Effect.asVoid,
      Effect.orDie,
    ),
  )

const viewAudienceKeyOrder = Order.combine(
  Order.mapInput(Order.String, (viewAudienceKey: ViewAudienceKey) => viewAudienceKey.viewName),
  Order.mapInput(Order.String, (viewAudienceKey: ViewAudienceKey) => viewAudienceKey.audienceKey),
)

const makeStorage = (placement: SyncTablePlacement) =>
  Effect.gen(function* () {
    const sql = (yield* SqlClient.SqlClient).withoutTransforms()
    const syncReactivity = yield* SyncReactivity
    const tables = placement.qualifiedNames
    const pendingChangesTable = sql(tables.pendingChanges)
    const versionCountersTable = sql(tables.versionCounters)
    const rowVersionsTable = sql(tables.rowVersions)

    const raiseLatestVersion = SqlSchema.findOne({
      Request: Schema.Struct({ ...ViewAudienceKeyRecord.fields, rowCount: Schema.Number }),
      Result: Schema.Struct({ latestVersion: SyncVersionFromText }),
      execute: (input) => sql`
        insert into ${versionCountersTable} (view_name, audience_key, latest_version)
        values (${input.viewName}, ${input.audienceKey}, ${input.rowCount})
        on conflict (view_name, audience_key)
        do update set latest_version = ${versionCountersTable}.latest_version + ${input.rowCount}
        returning latest_version::text as "latestVersion"`,
    })

    const findVersionCounter = SqlSchema.findOneOption({
      Request: ViewAudienceKeyRecord,
      Result: Schema.Struct({ latestVersion: SyncVersionFromText, purgedVersion: SyncVersionFromText }),
      execute: (viewAudienceKey) => sql`
        select latest_version::text as "latestVersion", purged_version::text as "purgedVersion"
        from ${versionCountersTable}
        where view_name = ${viewAudienceKey.viewName} and audience_key = ${viewAudienceKey.audienceKey}`,
    })

    const findLatestVersions = SqlSchema.findAll({
      Request: Schema.Struct({ viewName: Schema.String, audienceKeys: Schema.NonEmptyArray(Schema.String) }),
      Result: Schema.Struct({ ...ViewAudienceKeyRecord.fields, version: SyncVersionFromText }),
      execute: (input) => sql`
        select view_name as "viewName", audience_key as "audienceKey", latest_version::text as "version"
        from ${versionCountersTable}
        where view_name = ${input.viewName} and audience_key in ${sql.in(input.audienceKeys)}`,
    })

    const findRowVersionsAfter = SqlSchema.findAll({
      Request: Schema.Struct({ ...ViewAudienceKeyRecord.fields, cursor: SyncVersion, limit: Schema.Number }),
      Result: Schema.Struct({ rowId: Schema.String, version: SyncVersionFromText }),
      execute: (input) => sql`
        select row_id as "rowId", version::text as "version" from ${rowVersionsTable}
        where view_name = ${input.viewName}
          and audience_key = ${input.audienceKey}
          and version > ${input.cursor}
        order by ${rowVersionsTable}.version asc
        limit ${input.limit}`,
    })

    const viewAudienceKeyFromViewAudience = (viewAudience: {
      readonly view: { readonly name: string }
      readonly audience: { readonly key: string }
    }): ViewAudienceKey => ({ viewName: viewAudience.view.name, audienceKey: viewAudience.audience.key })

    const numberChanges = (viewAudienceKey: ViewAudienceKey) =>
      sql
        .withTransaction(
          Effect.gen(function* () {
            yield* raiseLatestVersion({ ...viewAudienceKey, rowCount: 0 })

            const pendingChanges = yield* sql<{ readonly rowId: string }>`
              delete from ${pendingChangesTable}
              where view_name = ${viewAudienceKey.viewName} and audience_key = ${viewAudienceKey.audienceKey}
              returning row_id as "rowId"`

            const rowIds = Array.dedupe(pendingChanges.map(({ rowId }) => rowId))

            if (!Array.isReadonlyArrayNonEmpty(rowIds)) return false

            const { latestVersion } = yield* raiseLatestVersion({ ...viewAudienceKey, rowCount: rowIds.length })
            const changedAt = DateTime.toDateUtc(yield* DateTime.now)

            yield* sql`
              insert into ${rowVersionsTable} ${sql.insert(
                Array.map(rowIds, (rowId, rowIndex) => ({
                  view_name: viewAudienceKey.viewName,
                  audience_key: viewAudienceKey.audienceKey,
                  row_id: rowId,
                  version: latestVersion - rowIds.length + rowIndex + 1,
                  changed_at: changedAt,
                })),
              )}
              on conflict (view_name, audience_key, row_id)
              do update set version = excluded.version, changed_at = excluded.changed_at`

            return true
          }),
        )
        .pipe(
          SyncStorageError.refail,
          Effect.flatMap((numberedRows) =>
            numberedRows ? syncReactivity.invalidate([viewAudienceSyncKey(viewAudienceKey)]) : Effect.void,
          ),
        )

    const numberChangesAfterCommit = (viewAudienceKey: ViewAudienceKey) =>
      numberChanges(viewAudienceKey).pipe(
        Effect.catch((error) =>
          Effect.logWarning("rowcast: numbering changes after commit failed, SyncMaintenance numbers them", error),
        ),
      )

    const pendingChangeRecords = (change: ViewChange) =>
      Array.dedupe(change.ids).map((rowId) => ({
        view_name: change.view.name,
        audience_key: change.audience.key,
        row_id: rowId,
      }))

    return SyncStorage.of({
      appendChanges: Effect.fn("PgSyncStorage.appendChanges")(function* ({ changes }) {
        const records: ReadonlyArray<PendingChangeRecord> = changes.flatMap((change) => pendingChangeRecords(change))

        if (!Array.isReadonlyArrayNonEmpty(records)) return

        yield* sql`insert into ${pendingChangesTable} ${sql.insert(records)}`.pipe(SyncStorageError.refail)

        const viewAudienceKeys = Array.sort(
          Array.dedupeWith(
            changes.map((change) => ({ viewName: change.view.name, audienceKey: change.audience.key })),
            (first, second) => viewAudienceKeyOrder(first, second) === 0,
          ),
          viewAudienceKeyOrder,
        )

        yield* sql.afterCommit(Effect.forEach(viewAudienceKeys, numberChangesAfterCommit, { discard: true }))
      }),
      numberLeftoverChanges: Effect.gen(function* () {
        const viewAudienceKeys = yield* sql<ViewAudienceKey>`
          select distinct view_name as "viewName", audience_key as "audienceKey" from ${pendingChangesTable}`.pipe(
          SyncStorageError.refail,
        )

        yield* Effect.forEach(viewAudienceKeys, numberChanges, { discard: true })
      }),
      listRowVersionsAfter: Effect.fn("PgSyncStorage.listRowVersionsAfter")(function* (input) {
        return yield* findRowVersionsAfter({
          ...viewAudienceKeyFromViewAudience(input),
          cursor: input.cursor,
          limit: input.limit,
        }).pipe(SyncStorageError.refail)
      }),
      getLatestVersion: Effect.fn("PgSyncStorage.getLatestVersion")(function* (viewAudience) {
        const versionCounter = yield* findVersionCounter(viewAudienceKeyFromViewAudience(viewAudience)).pipe(
          SyncStorageError.refail,
        )

        return Option.match(versionCounter, {
          onNone: () => SyncVersion.make(0),
          onSome: ({ latestVersion }) => latestVersion,
        })
      }),
      listLatestVersions: Effect.fn("PgSyncStorage.listLatestVersions")(function* ({ viewName, audienceKeys }) {
        if (!Array.isReadonlyArrayNonEmpty(audienceKeys)) return []

        const leftoverKeys = yield* sql<ViewAudienceKey>`
          select distinct view_name as "viewName", audience_key as "audienceKey" from ${pendingChangesTable}
          where view_name = ${viewName} and audience_key in ${sql.in(audienceKeys)}`.pipe(SyncStorageError.refail)

        yield* Effect.forEach(leftoverKeys, numberChanges, { discard: true })

        return yield* findLatestVersions({ viewName, audienceKeys }).pipe(SyncStorageError.refail)
      }),
      getPurgedVersion: Effect.fn("PgSyncStorage.getPurgedVersion")(function* (viewAudience) {
        const versionCounter = yield* findVersionCounter(viewAudienceKeyFromViewAudience(viewAudience)).pipe(
          SyncStorageError.refail,
        )

        return Option.match(versionCounter, {
          onNone: () => SyncVersion.make(0),
          onSome: ({ purgedVersion }) => purgedVersion,
        })
      }),
      deleteRecordsOlderThan: Effect.fn("PgSyncStorage.deleteRecordsOlderThan")(function* (retention) {
        const oldestKept = DateTime.toDateUtc(DateTime.subtractDuration(yield* DateTime.now, retention))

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
            and counters.audience_key = newest_deleted.audience_key`.pipe(SyncStorageError.refail)
      }),
    })
  })

const layerMigrations = (options?: SyncTablePlacementOptions): Layer.Layer<never, never, SqlClient.SqlClient> =>
  Layer.effectDiscard(runMigrations(syncTablePlacement(options)))

const layerStorage = (
  options?: SyncTablePlacementOptions,
): Layer.Layer<SyncStorage, never, SqlClient.SqlClient | SyncReactivity> =>
  Layer.effect(SyncStorage, makeStorage(syncTablePlacement(options)))

const layerOptions = (
  options: SyncTablePlacementOptions,
): Layer.Layer<SyncStorage, never, SqlClient.SqlClient | SyncReactivity> =>
  layerStorage(options).pipe(Layer.provide(layerMigrations(options)))

const layer = layerOptions({})

export const PgSyncStorage = { layer, layerOptions, layerMigrations, layerStorage }
