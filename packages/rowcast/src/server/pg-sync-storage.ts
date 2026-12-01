import { Array, DateTime, Effect, Layer, Option, Order } from "effect"
import { SqlClient } from "effect/sql"
import { SyncStorage } from "./sync-storage.ts"
import { clientWakeKey, SyncWake, viewAudienceWakeKey } from "./sync-wake.ts"
import type { ViewChange } from "./sync-storage.ts"
import { SyncVersion } from "../sync-version.ts"

type ViewAudienceKey = { readonly viewName: string; readonly audienceKey: string }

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

const createTables = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient

  yield* sql`create table if not exists sync_pending_changes (
    id bigserial primary key,
    view_name text not null,
    audience_key text not null,
    row_id text not null,
    client_id text,
    write_id text
  )`

  yield* sql`create index if not exists sync_pending_changes_view_audience
    on sync_pending_changes (view_name, audience_key)`

  yield* sql`create table if not exists sync_version_counters (
    view_name text not null,
    audience_key text not null,
    latest_version bigint not null,
    purged_version bigint not null default 0,
    primary key (view_name, audience_key)
  )`

  yield* sql`create table if not exists sync_row_versions (
    view_name text not null,
    audience_key text not null,
    row_id text not null,
    version bigint not null,
    changed_at timestamptz not null,
    primary key (view_name, audience_key, row_id),
    unique (view_name, audience_key, version)
  )`

  yield* sql`create table if not exists sync_write_rows (
    client_id text not null,
    write_id text not null,
    view_name text not null,
    audience_key text not null,
    row_id text not null,
    recorded_at timestamptz not null,
    primary key (client_id, write_id, view_name, audience_key, row_id)
  )`

  yield* sql`create table if not exists sync_finished_writes (
    sequence bigserial not null,
    client_id text not null,
    write_id text not null,
    finished_at timestamptz not null,
    primary key (client_id, write_id)
  )`
}).pipe(Effect.orDie)

const viewAudienceKeyOrder = Order.combine(
  Order.mapInput(Order.String, (viewAudienceKey: ViewAudienceKey) => viewAudienceKey.viewName),
  Order.mapInput(Order.String, (viewAudienceKey: ViewAudienceKey) => viewAudienceKey.audienceKey),
)

const layer = Layer.effect(
  SyncStorage,
  Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient
    const syncWake = yield* SyncWake

    const raiseLatestVersion = (input: ViewAudienceKey & { readonly rowCount: number }) =>
      Effect.gen(function* () {
        const [counter] = yield* sql<{ readonly latestVersion: string }>`
          insert into sync_version_counters (view_name, audience_key, latest_version)
          values (${input.viewName}, ${input.audienceKey}, ${input.rowCount})
          on conflict (view_name, audience_key)
          do update set latest_version = sync_version_counters.latest_version + ${input.rowCount}
          returning latest_version::text as "latestVersion"`

        return Number(counter?.latestVersion ?? 0)
      })

    const numberChanges = (viewAudienceKey: ViewAudienceKey) =>
      sql
        .withTransaction(
          Effect.gen(function* () {
            yield* raiseLatestVersion({ ...viewAudienceKey, rowCount: 0 })

            const pendingChanges = yield* sql<{
              readonly rowId: string
              readonly clientId: string | null
              readonly writeId: string | null
            }>`
              delete from sync_pending_changes
              where view_name = ${viewAudienceKey.viewName} and audience_key = ${viewAudienceKey.audienceKey}
              returning row_id as "rowId", client_id as "clientId", write_id as "writeId"`

            const rowIds = Array.dedupe(pendingChanges.map(({ rowId }) => rowId))

            if (!Array.isReadonlyArrayNonEmpty(rowIds)) return false

            const latestVersion = yield* raiseLatestVersion({ ...viewAudienceKey, rowCount: rowIds.length })
            const changedAt = DateTime.toDateUtc(yield* DateTime.now)

            yield* sql`
              insert into sync_row_versions ${sql.insert(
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

            const writeRows: ReadonlyArray<WriteRowRecord> = Array.getSomes(
              pendingChanges.map(({ rowId, clientId, writeId }) =>
                clientId === null || writeId === null
                  ? Option.none()
                  : Option.some({
                      client_id: clientId,
                      write_id: writeId,
                      view_name: viewAudienceKey.viewName,
                      audience_key: viewAudienceKey.audienceKey,
                      row_id: rowId,
                      recorded_at: changedAt,
                    }),
              ),
            )

            if (!Array.isReadonlyArrayNonEmpty(writeRows)) return true

            yield* sql`insert into sync_write_rows ${sql.insert(writeRows)} on conflict do nothing`

            return true
          }),
        )
        .pipe(
          Effect.orDie,
          Effect.flatMap((numberedRows) =>
            numberedRows ? syncWake.notify([viewAudienceWakeKey(viewAudienceKey)]) : Effect.void,
          ),
        )

    const pendingChangeRecords = (input: {
      readonly change: ViewChange
      readonly clientId: string | null
      readonly writeId: string | null
    }) =>
      Array.dedupe(input.change.ids).map((rowId) => ({
        view_name: input.change.view.name,
        audience_key: input.change.audience.key,
        row_id: rowId,
        client_id: input.clientId,
        write_id: input.writeId,
      }))

    const finishedWritesWithIds = (input: { readonly clientId: string; readonly writeIds: ReadonlyArray<string> }) =>
      Effect.gen(function* () {
        const { clientId, writeIds } = input

        if (!Array.isReadonlyArrayNonEmpty(writeIds)) return []

        const finishedWrites = yield* sql<{ readonly writeId: string }>`
          select write_id as "writeId" from sync_finished_writes
          where client_id = ${clientId} and write_id in ${sql.in(writeIds)}
          order by sequence`

        const changedViewAudiences = yield* sql<ViewAudienceKey & { readonly writeId: string }>`
          select write_id as "writeId", view_name as "viewName", audience_key as "audienceKey"
          from sync_write_rows
          where client_id = ${clientId} and write_id in ${sql.in(writeIds)}
          union
          select write_id as "writeId", view_name as "viewName", audience_key as "audienceKey"
          from sync_pending_changes
          where client_id = ${clientId} and write_id in ${sql.in(writeIds)}
          order by "viewName", "audienceKey"`

        return finishedWrites.map(({ writeId }) => ({
          writeId,
          changedViewAudiences: changedViewAudiences
            .filter((changedViewAudience) => changedViewAudience.writeId === writeId)
            .map(({ viewName, audienceKey }) => ({ viewName, audienceKey })),
        }))
      }).pipe(Effect.orDie)

    return SyncStorage.of({
      recordChanges: Effect.fn("PgSyncStorage.recordChanges")(function* ({ changes, clientWrite }) {
        const clientId = Option.getOrNull(Option.map(clientWrite, (write) => write.clientId))
        const writeId = Option.getOrNull(Option.map(clientWrite, (write) => write.writeId))

        const records: ReadonlyArray<PendingChangeRecord> = changes.flatMap((change) =>
          pendingChangeRecords({ change, clientId, writeId }),
        )

        if (!Array.isReadonlyArrayNonEmpty(records)) return

        yield* sql`insert into sync_pending_changes ${sql.insert(records)}`.pipe(Effect.orDie)

        const viewAudienceKeys = Array.sort(
          Array.dedupeWith(
            changes.map((change) => ({ viewName: change.view.name, audienceKey: change.audience.key })),
            (first, second) => viewAudienceKeyOrder(first, second) === 0,
          ),
          viewAudienceKeyOrder,
        )

        yield* sql.afterCommit(Effect.forEach(viewAudienceKeys, numberChanges, { discard: true }))
      }),
      numberLeftoverChanges: Effect.gen(function* () {
        const viewAudienceKeys = yield* sql<ViewAudienceKey>`
          select distinct view_name as "viewName", audience_key as "audienceKey" from sync_pending_changes`.pipe(
          Effect.orDie,
        )

        yield* Effect.forEach(viewAudienceKeys, numberChanges, { discard: true })
      }),
      listRowVersionsAfter: Effect.fn("PgSyncStorage.listRowVersionsAfter")(function* (input) {
        const rowVersions = yield* sql<{ readonly rowId: string; readonly version: string }>`
          select row_id as "rowId", version::text as "version" from sync_row_versions
          where view_name = ${input.view.name}
            and audience_key = ${input.audience.key}
            and version > ${input.cursor}
          order by version asc
          limit ${input.limit}`.pipe(Effect.orDie)

        return rowVersions.map(({ rowId, version }) => ({ rowId, version: SyncVersion.make(Number(version)) }))
      }),
      getLatestVersion: Effect.fn("PgSyncStorage.getLatestVersion")(function* (viewAudience) {
        const [counter] = yield* sql<{ readonly latestVersion: string }>`
          select latest_version::text as "latestVersion" from sync_version_counters
          where view_name = ${viewAudience.view.name} and audience_key = ${viewAudience.audience.key}`.pipe(
          Effect.orDie,
        )

        return SyncVersion.make(Number(counter?.latestVersion ?? 0))
      }),
      getPurgedVersion: Effect.fn("PgSyncStorage.getPurgedVersion")(function* (viewAudience) {
        const [counter] = yield* sql<{ readonly purgedVersion: string }>`
          select purged_version::text as "purgedVersion" from sync_version_counters
          where view_name = ${viewAudience.view.name} and audience_key = ${viewAudience.audience.key}`.pipe(
          Effect.orDie,
        )

        return SyncVersion.make(Number(counter?.purgedVersion ?? 0))
      }),
      listConfirmedWriteIds: Effect.fn("PgSyncStorage.listConfirmedWriteIds")(function* (input) {
        const confirmedWrites = yield* sql<{ readonly writeId: string }>`
          select write_rows.write_id as "writeId"
          from sync_write_rows write_rows
          join sync_row_versions row_versions
            on row_versions.view_name = write_rows.view_name
            and row_versions.audience_key = write_rows.audience_key
            and row_versions.row_id = write_rows.row_id
          where write_rows.view_name = ${input.view.name}
            and write_rows.audience_key = ${input.audience.key}
            and write_rows.client_id = ${input.clientId}
          group by write_rows.write_id
          having max(row_versions.version) > ${input.cursor} and max(row_versions.version) <= ${input.frameCursor}
          order by write_rows.write_id`.pipe(Effect.orDie)

        return confirmedWrites.map(({ writeId }) => writeId)
      }),
      recordFinishedWrite: Effect.fn("PgSyncStorage.recordFinishedWrite")(function* (clientWrite) {
        const finishedAt = DateTime.toDateUtc(yield* DateTime.now)

        yield* sql
          .withTransaction(
            Effect.andThen(
              sql`select pg_advisory_xact_lock(hashtext(${clientWrite.clientId}))`,
              sql`
                insert into sync_finished_writes (client_id, write_id, finished_at)
                values (${clientWrite.clientId}, ${clientWrite.writeId}, ${finishedAt})
                on conflict do nothing`,
            ),
          )
          .pipe(Effect.orDie)

        yield* sql.afterCommit(syncWake.notify([clientWakeKey(clientWrite.clientId)]))
      }),
      listFinishedWrites: Effect.fn("PgSyncStorage.listFinishedWrites")(finishedWritesWithIds),
      getFinishedWriteSequence: Effect.fn("PgSyncStorage.getFinishedWriteSequence")(function* (clientId) {
        const [newest] = yield* sql<{ readonly sequence: string }>`
          select coalesce(max(sequence), 0)::text as "sequence" from sync_finished_writes
          where client_id = ${clientId}`.pipe(Effect.orDie)

        return Number(newest?.sequence ?? 0)
      }),
      listFinishedWritesAfter: Effect.fn("PgSyncStorage.listFinishedWritesAfter")(function* ({ clientId, sequence }) {
        const newlyFinished = yield* sql<{ readonly writeId: string; readonly sequence: string }>`
          select write_id as "writeId", sequence::text as "sequence" from sync_finished_writes
          where client_id = ${clientId} and sequence > ${sequence}
          order by sequence`.pipe(Effect.orDie)

        return {
          finishedWrites: yield* finishedWritesWithIds({
            clientId,
            writeIds: newlyFinished.map(({ writeId }) => writeId),
          }),
          sequence: Number(newlyFinished.at(-1)?.sequence ?? sequence),
        }
      }),
      deleteRecordsOlderThan: Effect.fn("PgSyncStorage.deleteRecordsOlderThan")(function* (retention) {
        const oldestKept = DateTime.toDateUtc(DateTime.subtractDuration(yield* DateTime.now, retention))

        yield* sql`
          with deleted_versions as (
            delete from sync_row_versions where changed_at < ${oldestKept}
            returning view_name, audience_key, version
          ), newest_deleted as (
            select view_name, audience_key, max(version) as version from deleted_versions
            group by view_name, audience_key
          )
          update sync_version_counters counters
          set purged_version = greatest(counters.purged_version, newest_deleted.version)
          from newest_deleted
          where counters.view_name = newest_deleted.view_name
            and counters.audience_key = newest_deleted.audience_key`.pipe(Effect.orDie)

        yield* sql`delete from sync_write_rows where recorded_at < ${oldestKept}`.pipe(Effect.orDie)
        yield* sql`delete from sync_finished_writes where finished_at < ${oldestKept}`.pipe(Effect.orDie)
      }),
    })
  }),
)

export const PgSyncStorage = { layer, createTables }
