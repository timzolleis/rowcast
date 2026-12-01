import * as IndexedDb from "@effect/platform-browser/IndexedDb"
import * as IndexedDbDatabase from "@effect/platform-browser/IndexedDbDatabase"
import * as IndexedDbTable from "@effect/platform-browser/IndexedDbTable"
import * as IndexedDbVersion from "@effect/platform-browser/IndexedDbVersion"
import { Effect, Layer, Option, Schema } from "effect"
import { SyncedRow } from "../sync-message.ts"
import { SyncVersion } from "../sync-version.ts"
import { SyncRowStore } from "./sync-row-store.ts"
import type { StoredViewAudience } from "./sync-row-store.ts"

const keySeparator = "\u0000"

const legacyMetaTable = IndexedDbTable.make({ name: "meta", schema: Schema.Struct({}) })

const clientTable = IndexedDbTable.make({
  name: "client",
  schema: Schema.Struct({ clientId: Schema.String }),
  keyPath: "clientId",
})

const viewAudienceTable = IndexedDbTable.make({
  name: "viewAudiences",
  schema: Schema.Struct({
    key: Schema.String,
    viewName: Schema.String,
    audienceKey: Schema.String,
    cursor: Schema.NullOr(SyncVersion),
  }),
  keyPath: "key",
})

const syncedRowTable = IndexedDbTable.make({
  name: "rows",
  schema: Schema.Struct({ viewAudienceKey: Schema.String, id: Schema.String, row: Schema.Unknown }),
  keyPath: ["viewAudienceKey", "id"],
  indexes: { viewAudienceKey: "viewAudienceKey" },
})

const syncRowStoreSchema = IndexedDbDatabase.make(
  IndexedDbVersion.make(legacyMetaTable, viewAudienceTable, syncedRowTable),
  (initialQuery) =>
    Effect.gen(function* () {
      yield* initialQuery.createObjectStore("meta")
      yield* initialQuery.createObjectStore("viewAudiences")
      yield* initialQuery.createObjectStore("rows")
      yield* initialQuery.createIndex("rows", "viewAudienceKey")
    }),
).add(IndexedDbVersion.make(clientTable, viewAudienceTable, syncedRowTable), (legacyQuery, clientQuery) =>
  Effect.gen(function* () {
    const legacyClientId = yield* Effect.callback<Option.Option<string>>((resume) => {
      const clientIdRequest = legacyQuery.transaction.objectStore("meta").get("clientId")

      clientIdRequest.addEventListener("success", () =>
        resume(Effect.succeed(Schema.decodeUnknownOption(Schema.String)(clientIdRequest.result))),
      )

      clientIdRequest.addEventListener("error", () => resume(Effect.succeed(Option.none())))
    })

    yield* legacyQuery.deleteObjectStore("meta")
    yield* clientQuery.createObjectStore("client")

    yield* Option.match(legacyClientId, {
      onNone: () => Effect.void,
      onSome: (clientId) => clientQuery.from("client").insert({ clientId }),
    })
  }),
)

const globalIndexedDbLayer = Layer.effect(
  IndexedDb.IndexedDb,
  Effect.sync(() => IndexedDb.make({ indexedDB: globalThis.indexedDB, IDBKeyRange: globalThis.IDBKeyRange })),
)

const viewAudienceRecordKey = (viewAudience: { readonly viewName: string; readonly audienceKey: string }) =>
  `${viewAudience.viewName}${keySeparator}${viewAudience.audienceKey}`

const syncedRowFromStored = (storedRow: { readonly id: string; readonly row: unknown }) =>
  SyncedRow.make({ id: storedRow.id, row: storedRow.row })

export const layerIndexedDb = (databaseName: string) =>
  Layer.effect(
    SyncRowStore,
    Effect.gen(function* () {
      const queryBuilder = yield* syncRowStoreSchema.getQueryBuilder
      const clientQuery = queryBuilder.from("client")
      const viewAudienceQuery = queryBuilder.from("viewAudiences")
      const syncedRowQuery = queryBuilder.from("rows")

      return SyncRowStore.of({
        isSharedBetweenTabs: true,
        claimClientId: (candidateClientId) =>
          clientQuery
            .select()
            .first()
            .pipe(
              Effect.map((storedClient) => storedClient.clientId),
              Effect.catchTag("NoSuchElementError", () =>
                Effect.as(clientQuery.insert({ clientId: candidateClientId }), candidateClientId),
              ),
              queryBuilder.withTransaction({ tables: ["client"], mode: "readwrite" }),
              Effect.orDie,
              Effect.withSpan("IndexedDbSyncRowStore.claimClientId"),
            ),
        loadRows: (input) => {
          const viewAudienceKey = viewAudienceRecordKey(input)

          return Effect.forEach(input.ids, (id) => syncedRowQuery.select().equals([viewAudienceKey, id])).pipe(
            Effect.map((storedRowsById) => storedRowsById.flat().map(syncedRowFromStored)),
            queryBuilder.withTransaction({ tables: ["rows"], mode: "readonly" }),
            Effect.orDie,
            Effect.withSpan("IndexedDbSyncRowStore.loadRows", {
              attributes: { "rowcast.view": input.viewName, "rowcast.audience": input.audienceKey },
            }),
          )
        },
        loadViewAudiences: Effect.all([viewAudienceQuery.select(), syncedRowQuery.select()]).pipe(
          Effect.map(([viewAudienceRecords, storedRows]) =>
            viewAudienceRecords.map((viewAudienceRecord): StoredViewAudience => ({
              viewName: viewAudienceRecord.viewName,
              audienceKey: viewAudienceRecord.audienceKey,
              cursor: Option.fromNullishOr(viewAudienceRecord.cursor),
              syncedRows: storedRows
                .filter((storedRow) => storedRow.viewAudienceKey === viewAudienceRecord.key)
                .map(syncedRowFromStored),
            })),
          ),
          queryBuilder.withTransaction({ tables: ["viewAudiences", "rows"], mode: "readonly" }),
          Effect.orDie,
          Effect.withSpan("IndexedDbSyncRowStore.loadViewAudiences"),
        ),
        saveRowsChange: (rowsChange) => {
          const viewAudienceKey = viewAudienceRecordKey(rowsChange)

          return Effect.gen(function* () {
            if (rowsChange.resets) yield* syncedRowQuery.delete("viewAudienceKey").equals(viewAudienceKey)

            yield* Effect.forEach(
              rowsChange.removedIds,
              (removedId) => syncedRowQuery.delete().equals([viewAudienceKey, removedId]),
              { discard: true },
            )

            yield* syncedRowQuery.upsertAll(
              rowsChange.changed.map((syncedRow) => ({ viewAudienceKey, id: syncedRow.id, row: syncedRow.row })),
            )

            yield* viewAudienceQuery.upsert({
              key: viewAudienceKey,
              viewName: rowsChange.viewName,
              audienceKey: rowsChange.audienceKey,
              cursor: Option.getOrNull(rowsChange.cursor),
            })
          }).pipe(
            queryBuilder.withTransaction({ tables: ["viewAudiences", "rows"], mode: "readwrite" }),
            Effect.orDie,
            Effect.withSpan("IndexedDbSyncRowStore.saveRowsChange", {
              attributes: { "rowcast.view": rowsChange.viewName, "rowcast.audience": rowsChange.audienceKey },
            }),
          )
        },
        deleteViewAudience: (viewAudience) => {
          const viewAudienceKey = viewAudienceRecordKey(viewAudience)

          return Effect.all([
            syncedRowQuery.delete("viewAudienceKey").equals(viewAudienceKey),
            viewAudienceQuery.delete().equals(viewAudienceKey),
          ]).pipe(
            queryBuilder.withTransaction({ tables: ["viewAudiences", "rows"], mode: "readwrite" }),
            Effect.asVoid,
            Effect.orDie,
            Effect.withSpan("IndexedDbSyncRowStore.deleteViewAudience", {
              attributes: { "rowcast.view": viewAudience.viewName, "rowcast.audience": viewAudience.audienceKey },
            }),
          )
        },
      })
    }),
  ).pipe(Layer.provide(syncRowStoreSchema.layer(databaseName)), Layer.provide(globalIndexedDbLayer), Layer.orDie)
