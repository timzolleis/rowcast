import { Effect, Layer, Option, Schema } from "effect"
import { SyncedRow } from "../sync-message.ts"
import { SyncVersion } from "../sync-version.ts"
import { SyncRowStore } from "./sync-row-store.ts"
import type { StoredViewAudience } from "./sync-row-store.ts"

const metaStoreName = "meta"
const viewAudienceStoreName = "viewAudiences"
const rowStoreName = "rows"
const clientIdKey = "clientId"
const keySeparator = "\u0000"

const StoredViewAudienceRecord = Schema.Struct({
  key: Schema.String,
  viewName: Schema.String,
  audienceKey: Schema.String,
  cursor: Schema.NullOr(SyncVersion),
})

const StoredRowRecord = Schema.Struct({
  viewAudienceKey: Schema.String,
  id: Schema.String,
  row: Schema.Unknown,
})

const viewAudienceRecordKey = (viewAudience: { readonly viewName: string; readonly audienceKey: string }) =>
  `${viewAudience.viewName}${keySeparator}${viewAudience.audienceKey}`

const requestOutcome = <Outcome>(request: IDBRequest<Outcome>) =>
  Effect.callback<Outcome>((resume) => {
    request.addEventListener("success", () => resume(Effect.succeed(request.result)))
    request.addEventListener("error", () => resume(Effect.die(request.error)))
  })

const transactionDone = (transaction: IDBTransaction) =>
  Effect.callback<void>((resume) => {
    transaction.addEventListener("complete", () => resume(Effect.void))
    transaction.addEventListener("error", () => resume(Effect.die(transaction.error)))
    transaction.addEventListener("abort", () => resume(Effect.die(transaction.error)))
  })

const openDatabase = (databaseName: string) =>
  Effect.acquireRelease(
    Effect.suspend(() => {
      const openRequest = indexedDB.open(databaseName, 1)

      openRequest.addEventListener("upgradeneeded", () => {
        const database = openRequest.result

        database.createObjectStore(metaStoreName)
        database.createObjectStore(viewAudienceStoreName, { keyPath: "key" })

        database
          .createObjectStore(rowStoreName, { keyPath: ["viewAudienceKey", "id"] })
          .createIndex("viewAudienceKey", "viewAudienceKey")
      })

      return requestOutcome(openRequest)
    }),
    (database) => Effect.sync(() => database.close()),
  )

const deleteRowsInViewAudience = (rowStore: IDBObjectStore, viewAudienceKey: string) =>
  Effect.flatMap(requestOutcome(rowStore.index("viewAudienceKey").getAllKeys(viewAudienceKey)), (rowKeys) =>
    Effect.forEach(rowKeys, (rowKey) => requestOutcome(rowStore.delete(rowKey)), { discard: true }),
  )

export const layerIndexedDb = (databaseName: string) =>
  Layer.effect(
    SyncRowStore,
    Effect.gen(function* () {
      const database = yield* openDatabase(databaseName)
      const decodeViewAudienceRecords = Schema.decodeUnknownEffect(Schema.Array(StoredViewAudienceRecord))
      const decodeRowRecords = Schema.decodeUnknownEffect(Schema.Array(StoredRowRecord))

      return SyncRowStore.of({
        loadClientId: Effect.map(
          requestOutcome<unknown>(database.transaction(metaStoreName).objectStore(metaStoreName).get(clientIdKey)),
          (storedClientId) => Option.filter(Option.fromNullishOr(storedClientId), Schema.is(Schema.String)),
        ),
        saveClientId: (clientId) =>
          Effect.asVoid(
            requestOutcome(
              database.transaction(metaStoreName, "readwrite").objectStore(metaStoreName).put(clientId, clientIdKey),
            ),
          ),
        loadViewAudiences: Effect.gen(function* () {
          const transaction = database.transaction([viewAudienceStoreName, rowStoreName])

          const viewAudienceRecords = yield* decodeViewAudienceRecords(
            yield* requestOutcome(transaction.objectStore(viewAudienceStoreName).getAll()),
          )

          const rowRecords = yield* decodeRowRecords(
            yield* requestOutcome(transaction.objectStore(rowStoreName).getAll()),
          )

          return viewAudienceRecords.map((viewAudienceRecord): StoredViewAudience => ({
            viewName: viewAudienceRecord.viewName,
            audienceKey: viewAudienceRecord.audienceKey,
            cursor: Option.fromNullishOr(viewAudienceRecord.cursor),
            syncedRows: rowRecords
              .filter((rowRecord) => rowRecord.viewAudienceKey === viewAudienceRecord.key)
              .map((rowRecord) => SyncedRow.make({ id: rowRecord.id, row: rowRecord.row })),
          }))
        }).pipe(Effect.orDie),
        saveRowsChange: (rowsChange) =>
          Effect.gen(function* () {
            const viewAudienceKey = viewAudienceRecordKey(rowsChange)
            const transaction = database.transaction([viewAudienceStoreName, rowStoreName], "readwrite")
            const rowStore = transaction.objectStore(rowStoreName)

            if (rowsChange.resets) yield* deleteRowsInViewAudience(rowStore, viewAudienceKey)

            yield* Effect.forEach(
              rowsChange.removedIds,
              (removedId) => requestOutcome(rowStore.delete([viewAudienceKey, removedId])),
              { discard: true },
            )

            yield* Effect.forEach(
              rowsChange.changed,
              (syncedRow) => requestOutcome(rowStore.put({ viewAudienceKey, id: syncedRow.id, row: syncedRow.row })),
              { discard: true },
            )

            yield* requestOutcome(
              transaction.objectStore(viewAudienceStoreName).put({
                key: viewAudienceKey,
                viewName: rowsChange.viewName,
                audienceKey: rowsChange.audienceKey,
                cursor: Option.getOrNull(rowsChange.cursor),
              }),
            )

            yield* transactionDone(transaction)
          }),
        deleteViewAudience: (viewAudience) =>
          Effect.gen(function* () {
            const viewAudienceKey = viewAudienceRecordKey(viewAudience)
            const transaction = database.transaction([viewAudienceStoreName, rowStoreName], "readwrite")

            yield* deleteRowsInViewAudience(transaction.objectStore(rowStoreName), viewAudienceKey)
            yield* requestOutcome(transaction.objectStore(viewAudienceStoreName).delete(viewAudienceKey))
            yield* transactionDone(transaction)
          }),
      })
    }),
  )
