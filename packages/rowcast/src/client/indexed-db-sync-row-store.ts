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

const isClientId = Schema.is(Schema.String)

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

const rowsInViewAudienceRange = (viewAudienceKey: string) => IDBKeyRange.bound([viewAudienceKey], [viewAudienceKey, []])

export const layerIndexedDb = (databaseName: string) =>
  Layer.effect(
    SyncRowStore,
    Effect.gen(function* () {
      const database = yield* openDatabase(databaseName)
      const decodeViewAudienceRecords = Schema.decodeUnknownEffect(Schema.Array(StoredViewAudienceRecord))
      const decodeRowRecords = Schema.decodeUnknownEffect(Schema.Array(StoredRowRecord))

      return SyncRowStore.of({
        isSharedBetweenTabs: true,
        claimClientId: (candidateClientId) =>
          Effect.callback<string>((resume) => {
            const transaction = database.transaction(metaStoreName, "readwrite")
            const metaStore = transaction.objectStore(metaStoreName)
            const storedClientIdRequest: IDBRequest<unknown> = metaStore.get(clientIdKey)

            storedClientIdRequest.addEventListener("success", () => {
              const storedClientId = storedClientIdRequest.result

              if (isClientId(storedClientId)) {
                resume(Effect.succeed(storedClientId))

                return
              }

              metaStore.put(candidateClientId, clientIdKey)
              transaction.addEventListener("complete", () => resume(Effect.succeed(candidateClientId)))
            })

            transaction.addEventListener("abort", () => resume(Effect.die(transaction.error)))
          }),
        loadRows: (input) =>
          Effect.gen(function* () {
            const viewAudienceKey = viewAudienceRecordKey(input)
            const transaction = database.transaction(rowStoreName)
            const rowStore = transaction.objectStore(rowStoreName)
            const rowRequests = input.ids.map((id): IDBRequest<unknown> => rowStore.get([viewAudienceKey, id]))

            yield* transactionDone(transaction)

            const rowRecords = yield* decodeRowRecords(
              rowRequests.map((rowRequest) => rowRequest.result).filter((storedRow) => storedRow !== undefined),
            )

            return rowRecords.map((rowRecord) => SyncedRow.make({ id: rowRecord.id, row: rowRecord.row }))
          }).pipe(Effect.orDie),
        loadViewAudiences: Effect.gen(function* () {
          const transaction = database.transaction([viewAudienceStoreName, rowStoreName])
          const viewAudiencesRequest = transaction.objectStore(viewAudienceStoreName).getAll()
          const rowsRequest = transaction.objectStore(rowStoreName).getAll()

          yield* transactionDone(transaction)

          const viewAudienceRecords = yield* decodeViewAudienceRecords(viewAudiencesRequest.result)
          const rowRecords = yield* decodeRowRecords(rowsRequest.result)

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
          Effect.suspend(() => {
            const viewAudienceKey = viewAudienceRecordKey(rowsChange)
            const transaction = database.transaction([viewAudienceStoreName, rowStoreName], "readwrite")
            const rowStore = transaction.objectStore(rowStoreName)

            if (rowsChange.resets) rowStore.delete(rowsInViewAudienceRange(viewAudienceKey))

            for (const removedId of rowsChange.removedIds) rowStore.delete([viewAudienceKey, removedId])

            for (const syncedRow of rowsChange.changed) {
              rowStore.put({ viewAudienceKey, id: syncedRow.id, row: syncedRow.row })
            }

            transaction.objectStore(viewAudienceStoreName).put({
              key: viewAudienceKey,
              viewName: rowsChange.viewName,
              audienceKey: rowsChange.audienceKey,
              cursor: Option.getOrNull(rowsChange.cursor),
            })

            return transactionDone(transaction)
          }),
        deleteViewAudience: (viewAudience) =>
          Effect.suspend(() => {
            const viewAudienceKey = viewAudienceRecordKey(viewAudience)
            const transaction = database.transaction([viewAudienceStoreName, rowStoreName], "readwrite")

            transaction.objectStore(rowStoreName).delete(rowsInViewAudienceRange(viewAudienceKey))
            transaction.objectStore(viewAudienceStoreName).delete(viewAudienceKey)

            return transactionDone(transaction)
          }),
      })
    }),
  )
