import { Effect, HashMap, Option, Queue, Ref, Stream } from "effect"
import type { Cause } from "effect"
import { RowSelection } from "../row-selection.ts"
import type { RowcastOptions } from "../rowcast.ts"
import { AudienceDropped, AudienceRefused, RowsFrame, MutationsApplied } from "../sync-message.ts"
import type { SyncedRow, SyncMessage, SyncRequest } from "../sync-message.ts"
import { firstSyncVersion } from "../sync-version.ts"
import type { SyncVersion } from "../sync-version.ts"
import type { SyncStorage, SyncStorageError } from "./sync-storage.ts"
import { clientSyncKey, everyStreamSyncKey, viewAudienceSyncKey } from "./sync-reactivity.ts"
import type { SyncReactivity } from "./sync-reactivity.ts"

export const messageBufferSize = 16

export type ViewAudienceReader = {
  readonly view: { readonly name: string }
  readonly audience: { readonly key: string }
  readonly listRows: (selection: RowSelection) => Effect.Effect<ReadonlyArray<SyncedRow>>
}

export type ViewReaders = {
  readonly readers: ReadonlyArray<ViewAudienceReader>
  readonly refusedKeys: ReadonlyArray<string>
}

type PendingReads = {
  readonly readers: ReadonlySet<ViewAudienceReader>
  readonly appliedMutations: boolean
}

const noPendingReads: PendingReads = { readers: new Set(), appliedMutations: false }

const readerViewAudience = (reader: ViewAudienceReader) => ({ view: reader.view, audience: reader.audience })

const readerSyncKey = (reader: ViewAudienceReader) =>
  viewAudienceSyncKey({ viewName: reader.view.name, audienceKey: reader.audience.key })

export const openSyncStream = (input: {
  readonly options: RowcastOptions
  readonly viewReaders: ReadonlyArray<ViewReaders>
  readonly request: SyncRequest
  readonly syncStorage: SyncStorage["Service"]
  readonly syncReactivity: SyncReactivity["Service"]
}): Stream.Stream<SyncMessage> =>
  Stream.callback<SyncMessage>(
    (messages: Queue.Queue<SyncMessage, Cause.Done>) =>
      Effect.gen(function* () {
        const { request, syncStorage, syncReactivity } = input
        const { pageSize, minReadInterval } = input.options

        const readers = input.viewReaders.flatMap((viewReaders) => viewReaders.readers)
        const refusedKeys = [...new Set(input.viewReaders.flatMap((viewReaders) => viewReaders.refusedKeys))]
        const readerPerSyncKey = HashMap.fromIterable(readers.map((reader) => [readerSyncKey(reader), reader] as const))

        const pendingReadChanges = yield* Queue.unbounded<(pending: PendingReads) => PendingReads>()

        const registerPendingRead = (syncKey: string, pendingRead: (pending: PendingReads) => PendingReads) =>
          syncReactivity.registerUnsafe([syncKey], () => {
            Queue.offerUnsafe(pendingReadChanges, pendingRead)
          })

        yield* Effect.acquireRelease(
          Effect.sync(() => [
            ...readers.map((reader) =>
              registerPendingRead(readerSyncKey(reader), (pending) => ({
                ...pending,
                readers: new Set([...pending.readers, reader]),
              })),
            ),
            registerPendingRead(clientSyncKey(request.clientId), (pending) => ({ ...pending, appliedMutations: true })),
            registerPendingRead(everyStreamSyncKey, () => ({ readers: new Set(readers), appliedMutations: true })),
          ]),
          (unregisters) => Effect.sync(() => unregisters.forEach((unregister) => unregister())),
        )

        const cursorPerSyncKey = yield* Ref.make(
          HashMap.fromIterable(
            request.cursors.map(
              ({ viewName, audienceKey, cursor }) => [viewAudienceSyncKey({ viewName, audienceKey }), cursor] as const,
            ),
          ),
        )

        const setCursor = (reader: ViewAudienceReader, cursor: SyncVersion) =>
          Ref.update(cursorPerSyncKey, HashMap.set(readerSyncKey(reader), cursor))

        const sendRowsFrame = (frame: {
          readonly reader: ViewAudienceReader
          readonly cursor: SyncVersion
          readonly resets: boolean
          readonly changed: ReadonlyArray<SyncedRow>
          readonly removedIds: ReadonlyArray<string>
          readonly settledMutationIds: ReadonlyArray<string>
        }) =>
          Queue.offer(
            messages,
            RowsFrame.make({
              viewName: frame.reader.view.name,
              audienceKey: frame.reader.audience.key,
              cursor: frame.cursor,
              resets: frame.resets,
              changed: frame.changed,
              removedIds: frame.removedIds,
              settledMutationIds: frame.settledMutationIds,
            }),
          )

        const sendChangesAfter = (
          reader: ViewAudienceReader,
          cursor: SyncVersion,
        ): Effect.Effect<void, SyncStorageError> =>
          Effect.gen(function* () {
            const rowVersions = yield* syncStorage.listRowVersionsAfter({
              ...readerViewAudience(reader),
              cursor,
              limit: pageSize,
            })

            const newestRowVersion = rowVersions.at(-1)

            if (newestRowVersion === undefined) return

            const changedIds = rowVersions.map(({ rowId }) => rowId)
            const syncedRows = yield* reader.listRows(RowSelection.RowsWithIds({ ids: changedIds }))
            const listedIds = new Set(syncedRows.map(({ id }) => id))

            const settledMutationIds = yield* syncStorage.listSettledMutationIds({
              ...readerViewAudience(reader),
              clientId: request.clientId,
              cursor,
              frameCursor: newestRowVersion.version,
            })

            yield* sendRowsFrame({
              reader,
              cursor: newestRowVersion.version,
              resets: false,
              changed: syncedRows,
              removedIds: changedIds.filter((changedId) => !listedIds.has(changedId)),
              settledMutationIds,
            })

            yield* setCursor(reader, newestRowVersion.version)

            if (rowVersions.length === pageSize) yield* sendChangesAfter(reader, newestRowVersion.version)
          })

        const sendFirstLoadPage = (pageInput: {
          readonly reader: ViewAudienceReader
          readonly loadCursor: SyncVersion
          readonly lastId: Option.Option<string>
        }): Effect.Effect<void, SyncStorageError> =>
          Effect.gen(function* () {
            const { reader, loadCursor, lastId } = pageInput
            const syncedRows = yield* reader.listRows(RowSelection.RowsPage({ lastId, limit: pageSize }))
            const lastRow = syncedRows.at(-1)
            const isLastPage = lastRow === undefined || syncedRows.length < pageSize

            const settledMutationIds = isLastPage
              ? yield* syncStorage.listSettledMutationIds({
                  ...readerViewAudience(reader),
                  clientId: request.clientId,
                  cursor: firstSyncVersion,
                  frameCursor: loadCursor,
                })
              : []

            yield* sendRowsFrame({
              reader,
              cursor: isLastPage ? loadCursor : firstSyncVersion,
              resets: Option.isNone(lastId),
              changed: syncedRows,
              removedIds: [],
              settledMutationIds,
            })

            if (isLastPage) return

            yield* sendFirstLoadPage({ reader, loadCursor, lastId: Option.some(lastRow.id) })
          })

        const sendFirstLoad = (reader: ViewAudienceReader) =>
          Effect.gen(function* () {
            const loadCursor = yield* syncStorage.getLatestVersion(readerViewAudience(reader))

            yield* sendFirstLoadPage({ reader, loadCursor, lastId: Option.none() })
            yield* setCursor(reader, loadCursor)
            yield* sendChangesAfter(reader, loadCursor)
          })

        const sendReaderChanges = (reader: ViewAudienceReader) =>
          Effect.flatMap(Ref.get(cursorPerSyncKey), (cursors) =>
            Option.match(HashMap.get(cursors, readerSyncKey(reader)), {
              onNone: () => sendFirstLoad(reader),
              onSome: (cursor) => sendChangesAfter(reader, cursor),
            }),
          )

        const sendChangesAfterRequestCursor = (reader: ViewAudienceReader) =>
          Effect.flatMap(Ref.get(cursorPerSyncKey), (cursors) =>
            Option.match(HashMap.get(cursors, readerSyncKey(reader)), {
              onNone: () => sendFirstLoad(reader),
              onSome: (cursor) =>
                Effect.gen(function* () {
                  const purgedVersion = yield* syncStorage.getPurgedVersion(readerViewAudience(reader))
                  const latestVersion = yield* syncStorage.getLatestVersion(readerViewAudience(reader))
                  const isKnownCursor = cursor >= purgedVersion && cursor <= latestVersion

                  yield* isKnownCursor ? sendChangesAfter(reader, cursor) : sendFirstLoad(reader)
                }),
            }),
          )

        const droppedCursors = request.cursors.filter(
          ({ viewName, audienceKey }) => !HashMap.has(readerPerSyncKey, viewAudienceSyncKey({ viewName, audienceKey })),
        )

        const appliedMutationSequence = yield* Ref.make(yield* syncStorage.getAppliedMutationSequence(request.clientId))

        const sendNewlyAppliedMutations = Effect.gen(function* () {
          const newlyFinished = yield* syncStorage.listAppliedMutationsAfter({
            clientId: request.clientId,
            sequence: yield* Ref.get(appliedMutationSequence),
          })

          yield* Ref.set(appliedMutationSequence, newlyFinished.sequence)

          if (newlyFinished.appliedMutations.length === 0) return

          yield* Queue.offer(messages, MutationsApplied.make({ mutations: newlyFinished.appliedMutations }))
        })

        const sendPendingReads = Effect.gen(function* () {
          const pendingReadsTaken = yield* Queue.takeAll(pendingReadChanges)
          const pending = pendingReadsTaken.reduce((current, pendingRead) => pendingRead(current), noPendingReads)

          yield* Effect.forEach(
            readers.filter((reader) => pending.readers.has(reader)),
            sendReaderChanges,
            { discard: true },
          )

          if (pending.appliedMutations) yield* sendNewlyAppliedMutations
        })

        const appliedMutations = yield* syncStorage.listAppliedMutations({
          clientId: request.clientId,
          mutationIds: request.unsettledMutationIds,
        })

        yield* Queue.offerAll(messages, [
          ...refusedKeys.map((audienceKey): SyncMessage => AudienceRefused.make({ audienceKey })),
          ...droppedCursors.map(({ viewName, audienceKey }): SyncMessage =>
            AudienceDropped.make({ viewName, audienceKey }),
          ),
          ...(appliedMutations.length === 0 ? [] : [MutationsApplied.make({ mutations: appliedMutations })]),
        ])

        yield* Effect.forEach(readers, sendChangesAfterRequestCursor, { discard: true })

        return yield* Effect.forever(Effect.andThen(sendPendingReads, Effect.sleep(minReadInterval)))
      }).pipe(
        Effect.catchTag("SyncStorageError", (error) =>
          Effect.andThen(
            Effect.logWarning("rowcast: a sync stream ended on a storage error; the client reconnects", error),
            Queue.end(messages),
          ),
        ),
      ),
    { bufferSize: messageBufferSize, strategy: "suspend" },
  )
