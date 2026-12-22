import { Effect, HashMap, Option, Queue, Ref, Stream } from "effect"
import type { Cause } from "effect"
import { RowSelection } from "../row-selection.ts"
import { AudienceDropped, AudienceRefused, RowsFrame } from "../sync-message.ts"
import type { SyncedRow, SyncMessage, SyncRequest } from "../sync-message.ts"
import { firstSyncVersion } from "../sync-version.ts"
import type { SyncVersion } from "../sync-version.ts"
import type { SyncStorage, SyncStorageError } from "./sync-storage.ts"
import { everyStreamSyncKey, viewAudienceSyncKey } from "./sync-reactivity.ts"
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

const readerViewAudience = (reader: ViewAudienceReader) => ({ view: reader.view, audience: reader.audience })

const readerSyncKey = (reader: ViewAudienceReader) =>
  viewAudienceSyncKey({ viewName: reader.view.name, audienceKey: reader.audience.key })

export const openSyncStream = (input: {
  readonly pageSize: number
  readonly viewReaders: ReadonlyArray<ViewReaders>
  readonly request: SyncRequest
  readonly syncStorage: SyncStorage["Service"]
  readonly syncReactivity: SyncReactivity["Service"]
}): Stream.Stream<SyncMessage> =>
  Stream.callback<SyncMessage>(
    (messages: Queue.Queue<SyncMessage, Cause.Done>) =>
      Effect.gen(function* () {
        const { pageSize, request, syncStorage, syncReactivity } = input

        const readers = input.viewReaders.flatMap((viewReaders) => viewReaders.readers)
        const refusedKeys = [...new Set(input.viewReaders.flatMap((viewReaders) => viewReaders.refusedKeys))]
        const readerPerSyncKey = HashMap.fromIterable(readers.map((reader) => [readerSyncKey(reader), reader] as const))

        const changedReaders = yield* Queue.unbounded<ReadonlyArray<ViewAudienceReader>>()

        const registerChanges = (syncKey: string, readersToRead: ReadonlyArray<ViewAudienceReader>) =>
          syncReactivity.registerUnsafe([syncKey], () => {
            Queue.offerUnsafe(changedReaders, readersToRead)
          })

        yield* Effect.acquireRelease(
          Effect.sync(() => [
            ...readers.map((reader) => registerChanges(readerSyncKey(reader), [reader])),
            registerChanges(everyStreamSyncKey, readers),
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

            yield* sendRowsFrame({
              reader,
              cursor: newestRowVersion.version,
              resets: false,
              changed: syncedRows,
              removedIds: changedIds.filter((changedId) => !listedIds.has(changedId)),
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

            yield* sendRowsFrame({
              reader,
              cursor: isLastPage ? loadCursor : firstSyncVersion,
              resets: Option.isNone(lastId),
              changed: syncedRows,
              removedIds: [],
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

        const sendChangedReaders = Effect.gen(function* () {
          const readersToRead = new Set((yield* Queue.takeAll(changedReaders)).flat())

          yield* Effect.forEach(
            readers.filter((reader) => readersToRead.has(reader)),
            sendReaderChanges,
            { discard: true },
          )
        })

        yield* Queue.offerAll(messages, [
          ...refusedKeys.map((audienceKey): SyncMessage => AudienceRefused.make({ audienceKey })),
          ...droppedCursors.map(({ viewName, audienceKey }): SyncMessage =>
            AudienceDropped.make({ viewName, audienceKey }),
          ),
        ])

        yield* Effect.forEach(readers, sendChangesAfterRequestCursor, { discard: true })

        return yield* Effect.forever(sendChangedReaders)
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
