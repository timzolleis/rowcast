import { Effect, HashMap, Match, Option, PubSub, Queue, Ref, Stream } from "effect"
import type { Cause } from "effect"
import { RowSelection } from "../row-selection.ts"
import { AudienceDropped, AudienceRefused, RowsFrame, WritesFinished } from "../sync-message.ts"
import type { SyncedRow, SyncMessage, SyncRequest } from "../sync-message.ts"
import { firstSyncVersion } from "../sync-version.ts"
import type { SyncVersion } from "../sync-version.ts"
import { SyncStore } from "./sync-store.ts"
import type { Feed, FinishedWrite, SyncStoreError } from "./sync-store.ts"
import { SyncWake, viewAudienceWakeKey } from "./sync-wake.ts"
import type { SyncWakeKey } from "./sync-wake.ts"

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
  readonly finishedWrites: boolean
}

const noPendingReads: PendingReads = { readers: new Set(), finishedWrites: false }

const readerFeed = (reader: ViewAudienceReader): Feed => ({
  viewName: reader.view.name,
  audienceKey: reader.audience.key,
})

const finishedWriteMessage = (writes: ReadonlyArray<FinishedWrite>) =>
  WritesFinished.make({
    writes: writes.map(({ writeId, changedFeeds }) => ({ writeId, changedViewAudiences: changedFeeds })),
  })

const readerWakeKey = (reader: ViewAudienceReader) => viewAudienceWakeKey(readerFeed(reader))

export const openSyncStream = <Requirements>(input: {
  readonly pageSize: number
  readonly viewReaders: ReadonlyArray<
    (watchedAudienceKeys: ReadonlyArray<string>) => Effect.Effect<ViewReaders, never, Requirements>
  >
  readonly request: SyncRequest
}): Stream.Stream<SyncMessage, never, Requirements | SyncStore | SyncWake> =>
  Stream.callback<SyncMessage, never, Requirements | SyncStore | SyncWake>(
    (messages: Queue.Queue<SyncMessage, Cause.Done>) =>
      Effect.gen(function* () {
        const { pageSize, request } = input
        const syncStore = yield* SyncStore
        const syncWake = yield* SyncWake
        const wakeKeys = yield* syncWake.subscribe

        const resolvedViews = yield* Effect.forEach(input.viewReaders, (resolveReaders) =>
          resolveReaders(request.watchedAudienceKeys),
        )

        const readers = resolvedViews.flatMap((viewReaders) => viewReaders.readers)
        const refusedKeys = [...new Set(resolvedViews.flatMap((viewReaders) => viewReaders.refusedKeys))]
        const readerPerWakeKey = HashMap.fromIterable(readers.map((reader) => [readerWakeKey(reader), reader] as const))

        const cursorPerWakeKey = yield* Ref.make(
          HashMap.fromIterable(
            request.cursors.map(
              ({ viewName, audienceKey, cursor }) => [viewAudienceWakeKey({ viewName, audienceKey }), cursor] as const,
            ),
          ),
        )

        const setCursor = (reader: ViewAudienceReader, cursor: SyncVersion) =>
          Ref.update(cursorPerWakeKey, HashMap.set(readerWakeKey(reader), cursor))

        const sendRowsFrame = (frame: {
          readonly reader: ViewAudienceReader
          readonly cursor: SyncVersion
          readonly resets: boolean
          readonly changed: ReadonlyArray<SyncedRow>
          readonly removedIds: ReadonlyArray<string>
          readonly confirmedWriteIds: ReadonlyArray<string>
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
              confirmedWriteIds: frame.confirmedWriteIds,
            }),
          )

        const sendChangesAfter = (
          reader: ViewAudienceReader,
          cursor: SyncVersion,
        ): Effect.Effect<void, SyncStoreError> =>
          Effect.gen(function* () {
            const rowVersions = yield* syncStore.changesAfter(readerFeed(reader), { cursor, limit: pageSize })

            const newestRowVersion = rowVersions.at(-1)

            if (newestRowVersion === undefined) return

            const changedIds = rowVersions.map(({ rowId }) => rowId)
            const syncedRows = yield* reader.listRows(RowSelection.RowsWithIds({ ids: changedIds }))
            const listedIds = new Set(syncedRows.map(({ id }) => id))

            const confirmedWriteIds = yield* syncStore.confirmedWrites(readerFeed(reader), {
              clientId: request.clientId,
              after: cursor,
              through: newestRowVersion.version,
            })

            yield* sendRowsFrame({
              reader,
              cursor: newestRowVersion.version,
              resets: false,
              changed: syncedRows,
              removedIds: changedIds.filter((changedId) => !listedIds.has(changedId)),
              confirmedWriteIds,
            })

            yield* setCursor(reader, newestRowVersion.version)

            if (rowVersions.length === pageSize) yield* sendChangesAfter(reader, newestRowVersion.version)
          })

        const sendFirstLoadPage = (pageInput: {
          readonly reader: ViewAudienceReader
          readonly loadCursor: SyncVersion
          readonly lastId: Option.Option<string>
        }): Effect.Effect<void, SyncStoreError> =>
          Effect.gen(function* () {
            const { reader, loadCursor, lastId } = pageInput
            const syncedRows = yield* reader.listRows(RowSelection.RowsPage({ lastId, limit: pageSize }))
            const lastRow = syncedRows.at(-1)
            const isLastPage = lastRow === undefined || syncedRows.length < pageSize

            const confirmedWriteIds = isLastPage
              ? yield* syncStore.confirmedWrites(readerFeed(reader), {
                  clientId: request.clientId,
                  after: firstSyncVersion,
                  through: loadCursor,
                })
              : []

            yield* sendRowsFrame({
              reader,
              cursor: isLastPage ? loadCursor : firstSyncVersion,
              resets: Option.isNone(lastId),
              changed: syncedRows,
              removedIds: [],
              confirmedWriteIds,
            })

            if (isLastPage) return

            yield* sendFirstLoadPage({ reader, loadCursor, lastId: Option.some(lastRow.id) })
          })

        const sendFirstLoad = (reader: ViewAudienceReader) =>
          Effect.gen(function* () {
            const { latest: loadCursor } = yield* syncStore.cursorRange(readerFeed(reader))

            yield* sendFirstLoadPage({ reader, loadCursor, lastId: Option.none() })
            yield* setCursor(reader, loadCursor)
            yield* sendChangesAfter(reader, loadCursor)
          })

        const sendReaderChanges = (reader: ViewAudienceReader) =>
          Effect.flatMap(Ref.get(cursorPerWakeKey), (cursors) =>
            Option.match(HashMap.get(cursors, readerWakeKey(reader)), {
              onNone: () => sendFirstLoad(reader),
              onSome: (cursor) => sendChangesAfter(reader, cursor),
            }),
          )

        const sendChangesAfterRequestCursor = (reader: ViewAudienceReader) =>
          Effect.flatMap(Ref.get(cursorPerWakeKey), (cursors) =>
            Option.match(HashMap.get(cursors, readerWakeKey(reader)), {
              onNone: () => sendFirstLoad(reader),
              onSome: (cursor) =>
                Effect.gen(function* () {
                  const { oldest, latest } = yield* syncStore.cursorRange(readerFeed(reader))

                  yield* cursor >= oldest && cursor <= latest ? sendChangesAfter(reader, cursor) : sendFirstLoad(reader)
                }),
            }),
          )

        const droppedCursors = request.cursors.filter(
          ({ viewName, audienceKey }) => !HashMap.has(readerPerWakeKey, viewAudienceWakeKey({ viewName, audienceKey })),
        )

        const finishedWrites = yield* syncStore.finishedWrites({
          clientId: request.clientId,
          writeIds: request.unconfirmedWriteIds,
        })

        const finishedWritesPosition = yield* Ref.make(finishedWrites.position)

        const sendNewlyFinishedWrites = Effect.gen(function* () {
          const newlyFinished = yield* syncStore.finishedWritesAfter({
            clientId: request.clientId,
            position: yield* Ref.get(finishedWritesPosition),
          })

          yield* Ref.set(finishedWritesPosition, newlyFinished.position)

          if (newlyFinished.writes.length === 0) return

          yield* Queue.offer(messages, finishedWriteMessage(newlyFinished.writes))
        })

        const pendingReads = yield* Ref.make(noPendingReads)
        const readsWaiting = yield* Queue.dropping<void>(1)

        const pendingReadsAfterWakes = (pending: PendingReads, takenWakeKeys: ReadonlyArray<SyncWakeKey>) => {
          const pendingReaders = new Set(pending.readers)
          let pendingFinishedWrites = pending.finishedWrites

          for (const wakeKey of takenWakeKeys) {
            Match.value(wakeKey).pipe(
              Match.tagsExhaustive({
                EveryStreamWake: () => {
                  for (const reader of readers) pendingReaders.add(reader)

                  pendingFinishedWrites = true
                },
                ClientWake: ({ clientId }) => {
                  if (clientId === request.clientId) pendingFinishedWrites = true
                },
                ViewAudienceWake: (viewAudienceWake) => {
                  Option.map(HashMap.get(readerPerWakeKey, viewAudienceWake), (reader) => pendingReaders.add(reader))
                },
              }),
            )
          }

          return { readers: pendingReaders, finishedWrites: pendingFinishedWrites }
        }

        const collectWakes = Effect.forever(
          Effect.gen(function* () {
            const takenWakeKeys = yield* PubSub.takeAll(wakeKeys)

            const pending = yield* Ref.updateAndGet(pendingReads, (current) =>
              pendingReadsAfterWakes(current, takenWakeKeys),
            )

            if (pending.readers.size > 0 || pending.finishedWrites) yield* Queue.offer(readsWaiting, undefined)
          }),
        )

        const sendPendingReads = Effect.gen(function* () {
          yield* Queue.take(readsWaiting)

          const pending = yield* Ref.getAndSet(pendingReads, noPendingReads)

          yield* Effect.forEach(
            readers.filter((reader) => pending.readers.has(reader)),
            sendReaderChanges,
            { discard: true },
          )

          if (pending.finishedWrites) yield* sendNewlyFinishedWrites
        })

        yield* Queue.offerAll(messages, [
          ...refusedKeys.map((audienceKey): SyncMessage => AudienceRefused.make({ audienceKey })),
          ...droppedCursors.map(({ viewName, audienceKey }): SyncMessage =>
            AudienceDropped.make({ viewName, audienceKey }),
          ),
          ...(finishedWrites.writes.length === 0 ? [] : [finishedWriteMessage(finishedWrites.writes)]),
        ])

        yield* Effect.forkScoped(collectWakes)
        yield* Effect.forEach(readers, sendChangesAfterRequestCursor, { discard: true })

        return yield* Effect.forever(sendPendingReads)
      }).pipe(
        Effect.catchTag("SyncStoreError", (error) =>
          Effect.andThen(
            Effect.logWarning("rowcast: a sync stream ended on a storage error; the client reconnects", error),
            Queue.end(messages),
          ),
        ),
      ),
    { bufferSize: messageBufferSize, strategy: "suspend" },
  )
