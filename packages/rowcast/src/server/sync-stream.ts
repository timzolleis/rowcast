import { Effect, HashMap, Match, Option, PubSub, Queue, Ref, Stream } from "effect"
import { RowSelection } from "../row-selection.ts"
import { AudienceDropped, AudienceRefused, RowsFrame, WritesFinished } from "../sync-message.ts"
import type { SyncedRow, SyncMessage, SyncRequest } from "../sync-message.ts"
import { firstSyncVersion } from "../sync-version.ts"
import type { SyncVersion } from "../sync-version.ts"
import { SyncStorage } from "./sync-storage.ts"
import { SyncWake, viewAudienceWakeKey } from "./sync-wake.ts"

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

const readerWakeKey = (reader: ViewAudienceReader) =>
  viewAudienceWakeKey({ viewName: reader.view.name, audienceKey: reader.audience.key })

export const openSyncStream = <Requirements>(input: {
  readonly pageSize: number
  readonly viewReaders: ReadonlyArray<
    (watchedAudienceKeys: ReadonlyArray<string>) => Effect.Effect<ViewReaders, never, Requirements>
  >
  readonly request: SyncRequest
}): Stream.Stream<SyncMessage, never, Requirements | SyncStorage | SyncWake> =>
  Stream.unwrap(
    Effect.gen(function* () {
      const { pageSize, request } = input
      const syncStorage = yield* SyncStorage
      const syncWake = yield* SyncWake
      const messages = yield* Queue.unbounded<SyncMessage>()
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

      const sendChangesAfter = (reader: ViewAudienceReader, cursor: SyncVersion): Effect.Effect<void> =>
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

          const confirmedWriteIds = yield* syncStorage.listConfirmedWriteIds({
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
            confirmedWriteIds,
          })

          yield* setCursor(reader, newestRowVersion.version)

          if (rowVersions.length === pageSize) yield* sendChangesAfter(reader, newestRowVersion.version)
        })

      const sendFirstLoadPage = (pageInput: {
        readonly reader: ViewAudienceReader
        readonly loadCursor: SyncVersion
        readonly lastId: Option.Option<string>
      }): Effect.Effect<void> =>
        Effect.gen(function* () {
          const { reader, loadCursor, lastId } = pageInput
          const syncedRows = yield* reader.listRows(RowSelection.RowsPage({ lastId, limit: pageSize }))
          const lastRow = syncedRows.at(-1)
          const isLastPage = lastRow === undefined || syncedRows.length < pageSize

          const confirmedWriteIds = isLastPage
            ? yield* syncStorage.listConfirmedWriteIds({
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
            confirmedWriteIds,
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
                const purgedVersion = yield* syncStorage.getPurgedVersion(readerViewAudience(reader))
                const latestVersion = yield* syncStorage.getLatestVersion(readerViewAudience(reader))
                const isKnownCursor = cursor >= purgedVersion && cursor <= latestVersion

                yield* isKnownCursor ? sendChangesAfter(reader, cursor) : sendFirstLoad(reader)
              }),
          }),
        )

      const droppedCursors = request.cursors.filter(
        ({ viewName, audienceKey }) => !HashMap.has(readerPerWakeKey, viewAudienceWakeKey({ viewName, audienceKey })),
      )

      const finishedWriteSequence = yield* Ref.make(yield* syncStorage.getFinishedWriteSequence(request.clientId))

      const sendNewlyFinishedWrites = Effect.gen(function* () {
        const newlyFinished = yield* syncStorage.listFinishedWritesAfter({
          clientId: request.clientId,
          sequence: yield* Ref.get(finishedWriteSequence),
        })

        yield* Ref.set(finishedWriteSequence, newlyFinished.sequence)

        if (newlyFinished.finishedWrites.length === 0) return

        yield* Queue.offer(messages, WritesFinished.make({ writes: newlyFinished.finishedWrites }))
      })

      const finishedWrites = yield* syncStorage.listFinishedWrites({
        clientId: request.clientId,
        writeIds: request.unconfirmedWriteIds,
      })

      yield* Queue.offerAll(messages, [
        ...refusedKeys.map((audienceKey): SyncMessage => AudienceRefused.make({ audienceKey })),
        ...droppedCursors.map(({ viewName, audienceKey }): SyncMessage =>
          AudienceDropped.make({ viewName, audienceKey }),
        ),
        ...(finishedWrites.length === 0 ? [] : [WritesFinished.make({ writes: finishedWrites })]),
      ])

      const sendEveryChange = Effect.andThen(
        Effect.forEach(readers, sendReaderChanges, { discard: true }),
        sendNewlyFinishedWrites,
      )

      const followWakes: Effect.Effect<never> = Effect.forever(
        Effect.flatMap(PubSub.take(wakeKeys), (wakeKey) =>
          Match.value(wakeKey).pipe(
            Match.tagsExhaustive({
              EveryStreamWake: () => sendEveryChange,
              ClientWake: ({ clientId }) => (clientId === request.clientId ? sendNewlyFinishedWrites : Effect.void),
              ViewAudienceWake: (viewAudienceWake) =>
                Option.match(HashMap.get(readerPerWakeKey, viewAudienceWake), {
                  onNone: () => Effect.void,
                  onSome: sendReaderChanges,
                }),
            }),
          ),
        ),
      )

      yield* Effect.forkScoped(
        Effect.andThen(Effect.forEach(readers, sendChangesAfterRequestCursor, { discard: true }), followWakes).pipe(
          Effect.catchCause((cause) => Queue.failCause(messages, cause)),
        ),
      )

      return Stream.fromQueue(messages)
    }),
  )
