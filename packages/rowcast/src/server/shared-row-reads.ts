import { Array, Cache, Effect, Exit, Option, Request, RequestResolver } from "effect"
import type { SyncedRow } from "../sync-message.ts"
import type { SyncVersion } from "../sync-version.ts"
import type { RowVersion } from "./sync-storage.ts"

const sharedRowCapacity = 1000
const sharedRowTimeToLive = "10 seconds"

class RowRead extends Request.TaggedClass("RowRead")<
  { readonly audienceKey: string; readonly rowId: string; readonly version: SyncVersion },
  Option.Option<SyncedRow>
> {}

/**
 * Reads changed rows once for every stream of an audience. A stream asks for a row at a version it has seen, so the
 * read starts after that version was committed, and its row is good for every stream that asks for the same version. The
 * next change of the row has another version, and is read again.
 */
export const shareRowReads = (input: {
  readonly pageSize: number
  readonly listRowsWithIds: (input: {
    readonly audienceKey: string
    readonly ids: ReadonlyArray<string>
  }) => Effect.Effect<ReadonlyArray<SyncedRow>>
}) =>
  Effect.gen(function* () {
    const rowReads = yield* RequestResolver.makeGrouped<RowRead, string>({
      key: ({ request }) => request.audienceKey,
      resolver: (entries, audienceKey) =>
        Effect.map(
          input.listRowsWithIds({ audienceKey, ids: Array.dedupe(entries.map(({ request }) => request.rowId)) }),
          (syncedRows) => {
            const syncedRowPerId = new Map(syncedRows.map((syncedRow) => [syncedRow.id, syncedRow]))

            for (const entry of entries) {
              entry.completeUnsafe(Exit.succeed(Option.fromUndefinedOr(syncedRowPerId.get(entry.request.rowId))))
            }
          },
        ),
    }).pipe(
      RequestResolver.batchN(input.pageSize),
      RequestResolver.asCache({
        capacity: sharedRowCapacity,
        timeToLive: (readExit) => (Exit.isSuccess(readExit) ? sharedRowTimeToLive : 0),
      }),
    )

    return (audienceKey: string, rowVersions: ReadonlyArray<RowVersion>) =>
      Effect.map(
        Effect.forEach(
          rowVersions,
          ({ rowId, version }) => Cache.get(rowReads, new RowRead({ audienceKey, rowId, version })),
          { concurrency: "unbounded" },
        ),
        Array.getSomes,
      )
  })
