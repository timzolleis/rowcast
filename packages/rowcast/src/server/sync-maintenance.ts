import { Duration, Effect, Layer, Schedule } from "effect"
import { SyncStore } from "./sync-store.ts"

/**
 * Keeps the store in shape. Run it in one server process.
 * - `settleEvery`: how often to version changes left waiting when a server stopped right after a commit.
 * - `keepRecordsFor`: how long change records stay. A client away longer loads its feeds from the start.
 * - `pruneEvery`: how often to delete older records.
 */
const layer = (options?: {
  readonly settleEvery?: Duration.Input
  readonly keepRecordsFor?: Duration.Input
  readonly pruneEvery?: Duration.Input
}) =>
  Layer.effectDiscard(
    Effect.gen(function* () {
      const syncStore = yield* SyncStore
      const keepRecordsFor = Duration.fromInputUnsafe(options?.keepRecordsFor ?? "30 days")

      yield* syncStore.settle.pipe(
        Effect.catchCause((cause) => Effect.logWarning("rowcast: settling waiting changes failed", cause)),
        Effect.withTracerEnabled(false),
        Effect.repeat(Schedule.spaced(options?.settleEvery ?? "5 seconds")),
        Effect.interruptible,
        Effect.forkScoped,
        Effect.annotateLogs({ module: "rowcast/SyncMaintenance", fiber: "settle" }),
      )

      yield* syncStore.prune(keepRecordsFor).pipe(
        Effect.catchCause((cause) => Effect.logWarning("rowcast: pruning old change records failed", cause)),
        Effect.repeat(Schedule.spaced(options?.pruneEvery ?? "1 hour")),
        Effect.interruptible,
        Effect.forkScoped,
        Effect.annotateLogs({ module: "rowcast/SyncMaintenance", fiber: "prune" }),
      )
    }),
  )

export const SyncMaintenance = { layer }
