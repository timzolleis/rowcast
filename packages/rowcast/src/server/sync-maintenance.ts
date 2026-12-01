import { Duration, Effect, Layer, Schedule } from "effect"
import { SyncStorage } from "./sync-storage.ts"

const layer = (options?: {
  readonly numberLeftoversEvery?: Duration.Input
  readonly keepRecordsFor?: Duration.Input
  readonly deleteOldRecordsEvery?: Duration.Input
}) =>
  Layer.effectDiscard(
    Effect.gen(function* () {
      const syncStorage = yield* SyncStorage
      const retention = Duration.fromInputUnsafe(options?.keepRecordsFor ?? "30 days")

      yield* syncStorage.numberLeftoverChanges.pipe(
        Effect.catchCause((cause) => Effect.logWarning("rowcast: numbering leftover changes failed", cause)),
        Effect.withTracerEnabled(false),
        Effect.repeat(Schedule.spaced(options?.numberLeftoversEvery ?? "5 seconds")),
        Effect.interruptible,
        Effect.forkScoped,
        Effect.annotateLogs({ module: "rowcast/SyncMaintenance", fiber: "numberLeftoverChanges" }),
      )

      yield* syncStorage.deleteRecordsOlderThan(retention).pipe(
        Effect.catchCause((cause) => Effect.logWarning("rowcast: deleting old change records failed", cause)),
        Effect.repeat(Schedule.spaced(options?.deleteOldRecordsEvery ?? "1 hour")),
        Effect.interruptible,
        Effect.forkScoped,
        Effect.annotateLogs({ module: "rowcast/SyncMaintenance", fiber: "deleteRecordsOlderThan" }),
      )
    }),
  )

export const SyncMaintenance = { layer }
