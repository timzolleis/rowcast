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

      yield* Effect.forkScoped(
        Effect.repeat(syncStorage.numberLeftoverChanges, Schedule.spaced(options?.numberLeftoversEvery ?? "5 seconds")),
      )

      yield* Effect.forkScoped(
        Effect.repeat(
          syncStorage.deleteRecordsOlderThan(retention),
          Schedule.spaced(options?.deleteOldRecordsEvery ?? "1 hour"),
        ),
      )
    }),
  )

export const SyncMaintenance = { layer }
