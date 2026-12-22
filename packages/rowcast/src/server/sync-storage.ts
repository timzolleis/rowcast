import { Cause, Context, Effect, Schema } from "effect"
import type { Duration } from "effect"
import type { SyncVersion } from "../sync-version.ts"

export type ViewAudience = {
  readonly view: { readonly name: string }
  readonly audience: { readonly key: string }
}

export type ViewChange = ViewAudience & { readonly ids: ReadonlyArray<string> }

export type ViewAudienceVersion = {
  readonly viewName: string
  readonly audienceKey: string
  readonly version: SyncVersion
}

export type RowVersion = { readonly rowId: string; readonly version: SyncVersion }

export class SyncStorageError extends Schema.TaggedError<SyncStorageError>()(
  "SyncStorageError",
  {},
  { httpApiStatus: 503 },
) {
  static readonly refail = <Success, Failure, Requirements>(
    effect: Effect.Effect<Success, Failure, Requirements>,
  ): Effect.Effect<Success, SyncStorageError, Requirements> =>
    Effect.catchCause(effect, (cause) => {
      const storageError = new SyncStorageError()

      Object.defineProperty(storageError, "cause", { value: Cause.squash(cause) })

      return Effect.fail(storageError)
    })
}

export class SyncStorage extends Context.Service<
  SyncStorage,
  {
    appendChanges(input: { readonly changes: ReadonlyArray<ViewChange> }): Effect.Effect<void, SyncStorageError>
    numberLeftoverChanges: Effect.Effect<void, SyncStorageError>
    listRowVersionsAfter(
      input: ViewAudience & { readonly cursor: SyncVersion; readonly limit: number },
    ): Effect.Effect<ReadonlyArray<RowVersion>, SyncStorageError>
    getLatestVersion(viewAudience: ViewAudience): Effect.Effect<SyncVersion, SyncStorageError>
    /** Covers every change committed before the call: it first numbers those that are committed but not numbered yet. */
    listLatestVersions(input: {
      readonly viewName: string
      readonly audienceKeys: ReadonlyArray<string>
    }): Effect.Effect<ReadonlyArray<ViewAudienceVersion>, SyncStorageError>
    getPurgedVersion(viewAudience: ViewAudience): Effect.Effect<SyncVersion, SyncStorageError>
    deleteRecordsOlderThan(retention: Duration.Duration): Effect.Effect<void, SyncStorageError>
  }
>()("rowcast/SyncStorage") {}
