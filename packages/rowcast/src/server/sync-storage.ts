import { Cause, Context, Effect, Schema } from "effect"
import type { Duration, Option } from "effect"
import type { SyncVersion } from "../sync-version.ts"

export type ViewAudience = {
  readonly view: { readonly name: string }
  readonly audience: { readonly key: string }
}

export type ViewChange = ViewAudience & { readonly ids: ReadonlyArray<string> }

export type RowVersion = { readonly rowId: string; readonly version: SyncVersion }

export type ClientMutation = { readonly clientId: string; readonly mutationId: string }

export type FinishedWrite = {
  readonly mutationId: string
  readonly changedViewAudiences: ReadonlyArray<{ readonly viewName: string; readonly audienceKey: string }>
}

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
    recordChanges(input: {
      readonly changes: ReadonlyArray<ViewChange>
      readonly clientMutation: Option.Option<ClientMutation>
    }): Effect.Effect<void, SyncStorageError>
    numberLeftoverChanges: Effect.Effect<void, SyncStorageError>
    listRowVersionsAfter(
      input: ViewAudience & { readonly cursor: SyncVersion; readonly limit: number },
    ): Effect.Effect<ReadonlyArray<RowVersion>, SyncStorageError>
    getLatestVersion(viewAudience: ViewAudience): Effect.Effect<SyncVersion, SyncStorageError>
    getPurgedVersion(viewAudience: ViewAudience): Effect.Effect<SyncVersion, SyncStorageError>
    listConfirmedWriteIds(
      input: ViewAudience & {
        readonly clientId: string
        readonly cursor: SyncVersion
        readonly frameCursor: SyncVersion
      },
    ): Effect.Effect<ReadonlyArray<string>, SyncStorageError>
    recordFinishedWrite(clientMutation: ClientMutation): Effect.Effect<void, SyncStorageError>
    listFinishedWrites(input: {
      readonly clientId: string
      readonly mutationIds: ReadonlyArray<string>
    }): Effect.Effect<ReadonlyArray<FinishedWrite>, SyncStorageError>
    getFinishedWriteSequence(clientId: string): Effect.Effect<number, SyncStorageError>
    listFinishedWritesAfter(input: { readonly clientId: string; readonly sequence: number }): Effect.Effect<
      {
        readonly finishedWrites: ReadonlyArray<FinishedWrite>
        readonly sequence: number
      },
      SyncStorageError
    >
    deleteRecordsOlderThan(retention: Duration.Duration): Effect.Effect<void, SyncStorageError>
  }
>()("rowcast/SyncStorage") {}
