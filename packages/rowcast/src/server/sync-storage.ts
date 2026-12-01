import { Context } from "effect"
import type { Duration, Effect, Option } from "effect"
import type { SyncVersion } from "../sync-version.ts"

export type ViewAudience = {
  readonly view: { readonly name: string }
  readonly audience: { readonly key: string }
}

export type ViewChange = ViewAudience & { readonly ids: ReadonlyArray<string> }

export type RowVersion = { readonly rowId: string; readonly version: SyncVersion }

export type ClientWrite = { readonly clientId: string; readonly writeId: string }

export type FinishedWrite = {
  readonly writeId: string
  readonly changedViewAudiences: ReadonlyArray<{ readonly viewName: string; readonly audienceKey: string }>
}

export class SyncStorage extends Context.Service<
  SyncStorage,
  {
    recordChanges(input: {
      readonly changes: ReadonlyArray<ViewChange>
      readonly clientWrite: Option.Option<ClientWrite>
    }): Effect.Effect<void>
    numberLeftoverChanges: Effect.Effect<void>
    listRowVersionsAfter(
      input: ViewAudience & { readonly cursor: SyncVersion; readonly limit: number },
    ): Effect.Effect<ReadonlyArray<RowVersion>>
    getLatestVersion(viewAudience: ViewAudience): Effect.Effect<SyncVersion>
    getPurgedVersion(viewAudience: ViewAudience): Effect.Effect<SyncVersion>
    listConfirmedWriteIds(
      input: ViewAudience & {
        readonly clientId: string
        readonly cursor: SyncVersion
        readonly frameCursor: SyncVersion
      },
    ): Effect.Effect<ReadonlyArray<string>>
    recordFinishedWrite(clientWrite: ClientWrite): Effect.Effect<void>
    listFinishedWrites(input: {
      readonly clientId: string
      readonly writeIds: ReadonlyArray<string>
    }): Effect.Effect<ReadonlyArray<FinishedWrite>>
    getFinishedWriteSequence(clientId: string): Effect.Effect<number>
    listFinishedWritesAfter(input: { readonly clientId: string; readonly sequence: number }): Effect.Effect<{
      readonly finishedWrites: ReadonlyArray<FinishedWrite>
      readonly sequence: number
    }>
    deleteRecordsOlderThan(retention: Duration.Duration): Effect.Effect<void>
  }
>()("rowcast/SyncStorage") {}
