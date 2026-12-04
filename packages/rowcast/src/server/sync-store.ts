import { Cause, Context, Effect, Schema } from "effect"
import type { Duration, Option } from "effect"
import type { SyncVersion } from "../sync-version.ts"

/**
 * One view's rows as one audience sees them. A client follows each feed it watches with its own cursor.
 */
export type Feed = { readonly viewName: string; readonly audienceKey: string }

/** Rows of a feed that a write changed, added or removed. */
export type FeedChange = Feed & { readonly rowIds: ReadonlyArray<string> }

/** The version at which a row last changed in a feed. */
export type RowVersion = { readonly rowId: string; readonly version: SyncVersion }

/** A write a client sent and waits to see confirmed. */
export type ClientWrite = { readonly clientId: string; readonly writeId: string }

/** A finished write and the feeds it changed, so the client knows which streams confirm it. */
export type FinishedWrite = { readonly writeId: string; readonly changedFeeds: ReadonlyArray<Feed> }

/**
 * A client's finished writes, and the position to read the next ones after. Positions belong to the store:
 * the stream only hands them back.
 */
export type FinishedWrites = { readonly writes: ReadonlyArray<FinishedWrite>; readonly position: number }

/** The cursors a feed can resume from: those from `oldest` to `latest`. Older ones load the feed from the start. */
export type CursorRange = { readonly oldest: SyncVersion; readonly latest: SyncVersion }

export class SyncStoreError extends Schema.TaggedError<SyncStoreError>()("SyncStoreError", {}, { httpApiStatus: 503 }) {
  /** Fails with a `SyncStoreError` whose `cause` holds the original failure. The cause never reaches clients. */
  static readonly wrap = <Success, Failure, Requirements>(
    effect: Effect.Effect<Success, Failure, Requirements>,
  ): Effect.Effect<Success, SyncStoreError, Requirements> =>
    Effect.catchCause(effect, (cause) => {
      const storeError = new SyncStoreError()

      Object.defineProperty(storeError, "cause", { value: Cause.squash(cause) })

      return Effect.fail(storeError)
    })
}

/**
 * Where sync keeps its change log and its record of finished writes. `PgSyncStore` is one; any store that keeps
 * the rules below works.
 *
 * Versions:
 * - Each feed numbers its changes 1, 2, 3, … with no gaps and no reuse; a feed without changes is at 0.
 * - A version is only visible once the change that holds it is committed, and never below a version already
 *   visible. Otherwise a client that read past it misses the row.
 * - A row keeps only its newest version in a feed.
 */
export class SyncStore extends Context.Service<
  SyncStore,
  {
    /**
     * Records changed rows as part of the caller's write: in its transaction, if it has one, so a rolled back
     * write records nothing. Versions may be given after commit; then `settle` must give them to any change
     * still waiting. The rows are tied to `write`, if given, so the stream can confirm it.
     */
    record(input: {
      readonly changes: ReadonlyArray<FeedChange>
      readonly write: Option.Option<ClientWrite>
    }): Effect.Effect<void, SyncStoreError>

    /** Rows of a feed changed after `cursor`, oldest first, at most `limit`. */
    changesAfter(
      feed: Feed,
      page: { readonly cursor: SyncVersion; readonly limit: number },
    ): Effect.Effect<ReadonlyArray<RowVersion>, SyncStoreError>

    /** The cursors the feed can resume from. */
    cursorRange(feed: Feed): Effect.Effect<CursorRange, SyncStoreError>

    /**
     * The client's writes whose newest row version in this feed is after `after` and at or below `through`:
     * the ones a frame that moves the cursor from `after` to `through` confirms.
     */
    confirmedWrites(
      feed: Feed,
      range: { readonly clientId: string; readonly after: SyncVersion; readonly through: SyncVersion },
    ): Effect.Effect<ReadonlyArray<string>, SyncStoreError>

    /** Records that a write's handler succeeded. Finishing a write twice records it once. */
    finishWrite(write: ClientWrite): Effect.Effect<void, SyncStoreError>

    /**
     * Which of these writes finished, and the client's position now: no later than the lookup, so a write
     * that finishes meanwhile is returned here, after the position, or both.
     */
    finishedWrites(input: {
      readonly clientId: string
      readonly writeIds: ReadonlyArray<string>
    }): Effect.Effect<FinishedWrites, SyncStoreError>

    /** The client's writes finished after `position`, in the order they finished. */
    finishedWritesAfter(input: {
      readonly clientId: string
      readonly position: number
    }): Effect.Effect<FinishedWrites, SyncStoreError>

    /** Gives versions to changes recorded but not yet versioned, as when the server stopped right after a commit. */
    readonly settle: Effect.Effect<void, SyncStoreError>

    /**
     * Deletes records older than `age`. A feed's `oldest` cursor moves past the versions deleted, so a client
     * behind it loads the feed from the start.
     */
    prune(age: Duration.Duration): Effect.Effect<void, SyncStoreError>
  }
>()("rowcast/SyncStore") {}
