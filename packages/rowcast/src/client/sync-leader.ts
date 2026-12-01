import { Context, Data, Effect, Layer, Option, Predicate, Queue, Ref, Schema, Stream, SubscriptionRef } from "effect"
import type { Scope } from "effect"
import { SecureRandom } from "effect/crypto"
import { TabMessage } from "./tab-message.ts"

export type SyncLeaderService = {
  readonly tabId: string
  readonly sharesStream: boolean
  readonly lead: <WorkError, WorkRequires>(
    work: Effect.Effect<never, WorkError, WorkRequires>,
  ) => Effect.Effect<never, WorkError, WorkRequires>
  readonly post: (tabMessage: TabMessage) => Effect.Effect<void>
  readonly tabMessages: Stream.Stream<TabMessage>
  readonly awaitTabClosed: (tabId: string) => Effect.Effect<void>
}

const singleTab = (): SyncLeaderService => ({
  tabId: SecureRandom.uuidV4Unsafe(),
  sharesStream: false,
  lead: (work) => work,
  post: () => Effect.void,
  tabMessages: Stream.never,
  awaitTabClosed: () => Effect.never,
})

const SyncLeaderReference = Context.Reference<SyncLeaderService>("rowcast/SyncLeader", { defaultValue: singleTab })

export type PageEventTargets = {
  readonly window: Stream.EventListener<Event>
  readonly document: Stream.EventListener<Event>
}

export const PageEventTargets = Context.Reference<Option.Option<PageEventTargets>>("rowcast/PageEventTargets", {
  defaultValue: () =>
    Predicate.hasProperty(globalThis, "document")
      ? Option.some({ window: globalThis, document: globalThis.document })
      : Option.none(),
})

const pageActivityChanges = (pageEventTargets: Option.Option<PageEventTargets>): Stream.Stream<boolean> =>
  Option.match(pageEventTargets, {
    onNone: () => Stream.never,
    onSome: (eventTargets) =>
      Stream.mergeAll(
        [
          Stream.as(Stream.fromEventListener(eventTargets.window, "pagehide"), false),
          Stream.as(Stream.fromEventListener(eventTargets.window, "pageshow"), true),
          Stream.as(Stream.fromEventListener(eventTargets.document, "freeze"), false),
          Stream.as(Stream.fromEventListener(eventTargets.document, "resume"), true),
        ],
        { concurrency: "unbounded" },
      ),
  })

const awaitPageInactive = (pageEventTargets: Option.Option<PageEventTargets>) =>
  Option.match(pageEventTargets, {
    onNone: () => Effect.never,
    onSome: (eventTargets) =>
      Effect.callback<void>((resume) => {
        const resumeOnce = () => resume(Effect.void)

        eventTargets.window.addEventListener("pagehide", resumeOnce)
        eventTargets.document.addEventListener("freeze", resumeOnce)

        return Effect.sync(() => {
          eventTargets.window.removeEventListener("pagehide", resumeOnce)
          eventTargets.document.removeEventListener("freeze", resumeOnce)
        })
      }),
  })

export class LockRequestFailed extends Data.TaggedError("LockRequestFailed")<{ readonly lockName: string }> {}

const holdLock = (lockName: string) =>
  Effect.acquireRelease(
    Effect.callback<() => void>((resume, signal) => {
      const grantedLock = { release: (): void => undefined }

      navigator.locks
        .request(lockName, { signal }, () =>
          signal.aborted
            ? Promise.resolve()
            : new Promise<void>((releaseLock) => {
                grantedLock.release = releaseLock
                resume(Effect.succeed(releaseLock))
              }),
        )
        .catch(() => {
          if (!signal.aborted) resume(Effect.die(new LockRequestFailed({ lockName })))
        })

      return Effect.sync(() => grantedLock.release())
    }),
    (releaseLock) => Effect.sync(releaseLock),
    { interruptible: true },
  )

const TabMessageJson = Schema.toCodecJson(TabMessage)

const layerBrowser = (name: string) =>
  Layer.effect(
    SyncLeaderReference,
    Effect.gen(function* () {
      if (!Predicate.hasProperty(navigator, "locks")) return singleTab()

      const tabId = SecureRandom.uuidV4Unsafe()
      const tabLockName = (lockedTabId: string) => `rowcast:${name}:tab:${lockedTabId}`
      const receivedMessages = yield* Queue.unbounded<TabMessage>()
      const decodeTabMessage = Schema.decodeUnknownOption(TabMessageJson)
      const encodeTabMessage = Schema.encodeSync(TabMessageJson)
      const pageEventTargets = yield* PageEventTargets
      const isPageActiveRef = yield* SubscriptionRef.make(true)

      yield* Effect.forkScoped(
        Stream.runForEach(pageActivityChanges(pageEventTargets), (isPageActive) =>
          SubscriptionRef.set(isPageActiveRef, isPageActive),
        ),
      )

      const awaitPageActive = SubscriptionRef.changes(isPageActiveRef).pipe(Stream.filter(Boolean), Stream.runHead)

      const leadUntilPageInactive = <WorkError, WorkRequires>(work: Effect.Effect<never, WorkError, WorkRequires>) =>
        Effect.gen(function* () {
          yield* awaitPageActive

          const releaseLeaderLockRef = yield* Ref.make<Effect.Effect<void>>(Effect.void)

          const holdLeaderLock: Effect.Effect<void, never, Scope.Scope> = Effect.flatMap(
            holdLock(`rowcast:${name}:leader`),
            (releaseLock) => Ref.set(releaseLeaderLockRef, Effect.sync(releaseLock)),
          )

          yield* Effect.raceFirst(
            Effect.andThen(holdLeaderLock, work),
            awaitPageInactive(pageEventTargets).pipe(
              Effect.andThen(Effect.flatten(Ref.get(releaseLeaderLockRef))),
              Effect.andThen(SubscriptionRef.set(isPageActiveRef, false)),
            ),
          )
        }).pipe(Effect.scoped)

      yield* holdLock(tabLockName(tabId))

      const channel = yield* Effect.acquireRelease(
        Effect.sync(() => new BroadcastChannel(`rowcast:${name}`)),
        (openChannel) => Effect.sync(() => openChannel.close()),
      )

      channel.addEventListener("message", (messageEvent: MessageEvent<unknown>) => {
        Option.map(decodeTabMessage(messageEvent.data), (tabMessage) => Queue.offerUnsafe(receivedMessages, tabMessage))
      })

      return {
        tabId,
        sharesStream: true,
        lead: (work) => Effect.forever(leadUntilPageInactive(work)),
        post: (tabMessage) => Effect.sync(() => channel.postMessage(encodeTabMessage(tabMessage))),
        tabMessages: Stream.fromQueue(receivedMessages),
        awaitTabClosed: (closedTabId) =>
          Effect.promise((signal) => navigator.locks.request(tabLockName(closedTabId), { signal }, () => undefined)),
      }
    }),
  )

export const SyncLeader = Object.assign(SyncLeaderReference, { layerBrowser })
