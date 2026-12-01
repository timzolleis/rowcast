import { Context, Data, Effect, Layer, Option, Predicate, Queue, Ref, Schema, Stream } from "effect"
import type { Scope } from "effect"
import { SecureRandom } from "effect/crypto"
import { TabMessage } from "./tab-message.ts"

export type SyncLeaderService = {
  readonly tabId: string
  readonly sharesStream: boolean
  readonly lead: <WorkError, WorkRequires>(
    work: Effect.Effect<never, WorkError, WorkRequires>,
  ) => Effect.Effect<never, WorkError, WorkRequires>
  readonly awaitPageReactivated: Effect.Effect<void>
  readonly post: (tabMessage: TabMessage) => Effect.Effect<void>
  readonly tabMessages: Stream.Stream<TabMessage>
  readonly awaitTabClosed: (tabId: string) => Effect.Effect<void>
}

const singleTab = (): SyncLeaderService => ({
  tabId: SecureRandom.uuidV4Unsafe(),
  sharesStream: false,
  lead: (work) => work,
  awaitPageReactivated: Effect.never,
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

type PageActivity = {
  readonly awaitActive: Effect.Effect<void>
  readonly awaitInactive: Effect.Effect<void>
}

const alwaysActivePage: PageActivity = { awaitActive: Effect.void, awaitInactive: Effect.never }

const watchPageActivity = (eventTargets: PageEventTargets): Effect.Effect<PageActivity, never, Scope.Scope> =>
  Effect.map(
    Effect.acquireRelease(
      Effect.sync(() => {
        const pageState = { isActive: true }
        const activeWaiters = new Set<() => void>()
        const inactiveWaiters = new Set<() => void>()

        const setPageActive = (isActive: boolean) => () => {
          const resumedWaiters = isActive ? activeWaiters : inactiveWaiters

          pageState.isActive = isActive

          for (const resumeWaiter of [...resumedWaiters]) resumeWaiter()

          resumedWaiters.clear()
        }

        const markActive = setPageActive(true)
        const markInactive = setPageActive(false)

        const awaitPageState = (isActive: boolean) =>
          Effect.callback<void>((resume) => {
            const waiters = isActive ? activeWaiters : inactiveWaiters
            const resumeWaiter = () => resume(Effect.void)

            if (pageState.isActive === isActive) resumeWaiter()
            else waiters.add(resumeWaiter)

            return Effect.sync(() => waiters.delete(resumeWaiter))
          })

        eventTargets.window.addEventListener("pagehide", markInactive)
        eventTargets.window.addEventListener("pageshow", markActive)
        eventTargets.document.addEventListener("freeze", markInactive)
        eventTargets.document.addEventListener("resume", markActive)

        return {
          pageActivity: { awaitActive: awaitPageState(true), awaitInactive: awaitPageState(false) },
          removeListeners: () => {
            eventTargets.window.removeEventListener("pagehide", markInactive)
            eventTargets.window.removeEventListener("pageshow", markActive)
            eventTargets.document.removeEventListener("freeze", markInactive)
            eventTargets.document.removeEventListener("resume", markActive)
          },
        }
      }),
      (watchedPage) => Effect.sync(watchedPage.removeListeners),
    ),
    (watchedPage) => watchedPage.pageActivity,
  )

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

      const pageActivity = yield* Option.match(pageEventTargets, {
        onNone: () => Effect.succeed(alwaysActivePage),
        onSome: watchPageActivity,
      })

      const leadUntilPageInactive = <WorkError, WorkRequires>(work: Effect.Effect<never, WorkError, WorkRequires>) =>
        Effect.gen(function* () {
          yield* pageActivity.awaitActive

          const releaseLeaderLockRef = yield* Ref.make<Effect.Effect<void>>(Effect.void)

          const holdLeaderLock: Effect.Effect<void, never, Scope.Scope> = Effect.flatMap(
            holdLock(`rowcast:${name}:leader`),
            (releaseLock) => Ref.set(releaseLeaderLockRef, Effect.sync(releaseLock)),
          )

          yield* Effect.raceFirst(
            Effect.andThen(holdLeaderLock, work),
            Effect.andThen(pageActivity.awaitInactive, Effect.flatten(Ref.get(releaseLeaderLockRef))),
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
        awaitPageReactivated: Effect.andThen(pageActivity.awaitInactive, pageActivity.awaitActive),
        post: (tabMessage) => Effect.sync(() => channel.postMessage(encodeTabMessage(tabMessage))),
        tabMessages: Stream.fromQueue(receivedMessages),
        awaitTabClosed: (closedTabId) =>
          Effect.promise((signal) => navigator.locks.request(tabLockName(closedTabId), { signal }, () => undefined)),
      }
    }),
  )

export const SyncLeader = Object.assign(SyncLeaderReference, { layerBrowser })
