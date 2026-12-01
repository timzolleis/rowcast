import { Context, Effect, Layer, Option, Queue, Schema, Stream } from "effect"
import type { Scope } from "effect"
import { TabMessage } from "./tab-message.ts"

export type SyncLeaderService = {
  readonly tabId: string
  readonly holdLeadership: Effect.Effect<void, never, Scope.Scope>
  readonly post: (tabMessage: TabMessage) => Effect.Effect<void>
  readonly tabMessages: Stream.Stream<TabMessage>
  readonly awaitTabClosed: (tabId: string) => Effect.Effect<void>
}

const singleTab = (): SyncLeaderService => ({
  tabId: crypto.randomUUID(),
  holdLeadership: Effect.void,
  post: () => Effect.void,
  tabMessages: Stream.never,
  awaitTabClosed: () => Effect.never,
})

const SyncLeaderReference = Context.Reference<SyncLeaderService>("rowcast/SyncLeader", { defaultValue: singleTab })

const holdLock = (lockName: string) =>
  Effect.acquireRelease(
    Effect.callback<() => void>((resume, signal) => {
      navigator.locks
        .request(lockName, { signal }, () =>
          signal.aborted
            ? Promise.resolve()
            : new Promise<void>((releaseLock) => {
                resume(Effect.succeed(releaseLock))
              }),
        )
        .catch(() => undefined)
    }),
    (releaseLock) => Effect.sync(releaseLock),
    { interruptible: true },
  )

const TabMessageJson = Schema.toCodecJson(TabMessage)

const layerBrowser = (name: string) =>
  Layer.effect(
    SyncLeaderReference,
    Effect.gen(function* () {
      const tabId = crypto.randomUUID()
      const tabLockName = (lockedTabId: string) => `rowcast:${name}:tab:${lockedTabId}`
      const receivedMessages = yield* Queue.unbounded<TabMessage>()
      const decodeTabMessage = Schema.decodeUnknownOption(TabMessageJson)
      const encodeTabMessage = Schema.encodeSync(TabMessageJson)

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
        holdLeadership: Effect.asVoid(holdLock(`rowcast:${name}:leader`)),
        post: (tabMessage) => Effect.sync(() => channel.postMessage(encodeTabMessage(tabMessage))),
        tabMessages: Stream.fromQueue(receivedMessages),
        awaitTabClosed: (closedTabId) =>
          Effect.promise((signal) => navigator.locks.request(tabLockName(closedTabId), { signal }, () => undefined)),
      }
    }),
  )

export const SyncLeader = Object.assign(SyncLeaderReference, { layerBrowser })
