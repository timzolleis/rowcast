import { expect, it } from "@effect/vitest"
import { Effect, Exit, Layer, Option, Queue, Schema, Scope, Stream } from "effect"
import { TestClock } from "effect/testing"
import { Audience } from "../src/audience.ts"
import { SyncClient } from "../src/client/sync-client.ts"
import { SyncRowStore } from "../src/client/sync-row-store.ts"
import { Rowcast } from "../src/rowcast.ts"
import type { SyncMessage, SyncRequest } from "../src/sync-message.ts"
import { SyncedView } from "../src/synced-view.ts"

class BatchAudience extends Audience.Service<BatchAudience>()("Batch", {
  key: { batchId: Schema.String },
  syncMode: "on-demand",
}) {}

const Documents = SyncedView.make("Documents", {
  audience: BatchAudience,
  row: Schema.Struct({ documentId: Schema.String }),
  id: (document) => document.documentId,
})

const AppSync = Rowcast.make("AppSync").add(Documents)

class AppSyncClient extends SyncClient.Service<AppSyncClient>()("test/AppSyncClient", { sync: AppSync }) {}

it.live(
  "an audience is watched while it has a watcher, and a stream that ends is opened again",
  () =>
    Effect.gen(function* () {
      const sentRequests = yield* Queue.unbounded<SyncRequest>()
      const streamEnds = yield* Queue.unbounded<void>()

      const clientContext = yield* Layer.build(
        AppSyncClient.layer((request) =>
          Stream.fromEffectDrain(Queue.offer(sentRequests, request)).pipe(
            Stream.concat(Stream.never),
            Stream.interruptWhen(Queue.take(streamEnds)),
            (messages): Stream.Stream<SyncMessage> => messages,
          ),
        ).pipe(Layer.provide(SyncRowStore.layerMemory)),
      )

      const syncClient = yield* Effect.provide(Effect.service(AppSyncClient), clientContext)
      const batchOne = BatchAudience.make({ batchId: "batch_1" })
      const firstRequest = yield* Queue.take(sentRequests)
      const watchScope = yield* Scope.make()

      yield* Effect.forkIn(Stream.runDrain(syncClient.watch(Documents, batchOne)), watchScope)

      const requestWhileWatched = yield* Queue.take(sentRequests)

      yield* Scope.close(watchScope, Exit.void)
      yield* Queue.offer(streamEnds, undefined)

      const requestOnceUnwatched = yield* Queue.take(sentRequests)

      expect(firstRequest.watchedAudienceKeys).toEqual([])
      expect(requestWhileWatched.watchedAudienceKeys).toEqual([batchOne.key])
      expect(requestOnceUnwatched.watchedAudienceKeys).toEqual([])
    }).pipe(Effect.scoped),
  20_000,
)

it.effect("a stream that stayed open without messages is opened again after one second, however often it ends", () =>
  Effect.gen(function* () {
    const sentRequests = yield* Queue.unbounded<SyncRequest>()
    const streamEnds = yield* Queue.unbounded<void>()

    yield* Layer.build(
      AppSyncClient.layer((request) =>
        Stream.fromEffectDrain(Queue.offer(sentRequests, request)).pipe(
          Stream.concat(Stream.never),
          Stream.interruptWhen(Queue.take(streamEnds)),
          (messages): Stream.Stream<SyncMessage> => messages,
        ),
      ).pipe(Layer.provide(SyncRowStore.layerMemory)),
    )

    const endIdleStream = Effect.gen(function* () {
      yield* TestClock.adjust("11 seconds")
      yield* Queue.offer(streamEnds, undefined)
      yield* TestClock.adjust("1 second")

      return yield* Queue.poll(sentRequests)
    })

    yield* TestClock.adjust("1 millis")
    yield* Queue.take(sentRequests)

    const reopenedRequests = [yield* endIdleStream, yield* endIdleStream, yield* endIdleStream, yield* endIdleStream]

    expect(reopenedRequests.map(Option.isSome)).toEqual([true, true, true, true])
  }).pipe(Effect.scoped),
)
