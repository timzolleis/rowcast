import { expect, it } from "@effect/vitest"
import { DateTime, Effect, Exit, Layer, Option, Queue, Schema, Scope, Stream } from "effect"
import { TestClock } from "effect/testing"
import { Audience } from "../src/audience.ts"
import { SyncClient } from "../src/client/sync-client.ts"
import { SyncRowStore } from "../src/client/sync-row-store.ts"
import { Rowcast } from "../src/rowcast.ts"
import { RowsFrame } from "../src/sync-message.ts"
import type { SyncMessage, SyncRequest } from "../src/sync-message.ts"
import { SyncVersion } from "../src/sync-version.ts"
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

class OrganizationAudience extends Audience.Service<OrganizationAudience>()("Organization", {
  key: { organizationId: Schema.String },
  syncMode: "eager",
}) {}

const Meetings = SyncedView.make("Meetings", {
  audience: OrganizationAudience,
  row: Schema.Struct({ meetingId: Schema.String, startsAt: Schema.DateTimeUtc }),
  id: (meeting) => meeting.meetingId,
})

const AppSync = Rowcast.make("AppSync").add(Documents).add(Meetings)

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

it.live("a row arrives in its JSON form and is watched in its decoded form", () =>
  Effect.gen(function* () {
    const organizationOne = OrganizationAudience.make({ organizationId: "org_1" })

    const meetingsFrame = RowsFrame.make({
      viewName: Meetings.name,
      audienceKey: organizationOne.key,
      cursor: SyncVersion.make(1),
      resets: true,
      changed: [{ id: "meeting_1", row: { meetingId: "meeting_1", startsAt: "2026-01-01T09:00:00.000Z" } }],
      removedIds: [],
      settledMutationIds: [],
    })

    const clientContext = yield* Layer.build(
      AppSyncClient.layer(() => Stream.concat(Stream.make(meetingsFrame), Stream.never)).pipe(
        Layer.provide(SyncRowStore.layerMemory),
      ),
    )

    const syncClient = yield* Effect.provide(Effect.service(AppSyncClient), clientContext)
    const meetings = yield* Stream.runHead(syncClient.watch(Meetings, organizationOne))

    expect(
      Option.map(meetings, (watchedMeetings) => watchedMeetings.map((meeting) => DateTime.formatIso(meeting.startsAt))),
    ).toEqual(Option.some(["2026-01-01T09:00:00.000Z"]))
  }).pipe(Effect.scoped),
)
