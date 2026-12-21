import { PgliteClient } from "@effect/sql-pglite"
import { expect, it } from "@effect/vitest"
import { Context, Effect, Exit, Fiber, Layer, Queue, Ref, Schema, Stream } from "effect"
import { Audience } from "../src/audience.ts"
import { RowSelection } from "../src/row-selection.ts"
import { Rowcast } from "../src/rowcast.ts"
import { PgSyncStorage } from "../src/server/pg-sync-storage.ts"
import { SyncReactivity } from "../src/server/sync-reactivity.ts"
import { SyncServer } from "../src/server/sync-server.ts"
import type { SyncMessage } from "../src/sync-message.ts"
import { SyncVersion } from "../src/sync-version.ts"
import { SyncedView } from "../src/synced-view.ts"

class EveryoneAudience extends Audience.Service<EveryoneAudience>()("Everyone", { key: {}, syncMode: "eager" }) {}

const Counters = SyncedView.make("Counters", {
  audience: EveryoneAudience,
  row: Schema.Struct({ counterId: Schema.String, count: Schema.Number }),
  id: (counter) => counter.counterId,
})

const CounterSync = Rowcast.make("CounterSync", { pageSize: 2 }).add(Counters)

class CounterSyncServer extends SyncServer.Service<CounterSyncServer>()("test/CounterSyncServer", {
  sync: CounterSync,
}) {}

class CounterStore extends Context.Service<
  CounterStore,
  {
    readonly counts: Ref.Ref<ReadonlyMap<string, number>>
    readonly changedRowReads: Ref.Ref<ReadonlyArray<ReadonlyArray<string>>>
    readonly isBroken: Ref.Ref<boolean>
  }
>()("test/CounterStore") {}

const CounterStoreLayer = Layer.effect(
  CounterStore,
  Effect.all({
    counts: Ref.make<ReadonlyMap<string, number>>(new Map()),
    changedRowReads: Ref.make<ReadonlyArray<ReadonlyArray<string>>>([]),
    isBroken: Ref.make(false),
  }),
)

const CountersLayer = Counters.toLayer(
  Effect.gen(function* () {
    const { counts, changedRowReads, isBroken } = yield* CounterStore

    return {
      list: ({ selection }) =>
        RowSelection.$match(selection, {
          RowsPage: () => Effect.succeed([]),
          RowsWithIds: ({ ids }) =>
            Effect.gen(function* () {
              yield* Ref.update(changedRowReads, (reads) => [...reads, ids])

              if (yield* Ref.get(isBroken)) return yield* Effect.die("the read broke")

              const storedCounts = yield* Ref.get(counts)

              return ids.flatMap((counterId) => {
                const count = storedCounts.get(counterId)

                return count === undefined ? [] : [{ counterId, count }]
              })
            }),
        }),
      changes: [],
    }
  }),
)

const EveryoneAudienceLayer = EveryoneAudience.toLayer(
  Effect.succeed({ list: Effect.succeed([EveryoneAudience.make({})]), refreshOn: [] }),
)

// Built for each test, so that no test sees the versions of another.
const TestLayer = CounterSyncServer.layer.pipe(
  Layer.provide(Layer.mergeAll(CountersLayer, EveryoneAudienceLayer)),
  Layer.provideMerge(CounterStoreLayer),
  Layer.provideMerge(PgSyncStorage.layer),
  Layer.provideMerge(Layer.mergeAll(PgliteClient.layer(), SyncReactivity.layerMemory)),
)

const openLoadedStream = (clientId: string) =>
  Effect.gen(function* () {
    const syncServer = yield* CounterSyncServer
    const messages = yield* Queue.unbounded<SyncMessage>()

    const syncStream = yield* syncServer.getSyncStream({
      clientId,
      cursors: [],
      watchedAudienceKeys: [],
      unsettledMutationIds: [],
    })

    const stream = yield* Effect.forkScoped(Stream.runForEach(syncStream, (message) => Queue.offer(messages, message)))

    yield* Queue.take(messages)

    return { stream, nextMessage: Queue.take(messages) }
  })

const setCounts = (counts: ReadonlyMap<string, number>, changedIds: ReadonlyArray<string>) =>
  Effect.gen(function* () {
    const counterStore = yield* CounterStore
    const syncServer = yield* CounterSyncServer

    yield* Ref.set(counterStore.counts, counts)
    yield* syncServer.publishViewChanges([Counters.changed({ audience: EveryoneAudience.make({}), ids: changedIds })])
  })

it.effect("a changed row is read once for all streams of an audience, and again when it changes again", () =>
  Effect.gen(function* () {
    const { changedRowReads } = yield* CounterStore
    const streams = yield* Effect.forEach(["client_1", "client_2", "client_3"], openLoadedStream)
    const nextMessages = Effect.forEach(streams, ({ nextMessage }) => nextMessage)

    yield* setCounts(new Map([["counter_1", 1]]), ["counter_1"])

    for (const message of yield* nextMessages) {
      expect(message).toMatchObject({ cursor: 1, changed: [{ row: { count: 1 } }], removedIds: [] })
    }

    yield* setCounts(new Map([["counter_1", 2]]), ["counter_1", "counter_2"])

    for (const message of yield* nextMessages) {
      expect(message).toMatchObject({ changed: [{ row: { count: 2 } }], removedIds: ["counter_2"] })
    }

    expect(yield* Ref.get(changedRowReads)).toEqual([["counter_1"], ["counter_1", "counter_2"]])
  }).pipe(Effect.provide(TestLayer), Effect.scoped),
)

it.effect("a read that breaks is not shared with a client that connects later", () =>
  Effect.gen(function* () {
    const { isBroken } = yield* CounterStore
    const syncServer = yield* CounterSyncServer
    const { stream } = yield* openLoadedStream("client_1")

    yield* Ref.set(isBroken, true)
    yield* setCounts(new Map([["counter_1", 1]]), ["counter_1"])

    expect(Exit.isFailure(yield* Fiber.await(stream))).toBe(true)

    yield* Ref.set(isBroken, false)

    const reconnectedStream = yield* syncServer.getSyncStream({
      clientId: "client_1",
      cursors: [{ viewName: "Counters", audienceKey: EveryoneAudience.make({}).key, cursor: SyncVersion.make(0) }],
      watchedAudienceKeys: [],
      unsettledMutationIds: [],
    })

    expect(yield* Stream.runCollect(Stream.take(reconnectedStream, 1))).toMatchObject([
      { changed: [{ row: { count: 1 } }] },
    ])
  }).pipe(Effect.provide(TestLayer), Effect.scoped),
)
