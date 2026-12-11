import { PgClient } from "@effect/sql-pg"
import type { PgConnection } from "@effect/sql-pg"
import { Deferred, Effect, Layer, Option, Predicate, Queue, Schedule, Schema } from "effect"
import { Reactivity } from "effect/reactivity"
import { everyStreamSyncKey, SyncReactivity } from "./sync-reactivity.ts"
import { syncTablePlacement } from "./sync-table-placement.ts"
import type { SyncTablePlacementOptions } from "./sync-table-placement.ts"

const payloadByteLimit = 7999

const reconnectSchedule = Schedule.min([Schedule.exponential("100 millis"), Schedule.spaced("5 seconds")])
const firstListenWait = "5 seconds"
const notifyRetrySchedule = Schedule.exponential("50 millis")

const InvalidationNotification = Schema.Struct({
  senderId: Schema.String,
  keys: Schema.Array(Schema.String),
})

const InvalidationNotificationJson = Schema.fromJsonString(InvalidationNotification)

const encodeInvalidationNotification = Schema.encodeSync(InvalidationNotificationJson)
const decodeInvalidationNotification = Schema.decodeUnknownOption(InvalidationNotificationJson)
const utf8Encoder = new TextEncoder()

const utf8ByteLength = (text: string) => utf8Encoder.encode(text).length

const invalidationPayloads = (senderId: string, keys: ReadonlyArray<string>): ReadonlyArray<string> => {
  const emptyPayloadBytes = utf8ByteLength(encodeInvalidationNotification({ senderId, keys: [] }))
  const listedKeyBytes = (key: string) => utf8ByteLength(JSON.stringify(key)) + 1
  const keyChunks: Array<Array<string>> = []
  let chunkBytes = emptyPayloadBytes

  for (const key of keys) {
    const sendableKey = emptyPayloadBytes + listedKeyBytes(key) > payloadByteLimit ? everyStreamSyncKey : key

    const keyBytes = listedKeyBytes(sendableKey)
    const lastChunk = keyChunks.at(-1)

    if (lastChunk === undefined || chunkBytes + keyBytes > payloadByteLimit) {
      keyChunks.push([sendableKey])
      chunkBytes = emptyPayloadBytes + keyBytes
    } else {
      lastChunk.push(sendableKey)
      chunkBytes += keyBytes
    }
  }

  return keyChunks.map((chunkKeys) => encodeInvalidationNotification({ senderId, keys: chunkKeys }))
}

type ReactivityKeys = Parameters<Reactivity.Reactivity["invalidate"]>[0]

const isKeyList = (keys: ReactivityKeys): keys is ReadonlyArray<unknown> => Array.isArray(keys)

const isSendableKey = Predicate.or(
  Predicate.or(Predicate.isString, Predicate.isNumber),
  Predicate.or(Predicate.isBigInt, Predicate.isBoolean),
)

const sendableKeys = (keys: ReactivityKeys): ReadonlyArray<string> =>
  isKeyList(keys)
    ? keys.filter(isSendableKey).map(String)
    : Object.keys(keys).flatMap((key) => [
        key,
        ...(keys[key] ?? []).filter(isSendableKey).map((id) => `${key}:${String(id)}`),
      ])

const makeReactivity = (invalidationChannel: string) =>
  Effect.gen(function* () {
    const pgClient = yield* PgClient.PgClient
    const localReactivity = yield* Reactivity.make
    const listening = yield* Deferred.make<void>()
    const senderId = crypto.randomUUID()

    const receive = (notification: PgConnection.Notification) =>
      Option.match(decodeInvalidationNotification(notification.payload), {
        onNone: () =>
          Effect.logWarning("rowcast: an invalidation notification could not be read", notification.payload),
        onSome: (invalidationNotification) =>
          Effect.sync(() => {
            if (invalidationNotification.senderId !== senderId) {
              localReactivity.invalidateUnsafe(invalidationNotification.keys)
            }
          }),
      })

    const listenUntilDropped = Effect.scoped(
      Effect.gen(function* () {
        const notifications = yield* pgClient.listen(invalidationChannel)

        localReactivity.invalidateUnsafe([everyStreamSyncKey])
        yield* Deferred.succeed(listening, undefined)

        return yield* Effect.forever(Effect.flatMap(Queue.take(notifications), receive))
      }),
    )

    yield* Effect.forkScoped(
      listenUntilDropped.pipe(
        Effect.tapError((error) => Effect.logWarning("rowcast: the LISTEN connection dropped, reconnecting", error)),
        Effect.retry(reconnectSchedule),
      ),
    )

    yield* Effect.timeoutOption(Deferred.await(listening), firstListenWait)

    const notifyOtherServers = (keys: ReactivityKeys) =>
      Effect.forEach(
        invalidationPayloads(senderId, sendableKeys(keys)),
        (payload) => pgClient.notify(invalidationChannel, payload),
        { discard: true },
      ).pipe(
        Effect.retry({ schedule: notifyRetrySchedule, times: 3 }),
        Effect.catch((error) =>
          Effect.logWarning("rowcast: NOTIFY failed, other servers miss this invalidation", error),
        ),
      )

    const context = yield* Effect.context()

    const invalidate: Reactivity.Reactivity["invalidate"] = (keys) =>
      Effect.andThen(localReactivity.invalidate(keys), notifyOtherServers(keys))

    return SyncReactivity.of({
      ...localReactivity,
      invalidate,
      invalidateUnsafe: (keys) => {
        localReactivity.invalidateUnsafe(keys)
        Effect.runForkWith(context)(notifyOtherServers(keys))
      },
      mutation: (keys, effect) => Effect.tap(effect, invalidate(keys)),
    })
  })

const layerOptions = (options: SyncTablePlacementOptions): Layer.Layer<SyncReactivity, never, PgClient.PgClient> =>
  Layer.effect(SyncReactivity, makeReactivity(syncTablePlacement(options).invalidationChannel))

const layer = layerOptions({})

export const PgSyncReactivity = { layer, layerOptions }
