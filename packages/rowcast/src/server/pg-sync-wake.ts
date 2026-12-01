import { PgClient } from "@effect/sql-pg"
import type { PgConnection } from "@effect/sql-pg"
import { Deferred, Effect, Layer, Option, PubSub, Queue, Schedule, Schema } from "effect"
import { everyStreamWakeKey, SyncWake, SyncWakeKey } from "./sync-wake.ts"

const wakeChannel = "rowcast_sync_wake"
const payloadByteLimit = 7999

const reconnectSchedule = Schedule.min([Schedule.exponential("100 millis"), Schedule.spaced("5 seconds")])
const firstListenWait = "5 seconds"
const notifyRetrySchedule = Schedule.exponential("50 millis")

const WakeNotification = Schema.Struct({
  senderId: Schema.String,
  wakeKeys: Schema.Array(SyncWakeKey),
})

const WakeNotificationJson = Schema.fromJsonString(WakeNotification)
const WakeKeyJson = Schema.fromJsonString(SyncWakeKey)

const encodeWakeNotification = Schema.encodeSync(WakeNotificationJson)
const decodeWakeNotification = Schema.decodeUnknownOption(WakeNotificationJson)
const encodeWakeKey = Schema.encodeSync(WakeKeyJson)
const utf8Encoder = new TextEncoder()

const utf8ByteLength = (text: string) => utf8Encoder.encode(text).length

const wakePayloads = (senderId: string, wakeKeys: ReadonlyArray<SyncWakeKey>): ReadonlyArray<string> => {
  const emptyPayloadBytes = utf8ByteLength(encodeWakeNotification({ senderId, wakeKeys: [] }))
  const listedKeyBytes = (wakeKey: SyncWakeKey) => utf8ByteLength(encodeWakeKey(wakeKey)) + 1
  const wakeKeyChunks: Array<Array<SyncWakeKey>> = []
  let chunkBytes = emptyPayloadBytes

  for (const wakeKey of wakeKeys) {
    const sendableKey = emptyPayloadBytes + listedKeyBytes(wakeKey) > payloadByteLimit ? everyStreamWakeKey : wakeKey

    const keyBytes = listedKeyBytes(sendableKey)
    const lastChunk = wakeKeyChunks.at(-1)

    if (lastChunk === undefined || chunkBytes + keyBytes > payloadByteLimit) {
      wakeKeyChunks.push([sendableKey])
      chunkBytes = emptyPayloadBytes + keyBytes
    } else {
      lastChunk.push(sendableKey)
      chunkBytes += keyBytes
    }
  }

  return wakeKeyChunks.map((chunkKeys) => encodeWakeNotification({ senderId, wakeKeys: chunkKeys }))
}

const layer = Layer.effect(
  SyncWake,
  Effect.gen(function* () {
    const pgClient = yield* PgClient.PgClient
    const localWakeKeys = yield* PubSub.unbounded<SyncWakeKey>()
    const listening = yield* Deferred.make<void>()
    const senderId = crypto.randomUUID()

    const receive = (notification: PgConnection.Notification) =>
      Option.match(decodeWakeNotification(notification.payload), {
        onNone: () => Effect.logWarning("rowcast: a wake notification could not be read", notification.payload),
        onSome: (wakeNotification) =>
          wakeNotification.senderId === senderId
            ? Effect.void
            : Effect.asVoid(PubSub.publishAll(localWakeKeys, wakeNotification.wakeKeys)),
      })

    const listenUntilDropped = Effect.scoped(
      Effect.gen(function* () {
        const notifications = yield* pgClient.listen(wakeChannel)

        yield* PubSub.publish(localWakeKeys, everyStreamWakeKey)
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

    const notifyOtherServers = (wakeKeys: ReadonlyArray<SyncWakeKey>) =>
      Effect.forEach(wakePayloads(senderId, wakeKeys), (payload) => pgClient.notify(wakeChannel, payload), {
        discard: true,
      }).pipe(
        Effect.retry({ schedule: notifyRetrySchedule, times: 3 }),
        Effect.catch((error) => Effect.logWarning("rowcast: NOTIFY failed, other servers miss this wake", error)),
      )

    return SyncWake.of({
      notify: (wakeKeys) => Effect.andThen(PubSub.publishAll(localWakeKeys, wakeKeys), notifyOtherServers(wakeKeys)),
      subscribe: PubSub.subscribe(localWakeKeys),
    })
  }),
)

export const PgSyncWake = { layer }
