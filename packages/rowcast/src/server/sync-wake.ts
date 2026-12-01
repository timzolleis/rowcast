import { Context, Effect, Layer, PubSub } from "effect"
import type { Scope } from "effect"

export const viewAudienceWakeKey = (input: { readonly viewName: string; readonly audienceKey: string }) =>
  `${input.viewName}\u0000${input.audienceKey}`

export const clientWakeKey = (clientId: string) => `client\u0000${clientId}`

export const everyStreamWakeKey = "\u0000every-stream"

export class SyncWake extends Context.Service<
  SyncWake,
  {
    notify(wakeKeys: ReadonlyArray<string>): Effect.Effect<void>
    readonly subscribe: Effect.Effect<PubSub.Subscription<string>, never, Scope.Scope>
  }
>()("rowcast/SyncWake") {
  static readonly layerMemory = Layer.effect(
    SyncWake,
    Effect.gen(function* () {
      const wakeKeys = yield* PubSub.unbounded<string>()

      return SyncWake.of({
        notify: (notifiedKeys) => Effect.asVoid(PubSub.publishAll(wakeKeys, notifiedKeys)),
        subscribe: PubSub.subscribe(wakeKeys),
      })
    }),
  )
}
