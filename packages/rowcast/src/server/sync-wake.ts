import { Context, Effect, Layer, PubSub, Schema } from "effect"
import type { Scope } from "effect"

export const ViewAudienceWake = Schema.TaggedStruct("ViewAudienceWake", {
  viewName: Schema.String,
  audienceKey: Schema.String,
})

export const ClientWake = Schema.TaggedStruct("ClientWake", { clientId: Schema.String })

export const EveryStreamWake = Schema.TaggedStruct("EveryStreamWake", {})

export const SyncWakeKey = Schema.Union([ViewAudienceWake, ClientWake, EveryStreamWake])

export type SyncWakeKey = typeof SyncWakeKey.Type

export const viewAudienceWakeKey = (input: { readonly viewName: string; readonly audienceKey: string }) =>
  ViewAudienceWake.make({ viewName: input.viewName, audienceKey: input.audienceKey })

export const clientWakeKey = (clientId: string) => ClientWake.make({ clientId })

export const everyStreamWakeKey = EveryStreamWake.make({})

export class SyncWake extends Context.Service<
  SyncWake,
  {
    notify(wakeKeys: ReadonlyArray<SyncWakeKey>): Effect.Effect<void>
    readonly subscribe: Effect.Effect<PubSub.Subscription<SyncWakeKey>, never, Scope.Scope>
  }
>()("rowcast/SyncWake") {
  static readonly layerMemory = Layer.effect(
    SyncWake,
    Effect.gen(function* () {
      const wakeKeys = yield* PubSub.unbounded<SyncWakeKey>()

      return SyncWake.of({
        notify: (notifiedKeys) => Effect.asVoid(PubSub.publishAll(wakeKeys, notifiedKeys)),
        subscribe: PubSub.subscribe(wakeKeys),
      })
    }),
  )
}
