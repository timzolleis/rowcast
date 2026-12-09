import { Context, Layer } from "effect"
import { Reactivity } from "effect/reactivity"

export class SyncReactivity extends Context.Service<SyncReactivity, Reactivity.Reactivity>()("rowcast/SyncReactivity") {
  static readonly layerMemory = Layer.effect(SyncReactivity, Reactivity.make)
}

export const viewAudienceSyncKey = (input: { readonly viewName: string; readonly audienceKey: string }) =>
  JSON.stringify(["view-audience", input.viewName, input.audienceKey])

export const clientSyncKey = (clientId: string) => JSON.stringify(["client", clientId])

export const everyStreamSyncKey = JSON.stringify(["every-stream"])
