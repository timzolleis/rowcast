import { Context, Effect, Option } from "effect"
import type { ClientMutation } from "./server/sync-storage.ts"

export const CurrentMutation = Context.Reference<Option.Option<ClientMutation>>("rowcast/CurrentMutation", {
  defaultValue: () => Option.none(),
})

/** Run by the client half of `MutationMiddleware` for each request it ties to the current mutation. */
export const OnMutationSent = Context.Reference<Effect.Effect<void>>("rowcast/OnMutationSent", {
  defaultValue: () => Effect.void,
})
