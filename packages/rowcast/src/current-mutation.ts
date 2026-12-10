import { Context, Option } from "effect"
import type { ClientMutation } from "./server/sync-storage.ts"

export const CurrentMutation = Context.Reference<Option.Option<ClientMutation>>("rowcast/CurrentMutation", {
  defaultValue: () => Option.none(),
})
