import { Context, Option } from "effect"
import type { ClientWrite } from "./server/sync-storage.ts"

export const CurrentClientWrite = Context.Reference<Option.Option<ClientWrite>>("rowcast/CurrentClientWrite", {
  defaultValue: () => Option.none(),
})
