import { Data } from "effect"
import type { Option } from "effect"

export type RowSelection = Data.TaggedEnum<{
  RowsWithIds: { readonly ids: ReadonlyArray<string> }
  RowsPage: { readonly lastId: Option.Option<string>; readonly limit: number }
}>

export const RowSelection = Data.taggedEnum<RowSelection>()
