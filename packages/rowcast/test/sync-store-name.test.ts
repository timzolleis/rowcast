import { expect, it } from "@effect/vitest"
import { Schema } from "effect"
import { Audience } from "../src/audience.ts"
import { syncStoreName } from "../src/client/sync-store-name.ts"
import { Rowcast } from "../src/rowcast.ts"
import { SyncedView } from "../src/synced-view.ts"

class EveryoneAudience extends Audience.Service<EveryoneAudience>()("Everyone", { key: {}, syncMode: "eager" }) {}

const storeNameWithRow = (row: Schema.Codec<{ readonly noteId: string }, unknown>) =>
  syncStoreName(
    Rowcast.make("AppSync").add(
      SyncedView.make("Notes", { audience: EveryoneAudience, row, id: (note) => note.noteId }),
    ),
    "app-sync",
  )

const storeName = storeNameWithRow(Schema.Struct({ noteId: Schema.String, writtenAt: Schema.DateTimeUtc }))

it("the same rows give the same name in every page and build", () => {
  expect(storeNameWithRow(Schema.Struct({ noteId: Schema.String, writtenAt: Schema.DateTimeUtc }))).toBe(storeName)
  expect(storeName).toMatch(/^app-sync-[0-9a-z]+$/)
})

it("a field that is added, even an optional one, or stored differently gives another name", () => {
  const otherNames = [
    storeNameWithRow(
      Schema.Struct({ noteId: Schema.String, writtenAt: Schema.DateTimeUtc, title: Schema.optional(Schema.String) }),
    ),
    storeNameWithRow(Schema.Struct({ noteId: Schema.String, writtenAt: Schema.Number })),
    storeNameWithRow(Schema.Struct({ noteId: Schema.String, writtenAt: Schema.NullOr(Schema.DateTimeUtc) })),
  ]

  expect(new Set([storeName, ...otherNames]).size).toBe(4)
})
