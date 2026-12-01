import { expect, it, layer } from "@effect/vitest"
import { DateTime, Effect, Layer, Option, Schema } from "effect"
import { Audience } from "../src/audience.ts"
import {
  BatchAudience,
  BatchAudienceLayer,
  CurrentUser,
  OrganizationAudience,
  OrganizationAudienceLayer,
} from "./fixtures/notes-app.ts"

const currentUser = CurrentUser.of({
  userId: "user_1",
  organizationIds: ["org_1", "org_2"],
  readableBatchIds: ["batch_1"],
})

layer(Layer.mergeAll(OrganizationAudienceLayer, BatchAudienceLayer))("Audience", (it) => {
  it.effect("an audience value carries its key fields and one key text", () =>
    Effect.sync(() => {
      const organizationAudience = OrganizationAudience.make({ organizationId: "org_1" })

      expect(organizationAudience.organizationId).toBe("org_1")
      expect(organizationAudience.audienceName).toBe("Organization")
      expect(organizationAudience.key).toBe("Organization:org_1")
    }),
  )

  it.effect("a key value with a separator in it stays one part of the key text", () =>
    Effect.sync(() => {
      expect(OrganizationAudience.make({ organizationId: "org:1" }).key).toBe("Organization:org%3A1")
    }),
  )

  it.effect("two audience kinds with the same key value have different key texts", () =>
    Effect.sync(() => {
      expect(BatchAudience.make({ batchId: "x" }).key).not.toBe(OrganizationAudience.make({ organizationId: "x" }).key)
    }),
  )

  it.effect("a key text decodes to the audience value it came from", () =>
    Effect.sync(() => {
      const organizationAudience = OrganizationAudience.make({ organizationId: "org:1" })

      expect(OrganizationAudience.decodeKey(organizationAudience.key)).toEqual(Option.some(organizationAudience))
      expect(OrganizationAudience.decodeKey("Batch:batch_1")).toEqual(Option.none())
    }),
  )

  it.effect("an eager audience holds what the current user's list says", () =>
    Effect.gen(function* () {
      const organizationAudience = yield* OrganizationAudience

      const { held, refusedKeys } = yield* organizationAudience
        .heldAudiences([])
        .pipe(Effect.provideService(CurrentUser, currentUser))

      expect(held.map((heldAudience) => heldAudience.key)).toEqual(["Organization:org_1", "Organization:org_2"])
      expect(refusedKeys).toEqual([])
    }),
  )

  it.effect("an on-demand audience holds a watched audience the user may access", () =>
    Effect.gen(function* () {
      const batchAudience = yield* BatchAudience

      const { held, refusedKeys } = yield* batchAudience
        .heldAudiences(["Batch:batch_1", "Organization:org_1"])
        .pipe(Effect.provideService(CurrentUser, currentUser))

      expect(held.map((heldAudience) => heldAudience.key)).toEqual(["Batch:batch_1"])
      expect(refusedKeys).toEqual([])
    }),
  )

  it.effect("an on-demand audience refuses a watched audience when ensureAccess fails", () =>
    Effect.gen(function* () {
      const batchAudience = yield* BatchAudience

      const { held, refusedKeys } = yield* batchAudience
        .heldAudiences(["Batch:batch_1", "Batch:batch_2"])
        .pipe(Effect.provideService(CurrentUser, currentUser))

      expect(held.map((heldAudience) => heldAudience.key)).toEqual(["Batch:batch_1"])
      expect(refusedKeys).toEqual(["Batch:batch_2"])
    }),
  )
})

class ShiftAudience extends Audience.Service<ShiftAudience>()("Shift", {
  key: { storeNumber: Schema.Int, startsAt: Schema.DateTimeUtc },
  syncMode: "on-demand",
}) {}

it("a key field of any encodable schema round-trips through the key text", () => {
  const shiftAudience = ShiftAudience.make({
    storeNumber: 7,
    startsAt: DateTime.makeUnsafe("2026-12-01T08:00:00.000Z"),
  })

  expect(shiftAudience.key).toBe("Shift:7:2026-12-01T08%3A00%3A00.000Z")
  expect(ShiftAudience.decodeKey(shiftAudience.key)).toEqual(Option.some(shiftAudience))
  expect(ShiftAudience.decodeKey("Shift:seven:2026-12-01T08%3A00%3A00.000Z")).toEqual(Option.none())
})

it("a key field named key or audienceName is refused by the compiler and at definition", () => {
  const defineAudienceWithKeyField = () =>
    Audience.Service<{}>()("Clash", {
      // @ts-expect-error a key field may not be named key
      key: { key: Schema.String },
      syncMode: "on-demand",
    })

  const defineAudienceWithAudienceNameField = () =>
    Audience.Service<{}>()("Clash", {
      // @ts-expect-error a key field may not be named audienceName
      key: { audienceName: Schema.String },
      syncMode: "on-demand",
    })

  expect(defineAudienceWithKeyField).toThrow("key field named key")
  expect(defineAudienceWithAudienceNameField).toThrow("key field named audienceName")
})
