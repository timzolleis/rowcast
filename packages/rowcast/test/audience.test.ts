import { expect, layer } from "@effect/vitest"
import { Effect, Layer, Option } from "effect"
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
