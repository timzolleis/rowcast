import { expect, layer } from "@effect/vitest"
import { Effect, Layer } from "effect"
import { AudienceAccessDenied } from "../src/audience.ts"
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

  it.effect("an eager audience lists what the current user holds", () =>
    Effect.gen(function* () {
      const organizationAudience = yield* OrganizationAudience
      const heldAudiences = yield* organizationAudience.list.pipe(Effect.provideService(CurrentUser, currentUser))

      expect(heldAudiences.map((heldAudience) => heldAudience.key)).toEqual([
        "Organization:org_1",
        "Organization:org_2",
      ])
    }),
  )

  it.effect("an on-demand audience lets a client watch what it may access", () =>
    Effect.gen(function* () {
      const batchAudience = yield* BatchAudience

      yield* batchAudience
        .ensureAccess(BatchAudience.make({ batchId: "batch_1" }))
        .pipe(Effect.provideService(CurrentUser, currentUser))
    }),
  )

  it.effect("an on-demand audience refuses when ensureAccess fails", () =>
    Effect.gen(function* () {
      const batchAudience = yield* BatchAudience

      const refusal = yield* batchAudience
        .ensureAccess(BatchAudience.make({ batchId: "batch_2" }))
        .pipe(Effect.provideService(CurrentUser, currentUser), Effect.flip)

      expect(refusal).toEqual(new AudienceAccessDenied({ audienceKey: "Batch:batch_2" }))
    }),
  )
})
