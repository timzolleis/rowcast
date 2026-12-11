import { describe, expect, it } from "vitest"
import { syncTablePlacement } from "../src/server/sync-table-placement.ts"

describe("syncTablePlacement", () => {
  it("by default places bare table names in the schema rowcast", () => {
    const placement = syncTablePlacement()

    expect(placement.schema).toBe("rowcast")
    expect(placement.qualifiedNames.pendingChanges).toBe("rowcast.pending_changes")
    expect(placement.qualifiedNames.migrations).toBe("rowcast.migrations")
    expect(placement.localNames.appliedMutationsSequence).toBe("applied_mutations_sequence_seq")
    expect(placement.invalidationChannel).toBe("rowcast_invalidation_rowcast")
  })

  it("with a schema, places bare table names in it", () => {
    const placement = syncTablePlacement({ schema: "rowcast_orders" })

    expect(placement.qualifiedNames.rowVersions).toBe("rowcast_orders.row_versions")
    expect(placement.localNames.rowVersions).toBe("row_versions")
    expect(placement.invalidationChannel).toBe("rowcast_invalidation_rowcast_orders")
  })

  it("with a schema and a prefix, prefixes every name in the schema", () => {
    const placement = syncTablePlacement({ schema: "orders", prefix: "sync" })

    expect(placement.qualifiedNames.pendingChanges).toBe("orders.sync_pending_changes")
    expect(placement.qualifiedNames.migrations).toBe("orders.sync_migrations")
    expect(placement.localNames.pendingChangesIndex).toBe("sync_pending_changes_view_audience")
    expect(placement.localNames.mutationRowsKey).toBe("sync_mutation_rows_pkey")
    expect(placement.invalidationChannel).toBe("rowcast_invalidation_orders_sync")
  })

  it("refuses names Postgres would fold, read as a qualified name, or reserves", () => {
    expect(() => syncTablePlacement({ schema: "Orders" })).toThrow("lowercase letters")
    expect(() => syncTablePlacement({ schema: "app.sync" })).toThrow("lowercase letters")
    expect(() => syncTablePlacement({ schema: "" })).toThrow("lowercase letters")
    expect(() => syncTablePlacement({ schema: "pg_rowcast" })).toThrow("lowercase letters")
    expect(() => syncTablePlacement({ prefix: "app.sync" })).toThrow("lowercase letters")
    expect(() => syncTablePlacement({ prefix: "" })).toThrow("lowercase letters")
    expect(() => syncTablePlacement({ prefix: "1sync" })).toThrow("lowercase letters")
  })

  it("refuses a placement whose derived names pass 63 bytes, and keeps one that fits", () => {
    const longestSchema = "s".repeat(63 - "rowcast_invalidation_".length)

    expect(syncTablePlacement({ schema: longestSchema }).invalidationChannel).toHaveLength(63)
    expect(() => syncTablePlacement({ schema: `${longestSchema}s` })).toThrow("63 bytes")
    expect(() => syncTablePlacement({ schema: "orders", prefix: "p".repeat(33) })).toThrow("63 bytes")
    expect(
      syncTablePlacement({ schema: "o", prefix: "p".repeat(32) }).localNames.appliedMutationsSequence,
    ).toHaveLength(63)
  })
})
