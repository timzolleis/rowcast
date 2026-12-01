import { Schema } from "effect"

export const SyncVersion = Schema.Int.pipe(Schema.brand("SyncVersion"))

export type SyncVersion = typeof SyncVersion.Type

export const firstSyncVersion = SyncVersion.make(0)
