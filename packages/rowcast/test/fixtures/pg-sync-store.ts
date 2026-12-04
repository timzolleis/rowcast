import { Effect, Layer } from "effect"
import { PgSyncStore } from "../../src/server/pg-sync-store.ts"
import type { PgSyncStoreOptions } from "../../src/server/pg-sync-store.ts"

export const migratedPgSyncStore = (options?: PgSyncStoreOptions) =>
  PgSyncStore.layer(options).pipe(Layer.provide(Layer.effectDiscard(Effect.orDie(PgSyncStore.migration(options)))))
