import { Data, Record, Schema } from "effect"

export type SyncTablePlacementOptions = {
  readonly schema?: string | undefined
  readonly prefix?: string | undefined
}

const defaultSchema = "rowcast"
const postgresNameByteLimit = 63

const isPlacementName = Schema.is(Schema.String.check(Schema.isPattern(/^[a-z_][a-z0-9_]*$/)))

const objectNamesInSchema = {
  migrations: "migrations",
  pendingChanges: "pending_changes",
  pendingChangesIndex: "pending_changes_view_audience",
  versionCounters: "version_counters",
  rowVersions: "row_versions",
  mutationRows: "mutation_rows",
  mutationRowsKey: "mutation_rows_pkey",
  appliedMutations: "applied_mutations",
  appliedMutationsKey: "applied_mutations_pkey",
  appliedMutationsSequence: "applied_mutations_sequence_seq",
  writeRowsBeforeMutations: "write_rows",
  writeRowsKeyBeforeMutations: "write_rows_pkey",
  finishedWritesBeforeMutations: "finished_writes",
  finishedWritesKeyBeforeMutations: "finished_writes_pkey",
  finishedWritesSequenceBeforeMutations: "finished_writes_sequence_seq",
}

export type SyncObjectNames = { readonly [Name in keyof typeof objectNamesInSchema]: string }

export type SyncTablePlacement = {
  readonly schema: string
  readonly localNames: SyncObjectNames
  readonly qualifiedNames: SyncObjectNames
  readonly invalidationChannel: string
}

export class SyncTablePlacementRefused extends Data.TaggedError("SyncTablePlacementRefused")<{
  readonly schema: string
  readonly prefix: string | undefined
}> {
  override readonly message =
    "A schema and a table prefix are lowercase letters, digits and underscores, a schema does not start with pg_, and every name rowcast derives from them, its invalidation channel too, fits Postgres's 63 bytes."
}

const isAllowedSchema = (schema: string) => isPlacementName(schema) && !schema.startsWith("pg_")

export const syncTablePlacement = (options?: SyncTablePlacementOptions): SyncTablePlacement => {
  const schema = options?.schema ?? defaultSchema
  const prefix = options?.prefix
  const refused = new SyncTablePlacementRefused({ schema, prefix })

  if (!isAllowedSchema(schema)) throw refused

  if (prefix !== undefined && !isPlacementName(prefix)) throw refused

  const localNames = Record.map(objectNamesInSchema, (name) => (prefix === undefined ? name : `${prefix}_${name}`))
  const qualifiedNames = Record.map(localNames, (name) => `${schema}.${name}`)

  const invalidationChannel =
    prefix === undefined ? `rowcast_invalidation_${schema}` : `rowcast_invalidation_${schema}_${prefix}`

  const derivedNames = [schema, invalidationChannel, ...Object.values(localNames)]

  if (derivedNames.some((name) => name.length > postgresNameByteLimit)) throw refused

  return { schema, localNames, qualifiedNames, invalidationChannel }
}
