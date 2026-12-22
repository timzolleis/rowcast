import { Schema } from "effect"
import { SyncVersion } from "./sync-version.ts"

export const SyncedRow = Schema.Struct({ id: Schema.String, row: Schema.Unknown })

export type SyncedRow = typeof SyncedRow.Type

export const RowsFrame = Schema.TaggedStruct("RowsFrame", {
  viewName: Schema.String,
  audienceKey: Schema.String,
  cursor: SyncVersion,
  resets: Schema.Boolean,
  changed: Schema.Array(SyncedRow),
  removedIds: Schema.Array(Schema.String),
})

export const AudienceRefused = Schema.TaggedStruct("AudienceRefused", { audienceKey: Schema.String })

export const AudienceDropped = Schema.TaggedStruct("AudienceDropped", {
  viewName: Schema.String,
  audienceKey: Schema.String,
})

export const LatestVersions = Schema.TaggedStruct("LatestVersions", {
  versions: Schema.Array(Schema.Struct({ viewName: Schema.String, audienceKey: Schema.String, version: SyncVersion })),
})

export type LatestVersions = typeof LatestVersions.Type

export const SyncMessage = Schema.Union([RowsFrame, AudienceRefused, AudienceDropped, LatestVersions]).pipe(
  Schema.toTaggedUnion("_tag"),
)

export type SyncMessage = typeof SyncMessage.Type

export const SyncRequest = Schema.Struct({
  cursors: Schema.Array(Schema.Struct({ viewName: Schema.String, audienceKey: Schema.String, cursor: SyncVersion })),
  watchedAudienceKeys: Schema.Array(Schema.String),
  /** Ask for the latest versions of one view, answered with one `LatestVersions`, instead of a stream of changes. */
  latestVersionsOf: Schema.optionalKey(Schema.String),
})

export type SyncRequest = typeof SyncRequest.Type
