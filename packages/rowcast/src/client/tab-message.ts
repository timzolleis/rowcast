import { Schema } from "effect"
import { SyncMessage } from "../sync-message.ts"
import { SyncVersion } from "../sync-version.ts"

export const FrameStored = Schema.TaggedStruct("FrameStored", {
  viewName: Schema.String,
  audienceKey: Schema.String,
  cursor: SyncVersion,
  resets: Schema.Boolean,
  changedIds: Schema.Array(Schema.String),
  removedIds: Schema.Array(Schema.String),
  confirmedWriteIds: Schema.Array(Schema.String),
})

export const MessageRelayed = Schema.TaggedStruct("MessageRelayed", { message: SyncMessage })

export const TabStateChanged = Schema.TaggedStruct("TabStateChanged", {
  tabId: Schema.String,
  watchedAudienceKeys: Schema.Array(Schema.String),
  unconfirmedWriteIds: Schema.Array(Schema.String),
})

export type TabStateChanged = typeof TabStateChanged.Type

export const LeaderStarted = Schema.TaggedStruct("LeaderStarted", {})

export const TabMessage = Schema.Union([FrameStored, MessageRelayed, TabStateChanged, LeaderStarted])

export type TabMessage = typeof TabMessage.Type
