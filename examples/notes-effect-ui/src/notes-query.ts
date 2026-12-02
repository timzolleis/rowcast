import { SyncedQuery } from "@rowcast/core/effect-ui"
import { Notes } from "rowcast-example-notes/notes-app"
import { AppSyncClient } from "./notes-client.ts"

export class NotesQuery extends SyncedQuery.Service<NotesQuery>()("notes-effect-ui/NotesQuery", {
  syncClient: AppSyncClient,
  view: Notes,
}) {}
