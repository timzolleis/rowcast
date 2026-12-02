import { Context, Schema } from "effect"
import { Rpc, RpcGroup, RpcMiddleware } from "effect/rpc"
import { Audience, Rowcast, SyncedView, WriteConfirmationMiddleware } from "@rowcast/core"

export class CurrentUser extends Context.Service<
  CurrentUser,
  { readonly userId: string; readonly organizationIds: ReadonlyArray<string> }
>()("notes/CurrentUser") {}

export const Note = Schema.Struct({ noteId: Schema.String, title: Schema.String })

export type Note = typeof Note.Type

export const NoteWritten = Schema.TaggedStruct("NoteWritten", {
  organizationId: Schema.String,
  noteId: Schema.String,
})

export class OrganizationAudience extends Audience.Service<OrganizationAudience, { requires: CurrentUser }>()(
  "Organization",
  { key: { organizationId: Schema.String }, syncMode: "eager" },
) {}

export const Notes = SyncedView.make("Notes", {
  audience: OrganizationAudience,
  row: Note,
  id: (note) => note.noteId,
})

export const AppSync = Rowcast.make("AppSync").add(Notes)

export class SessionMiddleware extends RpcMiddleware.Service<SessionMiddleware, { provides: CurrentUser }>()(
  "notes/SessionMiddleware",
) {}

export const AddNote = Rpc.make("AddNote", {
  payload: { organizationId: Schema.String, noteId: Schema.String, title: Schema.String },
})

export const RenameNote = Rpc.make("RenameNote", { payload: { noteId: Schema.String, title: Schema.String } })

export const AppRpcs = RpcGroup.make(AddNote, RenameNote, AppSync.rpc)
  .middleware(SessionMiddleware)
  .middleware(WriteConfirmationMiddleware.Rpc)
