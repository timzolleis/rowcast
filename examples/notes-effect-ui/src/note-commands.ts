import { Command } from "@effect/ui"
import { Effect, Schema } from "effect"
import { Notes, OrganizationAudience } from "rowcast-example-notes/notes-app"
import { AppRpcClient, AppSyncClient } from "./notes-client.ts"

export class WriteFailed extends Schema.TaggedError<WriteFailed>()("WriteFailed", { reason: Schema.String }) {}

const asWriteFailed = (cause: { readonly message: string }) => new WriteFailed({ reason: cause.message })

export class AddNote extends Command.Service<AddNote>()("notes-effect-ui/AddNote", {
  args: { organizationId: Schema.String, title: Schema.String },
  success: Schema.Void,
  error: WriteFailed,
}) {
  static readonly layer = this.toLayer(
    Effect.gen(function* () {
      const syncClient = yield* AppSyncClient
      const rpcClient = yield* AppRpcClient

      const addNote = syncClient.action(Notes, {
        optimistic: (
          newNote: { readonly organizationId: string; readonly noteId: string; readonly title: string },
          notes,
        ) =>
          notes.insert(OrganizationAudience.make({ organizationId: newNote.organizationId }), {
            noteId: newNote.noteId,
            title: newNote.title,
          }),
        send: (newNote) => rpcClient.AddNote(newNote),
      })

      return ({ organizationId, title }) =>
        addNote({ organizationId, noteId: crypto.randomUUID(), title }).pipe(Effect.mapError(asWriteFailed))
    }),
  )
}

export class RenameNote extends Command.Service<RenameNote>()("notes-effect-ui/RenameNote", {
  args: { noteId: Schema.String, title: Schema.String },
  success: Schema.Void,
  error: WriteFailed,
}) {
  static readonly layer = this.toLayer(
    Effect.gen(function* () {
      const syncClient = yield* AppSyncClient
      const rpcClient = yield* AppRpcClient

      const renameNote = syncClient.action(Notes, {
        optimistic: (rename: { readonly noteId: string; readonly title: string }, notes) =>
          notes.update(rename.noteId, (note) => ({ ...note, title: rename.title })),
        send: (rename) => rpcClient.RenameNote(rename),
      })

      return (rename) => renameNote(rename).pipe(Effect.mapError(asWriteFailed))
    }),
  )
}
