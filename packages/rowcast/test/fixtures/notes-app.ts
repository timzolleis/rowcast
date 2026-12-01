import { Context, Data, Effect, Schema } from "effect"
import { Audience } from "../../src/audience.ts"
import { Rowcast } from "../../src/rowcast.ts"
import { SyncedView } from "../../src/synced-view.ts"

export class CurrentUser extends Context.Service<
  CurrentUser,
  {
    readonly userId: string
    readonly organizationIds: ReadonlyArray<string>
    readonly readableBatchIds: ReadonlyArray<string>
  }
>()("test/CurrentUser") {}

export class BatchNotReadable extends Data.TaggedError("BatchNotReadable")<{ readonly batchId: string }> {}

export const Note = Schema.Struct({ noteId: Schema.String, title: Schema.String })

export const Document = Schema.Struct({ documentId: Schema.String, text: Schema.String })

export const NoteWrittenEvent = Schema.TaggedStruct("NoteWrittenEvent", {
  organizationId: Schema.String,
  noteId: Schema.String,
})

export const NoteMovedEvent = Schema.TaggedStruct("NoteMovedEvent", {
  previousOrganizationId: Schema.String,
  organizationId: Schema.String,
  noteId: Schema.String,
})

export const MemberAddedEvent = Schema.TaggedStruct("MemberAddedEvent", {
  organizationId: Schema.String,
  userId: Schema.String,
})

export class OrganizationAudience extends Audience.Service<OrganizationAudience, { requires: CurrentUser }>()(
  "Organization",
  { key: { organizationId: Schema.String }, syncMode: "eager" },
) {}

export class BatchAudience extends Audience.Service<BatchAudience, { requires: CurrentUser }>()("Batch", {
  key: { batchId: Schema.String },
  syncMode: "on-demand",
}) {}

export const Notes = SyncedView.make("Notes", {
  audience: OrganizationAudience,
  row: Note,
  id: (note) => note.noteId,
})

export const Documents = SyncedView.make("Documents", {
  audience: BatchAudience,
  row: Document,
  id: (document) => document.documentId,
})

export const AppSync = Rowcast.make("AppSync").add(Notes).add(Documents)

export const OrganizationAudienceLayer = OrganizationAudience.toLayer(
  Effect.succeed({
    list: Effect.gen(function* () {
      const currentUser = yield* CurrentUser

      return currentUser.organizationIds.map((organizationId) => OrganizationAudience.make({ organizationId }))
    }),
    refreshOn: [MemberAddedEvent],
  }),
)

export const BatchAudienceLayer = BatchAudience.toLayer(
  Effect.succeed({
    ensureAccess: (batchAudience) =>
      Effect.gen(function* () {
        const currentUser = yield* CurrentUser

        if (!currentUser.readableBatchIds.includes(batchAudience.batchId)) {
          return yield* new BatchNotReadable({ batchId: batchAudience.batchId })
        }
      }),
  }),
)

export const NotesLayer = Notes.toLayer(
  Effect.succeed({
    list: ({ audience }) => Effect.succeed([{ noteId: "note_1", title: `A note in ${audience.organizationId}` }]),
    changes: [
      Notes.changedOn(NoteWrittenEvent, (event) => ({
        audience: OrganizationAudience.make({ organizationId: event.organizationId }),
        ids: [event.noteId],
      })),
      Notes.changedOn(NoteMovedEvent, (event) => [
        { audience: OrganizationAudience.make({ organizationId: event.previousOrganizationId }), ids: [event.noteId] },
        { audience: OrganizationAudience.make({ organizationId: event.organizationId }), ids: [event.noteId] },
      ]),
    ],
  }),
)

export const DocumentsLayer = Documents.toLayer(
  Effect.succeed({
    list: () => Effect.succeed([]),
    changes: [],
  }),
)
