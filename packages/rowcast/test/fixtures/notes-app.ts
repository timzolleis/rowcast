import { Context, Data, Effect, Layer, Option, Ref, Schema } from "effect"
import { Audience } from "../../src/audience.ts"
import { RowSelection } from "../../src/row-selection.ts"
import { Rowcast } from "../../src/rowcast.ts"
import { SyncServer } from "../../src/server/sync-server.ts"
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

export const AppSync = Rowcast.make("AppSync", { pageSize: 2 }).add(Notes).add(Documents)

export class AppSyncServer extends SyncServer.Service<AppSyncServer>()("test/AppSyncServer", { sync: AppSync }) {}

export type StoredNote = typeof Note.Type & { readonly organizationId: string }

export type StoredDocument = typeof Document.Type & { readonly batchId: string }

export class AppStore extends Context.Service<
  AppStore,
  { readonly notes: Ref.Ref<ReadonlyArray<StoredNote>>; readonly documents: Ref.Ref<ReadonlyArray<StoredDocument>> }
>()("test/AppStore") {
  static readonly layer = Layer.effect(
    AppStore,
    Effect.gen(function* () {
      return AppStore.of({
        notes: yield* Ref.make<ReadonlyArray<StoredNote>>([]),
        documents: yield* Ref.make<ReadonlyArray<StoredDocument>>([]),
      })
    }),
  )
}

const selectedIds = (sortedIds: ReadonlyArray<string>, selection: RowSelection) =>
  RowSelection.$match(selection, {
    RowsWithIds: ({ ids }) => sortedIds.filter((sortedId) => ids.includes(sortedId)),
    RowsPage: ({ lastId, limit }) =>
      sortedIds
        .filter((sortedId) =>
          Option.match(lastId, { onNone: () => true, onSome: (pageLastId) => sortedId > pageLastId }),
        )
        .slice(0, limit),
  })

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
  Effect.gen(function* () {
    const appStore = yield* AppStore

    return {
      list: ({ audience, selection }) =>
        Effect.map(Ref.get(appStore.notes), (storedNotes) => {
          const audienceNotes = storedNotes.filter((note) => note.organizationId === audience.organizationId)
          const noteIds = selectedIds(audienceNotes.map((note) => note.noteId).toSorted(), selection)

          return noteIds.flatMap((noteId) =>
            audienceNotes
              .filter((note) => note.noteId === noteId)
              .map((note) => ({ noteId: note.noteId, title: note.title })),
          )
        }),
      changes: [
        Notes.changedOn(NoteWrittenEvent, (event) => ({
          audience: OrganizationAudience.make({ organizationId: event.organizationId }),
          ids: [event.noteId],
        })),
        Notes.changedOn(NoteMovedEvent, (event) => [
          {
            audience: OrganizationAudience.make({ organizationId: event.previousOrganizationId }),
            ids: [event.noteId],
          },
          { audience: OrganizationAudience.make({ organizationId: event.organizationId }), ids: [event.noteId] },
        ]),
      ],
    }
  }),
)

export const DocumentsLayer = Documents.toLayer(
  Effect.gen(function* () {
    const appStore = yield* AppStore

    return {
      list: ({ audience, selection }) =>
        Effect.map(Ref.get(appStore.documents), (storedDocuments) => {
          const batchDocuments = storedDocuments.filter((document) => document.batchId === audience.batchId)
          const documentIds = selectedIds(batchDocuments.map((document) => document.documentId).toSorted(), selection)

          return documentIds.flatMap((documentId) =>
            batchDocuments
              .filter((document) => document.documentId === documentId)
              .map((document) => ({ documentId: document.documentId, text: document.text })),
          )
        }),
      changes: [],
    }
  }),
)

export const AppSyncServerLayer = AppSyncServer.layer.pipe(
  Layer.provide(Layer.mergeAll(NotesLayer, DocumentsLayer, OrganizationAudienceLayer, BatchAudienceLayer)),
)
