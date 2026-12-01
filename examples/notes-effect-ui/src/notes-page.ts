import { Command, Component, UiSchema } from "@effect/ui"
import { Html, HtmlCommand } from "@effect/ui/html"
import { Array as Arr, Order, Schema } from "effect"
import { AsyncResult } from "effect/reactivity"
import type { Note } from "rowcast-example-notes/notes-app"
import { AddNote, RenameNote } from "./note-commands.ts"
import { NotesQuery } from "./notes-query.ts"

const NotesPageMessage = UiSchema.TaggedEnum({
  UpdatedNewTitle: { title: Schema.String },
  SubmittedAddForm: {},
  FailedAddNote: { reason: Schema.String },
  ClickedNoteTitle: { noteId: Schema.String, title: Schema.String },
  UpdatedRenameTitle: { title: Schema.String },
  SubmittedRenameForm: {},
  PressedEscapeInRenameInput: {},
  FailedRenameNote: { reason: Schema.String },
})

const RenameInput = Html.ref("RenameInput", "input")

const noteTitleOrder = Order.mapInput(Order.String, (note: Note) => note.title)

const reportFailure = (failureMessage: (reason: string) => typeof NotesPageMessage.Type) =>
  Command.match({
    onSuccess: () => Component.noop,
    onFailure: (writeFailed: { readonly reason: string }) => failureMessage(writeFailed.reason),
  })

const NotesPageNoDeps = Html.component({
  name: "NotesPage",
  props: Schema.Struct({ organizationId: Schema.String }),
  model: Schema.Struct({
    newTitle: Schema.String,
    renaming: Schema.NullOr(Schema.Struct({ noteId: Schema.String, title: Schema.String })),
    error: Schema.NullOr(Schema.String),
  }),
  message: NotesPageMessage,
  queries: { notes: { query: NotesQuery, args: ({ props }) => ({ organizationId: props.organizationId }) } },
}).make({
  init: () => ({ newTitle: "", renaming: null, error: null }),
  update: {
    UpdatedNewTitle: ($, { title }) => $.evolve({ newTitle: title }),
    SubmittedAddForm: ($) =>
      $.model.newTitle.trim() === ""
        ? $.model
        : $.evolve({ newTitle: "", error: null }).run(
            AddNote.make({ organizationId: $.props.organizationId, title: $.model.newTitle.trim() }).pipe(
              reportFailure((reason) => NotesPageMessage.FailedAddNote({ reason })),
            ),
          ),
    FailedAddNote: ($, { reason }) => $.evolve({ error: `The note was not added: ${reason}` }),
    ClickedNoteTitle: ($, { noteId, title }) =>
      $.evolve({ renaming: { noteId, title }, error: null }).run(HtmlCommand.focus(RenameInput, () => Component.noop)),
    UpdatedRenameTitle: ($, { title }) =>
      $.evolve({ renaming: (renaming) => (renaming === null ? null : { ...renaming, title }) }),
    SubmittedRenameForm: ($) =>
      $.model.renaming === null || $.model.renaming.title.trim() === ""
        ? $.evolve({ renaming: null })
        : $.evolve({ renaming: null }).run(
            RenameNote.make({ noteId: $.model.renaming.noteId, title: $.model.renaming.title.trim() }).pipe(
              reportFailure((reason) => NotesPageMessage.FailedRenameNote({ reason })),
            ),
          ),
    PressedEscapeInRenameInput: ($) => $.evolve({ renaming: null }),
    FailedRenameNote: ($, { reason }) => $.evolve({ error: `The note was not renamed: ${reason}` }),
  },
  view: (h, model) =>
    AsyncResult.match(h.queries.notes, {
      onInitial: () => h.div(),
      onFailure: () => h.main(h.p.attr("role", "alert").children("The notes could not be loaded.")),
      onSuccess: ({ value: notes }) =>
        h.main(
          h.h1("Notes"),
          h.form
            .attr("aria-label", "Add a note")
            .on("submit", NotesPageMessage.SubmittedAddForm())
            .children(
              h.input
                .attrs({ "aria-label": "New note title", placeholder: "New note" })
                .value(model.newTitle)
                .on("input", ({ value }) => NotesPageMessage.UpdatedNewTitle({ title: value })),
              h.button.attr("type", "submit").children("Add"),
            ),
          model.error !== null && h.p.attr("role", "alert").children(model.error),
          h.ul.attr("aria-label", "Notes").children(
            Arr.sort(notes, noteTitleOrder).map((note) =>
              h.li.key(note.noteId).children(
                model.renaming !== null && model.renaming.noteId === note.noteId
                  ? h.form
                      .attr("aria-label", "Rename note")
                      .on("submit", NotesPageMessage.SubmittedRenameForm())
                      .children(
                        h.input
                          .ref(RenameInput)
                          .attr("aria-label", "Note title")
                          .value(model.renaming.title)
                          .on("input", ({ value }) => NotesPageMessage.UpdatedRenameTitle({ title: value }))
                          .on("keydown", ({ key }) =>
                            key === "Escape" ? NotesPageMessage.PressedEscapeInRenameInput() : undefined,
                          ),
                      )
                  : h.button
                      .class("note-title")
                      .attr("type", "button")
                      .on("click", NotesPageMessage.ClickedNoteTitle({ noteId: note.noteId, title: note.title }))
                      .children(note.title),
              ),
            ),
          ),
        ),
    }),
})

export const NotesPage = NotesPageNoDeps.pipe(Component.provide([NotesQuery.layer, AddNote.layer, RenameNote.layer]))
