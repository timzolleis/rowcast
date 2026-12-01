import { expect, layer } from "@effect/vitest"
import { Effect, Option } from "effect"
import { RowSelection } from "../src/row-selection.ts"
import {
  BatchAudience,
  MemberAddedEvent,
  NoteMovedEvent,
  Notes,
  NotesLayer,
  NoteWrittenEvent,
  OrganizationAudience,
} from "./fixtures/notes-app.ts"

const changedRows = (event: { readonly _tag: string }) =>
  Effect.gen(function* () {
    const notes = yield* Notes.service

    return notes.changes
      .flatMap((route) => route.changesOnEvent(event))
      .map((change) => ({ viewName: change.view.name, audienceKey: change.audience.key, ids: change.ids }))
  })

layer(NotesLayer)("SyncedView", (it) => {
  it.effect("the view lists rows for one audience", () =>
    Effect.gen(function* () {
      const notes = yield* Notes.service

      const noteRows = yield* notes.list({
        audience: OrganizationAudience.make({ organizationId: "org_1" }),
        selection: RowSelection.RowsPage({ lastId: Option.none(), limit: 10 }),
      })

      expect(noteRows).toEqual([{ noteId: "note_1", title: "A note in org_1" }])
      expect(noteRows.map(Notes.id)).toEqual(["note_1"])
    }),
  )

  it.effect("an event the view reacts to names the changed rows and their audience", () =>
    Effect.gen(function* () {
      const changes = yield* changedRows(NoteWrittenEvent.make({ organizationId: "org_1", noteId: "note_7" }))

      expect(changes).toEqual([{ viewName: "Notes", audienceKey: "Organization:org_1", ids: ["note_7"] }])
    }),
  )

  it.effect("a row that moves changes in both audiences", () =>
    Effect.gen(function* () {
      const changes = yield* changedRows(
        NoteMovedEvent.make({ previousOrganizationId: "org_1", organizationId: "org_2", noteId: "note_7" }),
      )

      expect(changes).toEqual([
        { viewName: "Notes", audienceKey: "Organization:org_1", ids: ["note_7"] },
        { viewName: "Notes", audienceKey: "Organization:org_2", ids: ["note_7"] },
      ])
    }),
  )

  it.effect("an event the view does not react to changes nothing", () =>
    Effect.gen(function* () {
      expect(yield* changedRows(MemberAddedEvent.make({ organizationId: "org_1", userId: "user_2" }))).toEqual([])
    }),
  )

  it.effect("a view accepts only its own audience", () =>
    Effect.sync(() => {
      Notes.changedOn(NoteWrittenEvent, (event) => ({
        // @ts-expect-error Notes is synced to OrganizationAudience, not BatchAudience
        audience: BatchAudience.make({ batchId: event.noteId }),
        ids: [event.noteId],
      }))

      // @ts-expect-error Notes is synced to OrganizationAudience, not BatchAudience
      Notes.changed({ audience: BatchAudience.make({ batchId: "batch_1" }), ids: ["note_1"] })
    }),
  )
})
