import { useLiveQuery } from "@tanstack/react-db"
import { useRef, useState } from "react"
import type { FormEvent, KeyboardEvent } from "react"
import type { Note } from "rowcast-example-notes/notes-app"
import { addNote, notesCollection, renameNote } from "./notes-client.ts"

const NoteTitle = (props: { readonly note: Note; readonly onRenameFailed: () => void }) => {
  const [draftTitle, setDraftTitle] = useState<string | null>(null)

  const isEditing = useRef(false)

  const startEditing = () => {
    isEditing.current = true
    setDraftTitle(props.note.title)
  }

  const cancelEditing = () => {
    isEditing.current = false
    setDraftTitle(null)
  }

  const finishEditing = () => {
    if (!isEditing.current) return

    isEditing.current = false

    const newTitle = draftTitle?.trim() ?? ""

    setDraftTitle(null)

    if (newTitle === "" || newTitle === props.note.title) return

    renameNote({ noteId: props.note.noteId, title: newTitle }).catch(props.onRenameFailed)
  }

  const handleKey = (keyEvent: KeyboardEvent<HTMLInputElement>) => {
    if (keyEvent.key === "Enter") finishEditing()

    if (keyEvent.key === "Escape") cancelEditing()
  }

  if (draftTitle === null) {
    return (
      <button type="button" className="note-title" onClick={startEditing}>
        {props.note.title}
      </button>
    )
  }

  return (
    <input
      className="note-title-input"
      aria-label="Note title"
      autoFocus
      value={draftTitle}
      onChange={(changeEvent) => setDraftTitle(changeEvent.target.value)}
      onBlur={finishEditing}
      onKeyDown={handleKey}
    />
  )
}

export const NotesPage = () => {
  const notesQuery = useLiveQuery((query) =>
    query.from({ note: notesCollection }).orderBy(({ note }) => note.title, "asc"),
  )

  const [newTitle, setNewTitle] = useState("")
  const [writeError, setWriteError] = useState<string | null>(null)

  const submitNewNote = (submitEvent: FormEvent<HTMLFormElement>) => {
    submitEvent.preventDefault()

    const title = newTitle.trim()

    if (title === "") return

    setNewTitle("")
    addNote({ noteId: crypto.randomUUID(), title }).catch(() => setWriteError(`Could not add "${title}".`))
  }

  if (notesQuery.isLoadingError) return <main className="notes">Could not load the notes.</main>

  if (!notesQuery.isReady) return null

  return (
    <main className="notes">
      <h1>Notes</h1>
      <form className="new-note" onSubmit={submitNewNote}>
        <input
          aria-label="New note"
          placeholder="New note"
          value={newTitle}
          onChange={(changeEvent) => setNewTitle(changeEvent.target.value)}
        />
        <button type="submit">Add</button>
      </form>
      {writeError === null ? null : (
        <p role="alert" className="write-error">
          {writeError}
          <button type="button" onClick={() => setWriteError(null)}>
            Dismiss
          </button>
        </p>
      )}
      <ul aria-label="Notes">
        {notesQuery.data.map((note) => (
          <li key={note.noteId}>
            <NoteTitle note={note} onRenameFailed={() => setWriteError(`Could not rename "${note.title}".`)} />
          </li>
        ))}
      </ul>
    </main>
  )
}
