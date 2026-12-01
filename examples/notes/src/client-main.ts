import { NodeRuntime } from "@effect/platform-node"
import { Console, Effect, Stream } from "effect"
import { Notes, OrganizationAudience } from "./notes-app.ts"
import { addNote, AppSyncClient, notesClientLayer, renameNote } from "./notes-client.ts"

const serverUrl = "http://localhost:3210"
const organizationOne = OrganizationAudience.make({ organizationId: "org_1" })
const [command = "watch", ...commandArguments] = process.argv.slice(2)

const watchNotes = Effect.gen(function* () {
  const syncClient = yield* AppSyncClient

  yield* Stream.runForEach(syncClient.watch(Notes, organizationOne), (notes) =>
    Console.log(
      notes.length === 0 ? "(no notes)" : notes.map((note) => `${note.noteId}: ${note.title}`).join("\n"),
    ).pipe(Effect.andThen(Console.log("---"))),
  )
})

const runCommand = Effect.gen(function* () {
  if (command === "add") {
    const add = yield* addNote

    return yield* add({
      organizationId: "org_1",
      noteId: `note_${Date.now()}`,
      title: commandArguments.join(" "),
    })
  }

  if (command === "rename") {
    const rename = yield* renameNote
    const [noteId = "", ...titleWords] = commandArguments

    return yield* rename({ noteId, title: titleWords.join(" ") })
  }

  return yield* watchNotes
})

runCommand.pipe(Effect.provide(notesClientLayer(serverUrl)), NodeRuntime.runMain)
