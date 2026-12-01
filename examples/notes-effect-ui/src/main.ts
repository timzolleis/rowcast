import { BrowserHost } from "@effect/ui/html"
import { Effect, Layer } from "effect"
import { notesClientLayer } from "./notes-client.ts"
import { NotesPage } from "./notes-page.ts"

const appElement = document.getElementById("app")

if (appElement !== null) {
  const NotesAppLayer = BrowserHost.mount(NotesPage, { organizationId: "org_1" }, appElement).pipe(
    Layer.provide(notesClientLayer(new URL("/rpc", location.href).href)),
  )

  Layer.launch(NotesAppLayer).pipe(Effect.runFork)
}
