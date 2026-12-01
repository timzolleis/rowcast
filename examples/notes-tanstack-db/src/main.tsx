import { StrictMode } from "react"
import { createRoot } from "react-dom/client"
import { NotesPage } from "./notes-page.tsx"

const rootElement = document.getElementById("root")

if (rootElement !== null) {
  createRoot(rootElement).render(
    <StrictMode>
      <NotesPage />
    </StrictMode>,
  )
}
