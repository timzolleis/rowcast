import { expect, it } from "@effect/vitest"
import { HttpApi, HttpApiGroup } from "effect/http-api"
import { WriteConfirmationMiddleware } from "../src/write-confirmation-middleware.ts"
import { AppSync } from "./fixtures/notes-app.ts"

const NotesGroup = HttpApiGroup.make("notes")
  .add(AppSync.endpoint("/sync"))
  .middleware(WriteConfirmationMiddleware.HttpApi)

const AppApi = HttpApi.make("app").add(NotesGroup)

it("the sync endpoint is named after the Rowcast and sits at the given path", () => {
  const syncEndpoint = AppApi.groups.notes.endpoints.AppSync

  expect(Object.keys(AppApi.groups.notes.endpoints)).toEqual(["AppSync"])
  expect(syncEndpoint.path).toBe("/sync")
  expect(syncEndpoint.method).toBe("POST")
})
