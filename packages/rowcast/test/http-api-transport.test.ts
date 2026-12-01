import { NodeHttpServer } from "@effect/platform-node"
import { PgliteClient } from "@effect/sql-pglite"
import { expect, it } from "@effect/vitest"
import { Context, Effect, Fiber, Layer, Ref, Schema, Stream } from "effect"
import { HttpRouter } from "effect/http"
import {
  HttpApi,
  HttpApiBuilder,
  HttpApiClient,
  HttpApiEndpoint,
  HttpApiGroup,
  HttpApiMiddleware,
} from "effect/http-api"
import { SyncClient } from "../src/client/sync-client.ts"
import { SyncRowStore } from "../src/client/sync-row-store.ts"
import { PgSyncStorage } from "../src/server/pg-sync-storage.ts"
import { SyncWake } from "../src/server/sync-wake.ts"
import { WriteConfirmationMiddleware } from "../src/write-confirmation-middleware.ts"
import {
  AppStore,
  AppSync,
  BatchAudienceLayer,
  CurrentUser,
  DocumentsLayer,
  Notes,
  NotesLayer,
  NoteWrittenEvent,
  OrganizationAudience,
  OrganizationAudienceLayer,
} from "./fixtures/notes-app.ts"

class SessionHttpApi extends HttpApiMiddleware.Service<SessionHttpApi, { provides: CurrentUser }>()(
  "test/SessionHttpApi",
) {}

const SessionHttpApiLayer = Layer.succeed(
  SessionHttpApi,
  SessionHttpApi.of((handler) =>
    Effect.provideService(
      handler,
      CurrentUser,
      CurrentUser.of({ userId: "user_1", organizationIds: ["org_1"], readableBatchIds: [] }),
    ),
  ),
)

const RenameNote = HttpApiEndpoint.post("RenameNote", "/notes/rename", {
  payload: Schema.Struct({ noteId: Schema.String, title: Schema.String }),
})

const NotesGroup = HttpApiGroup.make("notes")
  .add(RenameNote)
  .add(AppSync.endpoint("/sync"))
  .middleware(SessionHttpApi)
  .middleware(WriteConfirmationMiddleware.HttpApi)

const AppApi = HttpApi.make("app").add(NotesGroup)

const NotesGroupLayer = HttpApiBuilder.group(AppApi, "notes", (handlers) =>
  Effect.gen(function* () {
    const appStore = yield* AppStore

    return handlers
      .handle("RenameNote", ({ payload }) =>
        Effect.gen(function* () {
          yield* Ref.update(appStore.notes, (storedNotes) => [
            ...storedNotes.filter((storedNote) => storedNote.noteId !== payload.noteId),
            { organizationId: "org_1", noteId: payload.noteId, title: payload.title.trim() },
          ])

          yield* AppSync.publish(NoteWrittenEvent.make({ organizationId: "org_1", noteId: payload.noteId }))
        }),
      )
      .handle("AppSync", AppSync.handleEndpoint)
  }),
)

const makeAppApiClient = HttpApiClient.make(AppApi)

class AppApiClient extends Context.Service<AppApiClient, Effect.Success<typeof makeAppApiClient>>()(
  "test/AppApiClient",
) {}

class AppSyncClient extends SyncClient.Service<AppSyncClient>()("test/AppSyncClient", { sync: AppSync }) {}

const ServerLayer = HttpRouter.serve(HttpApiBuilder.layer(AppApi).pipe(Layer.provide(NotesGroupLayer))).pipe(
  Layer.provide(
    Layer.mergeAll(
      SessionHttpApiLayer,
      WriteConfirmationMiddleware.layerHttpApi,
      NotesLayer,
      DocumentsLayer,
      OrganizationAudienceLayer,
      BatchAudienceLayer,
    ),
  ),
  Layer.provide(PgSyncStorage.layer),
  Layer.provide(Layer.mergeAll(SyncWake.layerMemory, AppStore.layer)),
  Layer.provide(Layer.effectDiscard(PgSyncStorage.createTables).pipe(Layer.provideMerge(PgliteClient.layer()))),
)

const TestLayer = Layer.mergeAll(
  AppSyncClient.layerHttpApi(AppApi),
  Layer.effect(AppApiClient, makeAppApiClient).pipe(Layer.provide(WriteConfirmationMiddleware.layerHttpApiClient)),
).pipe(Layer.provide(SyncRowStore.layerMemory), Layer.provide(ServerLayer), Layer.provide(NodeHttpServer.layerTest))

const titles = (noteRows: ReadonlyArray<{ readonly title: string }>) => noteRows.map((note) => note.title)

it.live(
  "over HTTP with SSE, an action shows its optimistic row and then the server's row",
  () =>
    Effect.gen(function* () {
      const syncClient = yield* AppSyncClient
      const apiClient = yield* AppApiClient
      const noteStates = syncClient.watch(Notes, OrganizationAudience.make({ organizationId: "org_1" }))

      const renameNote = syncClient.action(Notes, {
        optimistic: (input: { readonly noteId: string; readonly title: string }, notes) =>
          notes.update(input.noteId, (note) => ({ ...note, title: input.title })),
        send: (input) => apiClient.notes.RenameNote({ payload: input }),
      })

      yield* apiClient.notes.RenameNote({ payload: { noteId: "note_1", title: "One" } })
      yield* Stream.runHead(Stream.filter(noteStates, (noteRows) => titles(noteRows).join() === "One"))

      const seenTitles = yield* Effect.forkChild(
        noteStates.pipe(
          Stream.map(titles),
          Stream.takeUntil((shownTitles) => shownTitles.join() === "New"),
          Stream.runCollect,
        ),
      )

      yield* Effect.yieldNow
      yield* renameNote({ noteId: "note_1", title: "  New  " })

      const shownTitles = yield* Fiber.join(seenTitles)

      expect(shownTitles).toContainEqual(["  New  "])
      expect(shownTitles.at(-1)).toEqual(["New"])
    }).pipe(Effect.provide(TestLayer), Effect.scoped),
  20_000,
)

it("the sync endpoint is named after the Rowcast and sits at the given path", () => {
  const syncEndpoint = AppApi.groups.notes.endpoints.AppSync

  expect(syncEndpoint.path).toBe("/sync")
  expect(syncEndpoint.method).toBe("POST")
})

it("an API whose endpoints lack the write confirmation middleware is refused by the compiler", () => {
  const UnconfirmedApi = HttpApi.make("app").add(
    HttpApiGroup.make("notes").add(RenameNote).add(AppSync.endpoint("/sync")).middleware(SessionHttpApi),
  )

  // @ts-expect-error the group lacks .middleware(WriteConfirmationMiddleware.HttpApi)
  expect(AppSyncClient.layerHttpApi(UnconfirmedApi)).toBeDefined()
})

it("an API without the sync endpoint is refused by the compiler", () => {
  const ApiWithoutSync = HttpApi.make("app").add(
    HttpApiGroup.make("notes").add(RenameNote).middleware(WriteConfirmationMiddleware.HttpApi),
  )

  // @ts-expect-error no group has AppSync.endpoint
  expect(AppSyncClient.layerHttpApi(ApiWithoutSync)).toBeDefined()
})
