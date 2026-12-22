import { NodeHttpServer } from "@effect/platform-node"
import { PgliteClient } from "@effect/sql-pglite"
import { expect, it } from "@effect/vitest"
import { Context, DateTime, Duration, Effect, Fiber, Layer, Option, Predicate, Ref, Schema, Stream } from "effect"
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
import { Rowcast } from "../src/rowcast.ts"
import { PgSyncStorage } from "../src/server/pg-sync-storage.ts"
import { SyncReactivity } from "../src/server/sync-reactivity.ts"
import { SyncServer } from "../src/server/sync-server.ts"
import { SyncedView } from "../src/synced-view.ts"
import { MutationMiddleware } from "../src/mutation-middleware.ts"
import {
  AppStore,
  AppSync,
  AppSyncServer,
  AppSyncServerLayer,
  CurrentUser,
  Notes,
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

const RenameUntied = HttpApiEndpoint.get("RenameUntied", "/notes/rename-untied")

const NotesGroup = HttpApiGroup.make("notes")
  .add(RenameNote)
  .middleware(MutationMiddleware.HttpApi)
  .add(RenameUntied)
  .add(AppSync.endpoint("/sync"))
  .middleware(SessionHttpApi)

const AppApi = HttpApi.make("app").add(NotesGroup)

const NotesGroupLayer = HttpApiBuilder.group(AppApi, "notes", (handlers) =>
  Effect.gen(function* () {
    const appStore = yield* AppStore
    const syncServer = yield* AppSyncServer

    return handlers
      .handle("RenameNote", ({ payload }) =>
        Effect.gen(function* () {
          yield* Ref.update(appStore.notes, (storedNotes) => [
            ...storedNotes.filter((storedNote) => storedNote.noteId !== payload.noteId),
            { organizationId: "org_1", noteId: payload.noteId, title: payload.title.trim() },
          ])

          yield* syncServer.handleEvent(NoteWrittenEvent.make({ organizationId: "org_1", noteId: payload.noteId }))
        }),
      )
      .handle("RenameUntied", () => Effect.void)
      .handle("AppSync", ({ payload }) => syncServer.getSyncStream(payload))
  }),
)

const makeAppApiClient = HttpApiClient.make(AppApi)

class AppApiClient extends Context.Service<AppApiClient, Effect.Success<typeof makeAppApiClient>>()(
  "test/AppApiClient",
) {}

class AppSyncClient extends SyncClient.Service<AppSyncClient>()("test/AppSyncClient", { sync: AppSync }) {}

const ServerLayer = HttpRouter.serve(HttpApiBuilder.layer(AppApi).pipe(Layer.provide(NotesGroupLayer))).pipe(
  Layer.provide(Layer.mergeAll(SessionHttpApiLayer, MutationMiddleware.layerHttpApi, AppSyncServerLayer)),
  Layer.provide(PgSyncStorage.layer),
  Layer.provide(Layer.mergeAll(SyncReactivity.layerMemory, AppStore.layer)),
  Layer.provide(PgliteClient.layer()),
)

const TestLayer = Layer.mergeAll(
  AppSyncClient.layerHttpApi(AppApi),
  Layer.effect(AppApiClient, makeAppApiClient).pipe(Layer.provide(MutationMiddleware.layerHttpApiClient)),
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

it.live(
  "an action whose endpoint lacks the mutation middleware keeps no optimistic row once it is sent",
  () =>
    Effect.gen(function* () {
      const syncClient = yield* AppSyncClient
      const apiClient = yield* AppApiClient
      const noteStates = syncClient.watch(Notes, OrganizationAudience.make({ organizationId: "org_1" }))

      const renameUntied = syncClient.action(Notes, {
        optimistic: (noteId: string, notes) => notes.update(noteId, (note) => ({ ...note, title: "Untied" })),
        send: () => apiClient.notes.RenameUntied(),
      })

      yield* apiClient.notes.RenameNote({ payload: { noteId: "note_1", title: "One" } })
      yield* Stream.runHead(Stream.filter(noteStates, (noteRows) => titles(noteRows).join() === "One"))
      yield* renameUntied("note_1")

      expect(Option.map(yield* Stream.runHead(noteStates), titles)).toEqual(Option.some(["One"]))
    }).pipe(Effect.provide(TestLayer), Effect.scoped),
  20_000,
)

it("the sync endpoint is named after the Rowcast and sits at the given path", () => {
  const syncEndpoint = AppApi.groups.notes.endpoints.AppSync

  expect(syncEndpoint.path).toBe("/sync")
  expect(syncEndpoint.method).toBe("POST")
})

it("an API that can write without the mutation middleware is refused by the compiler, whatever the method", () => {
  const notesApi = <const Endpoint extends HttpApiEndpoint.Constraint>(endpoint: Endpoint) =>
    HttpApi.make("app").add(HttpApiGroup.make("notes").add(endpoint).add(AppSync.endpoint("/sync")))

  const ReadNote = HttpApiEndpoint.get("ReadNote", "/notes")
  const ReplaceNote = HttpApiEndpoint.put("ReplaceNote", "/notes")
  const PatchNote = HttpApiEndpoint.patch("PatchNote", "/notes")
  const DeleteNote = HttpApiEndpoint.delete("DeleteNote", "/notes")

  expect(AppSyncClient.layerHttpApi(notesApi(ReadNote))).toBeDefined()
  expect(AppSyncClient.layerHttpApi(notesApi(RenameNote.middleware(MutationMiddleware.HttpApi)))).toBeDefined()
  expect(AppSyncClient.layerHttpApi(notesApi(MeetingSync.endpoint("/meeting-sync")))).toBeDefined()

  // @ts-expect-error a POST lacks the middleware
  expect(AppSyncClient.layerHttpApi(notesApi(RenameNote))).toBeDefined()
  // @ts-expect-error a PUT lacks the middleware
  expect(AppSyncClient.layerHttpApi(notesApi(ReplaceNote))).toBeDefined()
  // @ts-expect-error a PATCH lacks the middleware
  expect(AppSyncClient.layerHttpApi(notesApi(PatchNote))).toBeDefined()
  // @ts-expect-error a DELETE lacks the middleware
  expect(AppSyncClient.layerHttpApi(notesApi(DeleteNote))).toBeDefined()
})

it("an API without the sync endpoint is refused by the compiler", () => {
  const ApiWithoutSync = HttpApi.make("app").add(
    HttpApiGroup.make("notes").add(RenameNote).middleware(MutationMiddleware.HttpApi),
  )

  // @ts-expect-error no group has AppSync.endpoint
  expect(AppSyncClient.layerHttpApi(ApiWithoutSync)).toBeDefined()
})

it("the sync endpoint sends a keep-alive every 15 seconds, or as often as given", () => {
  const keepAliveFromEndpoint = (syncEndpoint: { readonly success: ReadonlySet<Schema.Top> }) =>
    [...syncEndpoint.success].flatMap((successSchema) =>
      Predicate.hasProperty(successSchema, "keepAlive") ? [successSchema.keepAlive] : [],
    )

  expect(keepAliveFromEndpoint(AppSync.endpoint("/sync"))).toEqual([Duration.seconds(15)])
  expect(keepAliveFromEndpoint(AppSync.endpoint("/sync", { keepAlive: "5 seconds" }))).toEqual([Duration.seconds(5)])
})

const Meeting = Schema.Struct({ meetingId: Schema.String, startsAt: Schema.DateTimeUtc })

const Meetings = SyncedView.make("Meetings", {
  audience: OrganizationAudience,
  row: Meeting,
  id: (meeting) => meeting.meetingId,
})

const MeetingSync = Rowcast.make("MeetingSync").add(Meetings)

const meetingStart = DateTime.makeUnsafe("2026-12-01T08:30:00.000Z")

const MeetingsLayer = Meetings.toLayer(
  Effect.succeed({
    list: () => Effect.succeed([{ meetingId: "meeting_1", startsAt: meetingStart }]),
    changes: [],
  }),
)

const MeetingApi = HttpApi.make("meetings").add(
  HttpApiGroup.make("meetings").add(MeetingSync.endpoint("/meeting-sync")).middleware(SessionHttpApi),
)

class MeetingSyncServer extends SyncServer.Service<MeetingSyncServer>()("test/MeetingSyncServer", {
  sync: MeetingSync,
}) {}

class MeetingSyncClient extends SyncClient.Service<MeetingSyncClient>()("test/MeetingSyncClient", {
  sync: MeetingSync,
}) {}

const MeetingServerLayer = HttpRouter.serve(
  HttpApiBuilder.layer(MeetingApi).pipe(
    Layer.provide(
      HttpApiBuilder.group(MeetingApi, "meetings", (handlers) =>
        Effect.map(Effect.service(MeetingSyncServer), (syncServer) =>
          handlers.handle("MeetingSync", ({ payload }) => syncServer.getSyncStream(payload)),
        ),
      ),
    ),
  ),
).pipe(
  Layer.provide(
    Layer.mergeAll(
      SessionHttpApiLayer,
      MeetingSyncServer.layer.pipe(Layer.provide(Layer.mergeAll(MeetingsLayer, OrganizationAudienceLayer))),
    ),
  ),
  Layer.provide(PgSyncStorage.layer),
  Layer.provide(SyncReactivity.layerMemory),
  Layer.provide(PgliteClient.layer()),
)

it.live(
  "over HTTP with SSE, an API without the mutation middleware syncs, and a DateTimeUtc field arrives as a DateTime",
  () =>
    Effect.gen(function* () {
      const syncClient = yield* MeetingSyncClient

      const meetings = yield* Stream.runHead(
        Stream.filter(
          syncClient.watch(Meetings, OrganizationAudience.make({ organizationId: "org_1" })),
          (meetingRows) => meetingRows.length > 0,
        ),
      )

      expect(meetings).toEqual(Option.some([{ meetingId: "meeting_1", startsAt: meetingStart }]))
    }).pipe(
      Effect.provide(
        MeetingSyncClient.layerHttpApi(MeetingApi).pipe(
          Layer.provide(SyncRowStore.layerMemory),
          Layer.provide(MeetingServerLayer),
          Layer.provide(NodeHttpServer.layerTest),
        ),
      ),
      Effect.scoped,
    ),
  20_000,
)
