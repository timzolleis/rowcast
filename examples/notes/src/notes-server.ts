import { NodeHttpServer } from "@effect/platform-node"
import { PgliteClient } from "@effect/sql-pglite"
import { Effect, Layer, Option, Stream } from "effect"
import { HttpRouter } from "effect/http"
import { RpcSerialization, RpcServer } from "effect/rpc"
import { SqlClient } from "effect/sql"
import { createServer } from "node:http"
import { PgSyncStorage, RowSelection, SyncReactivity, SyncServer, WriteConfirmationMiddleware } from "@rowcast/core"
import {
  AppRpcs,
  AppSync,
  CurrentUser,
  Notes,
  NoteWritten,
  OrganizationAudience,
  SessionMiddleware,
} from "./notes-app.ts"

class AppSyncServer extends SyncServer.Service<AppSyncServer>()("notes/AppSyncServer", { sync: AppSync }) {}

const demoUser = CurrentUser.of({ userId: "user_1", organizationIds: ["org_1"] })

const SessionMiddlewareLayer = Layer.succeed(
  SessionMiddleware,
  SessionMiddleware.of((handler) => Effect.provideService(handler, CurrentUser, demoUser)),
)

const OrganizationAudienceLayer = OrganizationAudience.toLayer(
  Effect.succeed({
    list: Effect.map(Effect.service(CurrentUser), (currentUser) =>
      currentUser.organizationIds.map((organizationId) => OrganizationAudience.make({ organizationId })),
    ),
    refreshOn: [],
  }),
)

const NotesLayer = Notes.toLayer(
  Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient

    return {
      list: ({ audience, selection }) =>
        RowSelection.$match(selection, {
          RowsWithIds: ({ ids }) =>
            ids.length === 0
              ? Effect.succeed([])
              : sql<{ readonly noteId: string; readonly title: string }>`
                  select id as "noteId", title from notes
                  where organization_id = ${audience.organizationId} and id in ${sql.in(ids)}
                  order by id`,
          RowsPage: ({ lastId, limit }) =>
            sql<{ readonly noteId: string; readonly title: string }>`
              select id as "noteId", title from notes
              where organization_id = ${audience.organizationId} and id > ${Option.getOrElse(lastId, () => "")}
              order by id
              limit ${limit}`,
        }).pipe(Effect.orDie),
      changes: [
        Notes.changedOn(NoteWritten, (event) => ({
          audience: OrganizationAudience.make({ organizationId: event.organizationId }),
          ids: [event.noteId],
        })),
      ],
    }
  }),
)

const AppRpcsLayer = AppRpcs.toLayer(
  Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient
    const syncServer = yield* AppSyncServer

    return {
      AddNote: ({ organizationId, noteId, title }) =>
        sql
          .withTransaction(
            Effect.gen(function* () {
              yield* sql`insert into notes (id, organization_id, title) values (${noteId}, ${organizationId}, ${title})`
              yield* syncServer.handleEvent(NoteWritten.make({ organizationId, noteId }))
            }),
          )
          .pipe(Effect.orDie),
      RenameNote: ({ noteId, title }) =>
        sql
          .withTransaction(
            Effect.gen(function* () {
              const renamedNotes = yield* sql<{ readonly organizationId: string }>`
                update notes set title = ${title.trim()} where id = ${noteId}
                returning organization_id as "organizationId"`

              yield* Effect.forEach(renamedNotes, ({ organizationId }) =>
                syncServer.handleEvent(NoteWritten.make({ organizationId, noteId })),
              )
            }),
          )
          .pipe(Effect.orDie),
      AppSync: (request) => Stream.unwrap(syncServer.getSyncStream(request)),
    }
  }),
)

const createNotesTable = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient

  yield* sql`create table if not exists notes (id text primary key, organization_id text not null, title text not null)`
}).pipe(Effect.orDie)

const DatabaseLayer = Layer.effectDiscard(createNotesTable).pipe(Layer.provideMerge(PgliteClient.layer()))

export const notesServerLayer = (port: number) =>
  HttpRouter.serve(RpcServer.layerHttp({ group: AppRpcs, path: "/rpc", protocol: "http" }), {
    disableLogger: true,
    disableListenLog: true,
  }).pipe(
    Layer.provide(AppRpcsLayer),
    Layer.provide(
      Layer.mergeAll(
        AppSyncServer.layer,
        SessionMiddlewareLayer,
        WriteConfirmationMiddleware.layerRpc,
        RpcSerialization.layerNdjson,
      ),
    ),
    Layer.provide(Layer.mergeAll(NotesLayer, OrganizationAudienceLayer)),
    Layer.provide(PgSyncStorage.layer),
    Layer.provide(SyncReactivity.layerMemory),
    Layer.provide(DatabaseLayer),
    Layer.provide(NodeHttpServer.layer(createServer, { port })),
  )
