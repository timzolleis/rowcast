# rowcast

> For [Effect](https://effect.website). Design draft: the API below is decided, most of it is not built yet. See [Status](#status).

Live rows on the client, from views you define on the server. One stream per browser. Definitions are values, implementations are layers, and the transport and the events stay yours.

## Server

### 1. Define your rows

```ts
export class Note extends Schema.Class<Note>("Note")({
  noteId: NoteId,
  title: Schema.String,
  updatedAt: Schema.DateTimeUtc,
}) {}
```

### 2. Define your audiences

An audience is a group of clients that get the same rows.

```ts
export class OrganizationAudience extends Audience.Service<OrganizationAudience, { requires: CurrentUser }>()(
  "Organization",
  {
    key: { organizationId: OrganizationId },
    syncMode: "eager",
  },
) {}

export class BatchAudience extends Audience.Service<BatchAudience, { requires: CurrentUser }>()("Batch", {
  key: { batchId: BatchId },
  syncMode: "on-demand",
}) {}
```

- `eager`: synced as soon as the client connects.
- `on-demand`: synced while the client watches it.
- `requires`: what the stream needs per connection. Your transport middleware provides it.
- `Audience.Public`: everyone.

### 3. Define your views

```ts
export const Notes = SyncedView.make("Notes", {
  audience: OrganizationAudience,
  row: Note,
  id: (note) => note.noteId,
})

export const Documents = SyncedView.make("Documents", {
  audience: BatchAudience,
  row: Document,
  id: (document) => document.documentId,
})
```

### 4. Compose

```ts
export const AppSync = Rowcast.make("AppSync").add(Notes).add(Documents)
```

Steps 1 to 4 are plain definitions in a shared package. The client imports them.

### 5. Implement the audiences

An `eager` audience lists what the user holds:

```ts
export const OrganizationAudienceLayer = OrganizationAudience.toLayer(
  Effect.gen(function* () {
    const memberRepository = yield* MemberRepository

    return {
      list: Effect.gen(function* () {
        const currentUser = yield* CurrentUser
        const members = yield* memberRepository.listForUser(currentUser.userId)

        return members.map(({ organizationId }) => OrganizationAudience.make({ organizationId }))
      }),
      refreshOn: [MemberAddedEvent, MemberRemovedEvent],
    }
  }),
)
```

An `on-demand` audience checks the one the client asked to watch:

```ts
export const BatchAudienceLayer = BatchAudience.toLayer(
  Effect.gen(function* () {
    const batchRepository = yield* BatchRepository

    return {
      ensureAccess: (batchAudience) =>
        Effect.gen(function* () {
          const currentUser = yield* CurrentUser

          yield* batchRepository.requireReadable(batchAudience.batchId, currentUser)
        }),
    }
  }),
)
```

`ensureAccess` fails to refuse.

### 6. Implement the views

One view, one layer: how to read rows, and which rows an event touched.

```ts
export const NotesLayer = Notes.toLayer(
  Effect.gen(function* () {
    const noteViews = yield* NoteViews

    return {
      list: ({ audience, selection }) => noteViews.list(audience.organizationId, selection),
      changes: [
        Notes.changedOn(NoteWrittenEvent, (event) => ({
          audience: OrganizationAudience.make({ organizationId: event.organizationId }),
          ids: [event.noteId],
        })),
      ],
    }
  }),
)
```

- `selection` is "these ids" or "the next page". Pass it to your query.
- `Notes.changedOn` only accepts the view's own audience.
- A row that moves returns both audiences.
- A deleted row is one that `list` no longer returns.

### 7. Mount it on your transport

Effect RPC:

```ts
const AppRpcs = RpcGroup.make(RenameNote, DeleteNote, AppSync.rpc)
  .middleware(SessionMiddleware)
  .middleware(WriteConfirmationMiddleware.Rpc)

const AppRpcsLayer = AppRpcs.toLayer({
  RenameNote: renameNote,
  DeleteNote: deleteNote,
  AppSync: AppSync.stream,
}).pipe(Layer.provide(WriteConfirmationMiddleware.layerRpc))
```

HttpApi with SSE:

```ts
const NotesGroup = HttpApiGroup.make("notes")
  .add(RenameNote)
  .add(AppSync.endpoint("/sync"))
  .middleware(SessionMiddleware)
  .middleware(WriteConfirmationMiddleware.HttpApi)

handlers.handle("AppSync", AppSync.handleEndpoint)

const NotesGroupLayer = handlers.pipe(Layer.provide(WriteConfirmationMiddleware.layerHttpApi))
```

`WriteConfirmationMiddleware` ties each write to the client that made it, so that client's optimistic rows get confirmed. Like every Effect middleware it is a definition you add to the group and a layer you provide.

| Helper                    | Is                       | Use                                |
| ------------------------- | ------------------------ | ---------------------------------- |
| `AppSync.stream(request)` | a `Stream`               | any transport, and the RPC handler |
| `AppSync.rpc`             | a streaming `Rpc`        | add to an `RpcGroup`               |
| `AppSync.endpoint(path)`  | an SSE `HttpApiEndpoint` | add to an `HttpApiGroup`           |
| `AppSync.handleEndpoint`  | that endpoint's handler  | pass to `handlers.handle`          |

An `HttpApi` middleware applies to the endpoints added before it, so add it after the last `.add`.

### 8. Tell sync about your writes

Give it storage, once:

```ts
const SyncStorageLayer = PgSyncStorage.layer.pipe(Layer.provide(SyncWake.layerMemory))
```

It uses your `SqlClient`, so it joins your transactions. `PgSyncStorage.createTables` creates its tables. `SyncWake` tells open streams that something changed; the memory layer is for one server process.

With several server processes, wake them all through Postgres `LISTEN`/`NOTIFY` instead:

```ts
import { PgSyncWake } from "rowcast/sql-pg"

const SyncStorageLayer = PgSyncStorage.layer.pipe(Layer.provide(PgSyncWake.layer), Layer.provide(PgClientLayer))
```

- Each process holds one `LISTEN` connection. The layer is ready once it listens, or after 5 seconds without Postgres; it keeps trying, and wakes every open stream when it connects.
- A `NOTIFY` that fails three times is logged and dropped: streams on other servers then show that change with the next change to the same view and audience, or after a reconnect.
- If that connection drops, it reconnects, then every open stream reads again, since wakes sent meanwhile are lost.

Run its upkeep in one process:

```ts
const SyncMaintenanceLayer = SyncMaintenance.layer({ keepRecordsFor: "30 days" }).pipe(Layer.provide(SyncStorageLayer))
```

- It numbers changes whose numbering never ran, because the server stopped right after a commit. Without it such a change waits for the next write to the same view and audience.
- It deletes change records older than `keepRecordsFor`. A client that was away longer loads its rows from the start.

Then hand it your events where you already append them, once:

```ts
const DomainEventsLayer = DomainEvents.layer({ onAppend: [AppSync.publish] })
```

That is all. Use cases and repositories never import the library.

No events in your app? Publish the change itself after the write:

```ts
yield * AppSync.publish(Notes.changed({ audience, ids: [noteId] }))
```

## Client

### 1. Create the client

```ts
export class AppSyncClient extends SyncClient.Service<AppSyncClient>()("AppSyncClient", {
  sync: AppSync,
}) {}

const AppSyncClientLayer = AppSyncClient.layerRpc(AppRpcs)
```

`layerRpc` needs the RPC protocol you already provide to your own RPC client. It does not compile unless the group contains `AppSync.rpc` and every RPC in it has `WriteConfirmationMiddleware.Rpc`.

Your own RPC client, the one your actions send with, needs the client half of that middleware. Effect refuses to build it without:

```ts
const AppRpcClientLayer = Layer.effect(AppRpcClient, RpcClient.make(AppRpcs)).pipe(
  Layer.provide(WriteConfirmationMiddleware.layerRpcClient),
)
```

With an `HttpApi` instead:

```ts
const AppSyncClientLayer = AppSyncClient.layerHttpApi(AppApi)

const AppApiClientLayer = Layer.effect(AppApiClient, HttpApiClient.make(AppApi)).pipe(
  Layer.provide(WriteConfirmationMiddleware.layerHttpApiClient),
)
```

It needs your `HttpClient`, and does not compile unless a group contains `AppSync.endpoint` and every endpoint has `WriteConfirmationMiddleware.HttpApi`.

- `layer(openStream)` takes any function from a request to a stream of messages, for another transport or for tests.

Give it a place to keep rows, so a reload shows them at once and only asks for what changed since:

```ts
import { layerIndexedDbSyncRowStore } from "rowcast/indexed-db"

const SyncRowStoreLayer = layerIndexedDbSyncRowStore("app-sync")
```

The IndexedDB store has its own entry, `rowcast/indexed-db`, and is built on the IndexedDB modules of `@effect/platform-browser`: install that package in the browser app. A server needs neither. A database written by an earlier version of the store is upgraded when it opens: its rows, cursors and client id stay.

`SyncRowStore.layerMemory` keeps them for the life of the page. `SyncRowStore` is a port: implement it for another store.

Share one stream between tabs:

```ts
const SyncLeaderLayer = SyncLeader.layerBrowser("app-sync")
```

- One tab holds the stream and writes the store. The other tabs read the changed rows from the store when it tells them.
- What the other tabs watch, and the writes they wait on, go through the one stream. When the tab that holds it closes, another tab takes over.
- It needs a store all tabs share, so use it with the IndexedDB store and the same name; with the memory store the client refuses to start. A store of your own must have committed a change, visible to other tabs, before `saveRowsChange` returns.
- Where the browser has no Web Locks, every tab opens its own stream.
- Without it, every tab opens its own stream.

### 2. Watch rows

```ts
const notes = syncClient.watch(Notes, OrganizationAudience.make({ organizationId }))
const documents = syncClient.watch(Documents, BatchAudience.make({ batchId }))
```

- Each is a `Stream<ReadonlyArray<Row>>`: the current rows, then each new state. It emits nothing until the rows are loaded, so an empty array means "no rows", never "not loaded yet".
- Watching an `on-demand` audience starts syncing it. After the last watcher ends, the server keeps sending it until the stream next reconnects or restarts; the rows stay stored for the next watch.
- Two watchers of one audience share it.
- `syncClient.watchChanges(view, audience)` gives the same rows as changes: every row first (`resets: true`), then only `upsertedRows` and `removedIds`. An adapter for a store that keeps its own rows uses it.

### 3. Write with optimistic rows

```ts
const renameNote = syncClient.action(Notes, {
  optimistic: ({ noteId, title }, notes) => notes.update(noteId, (note) => ({ ...note, title })),
  send: ({ noteId, title }) => rpcClient.RenameNote({ noteId, title }),
})
```

Each write gets an id. The optimistic row stays until the stream says that write is in, or `send` fails or is interrupted.

### 4. Use it in your UI

**TanStack DB** (`@rowcast/tanstack-db`): a collection per view and audience, and actions as plain functions.

```ts
const runtime = ManagedRuntime.make(AppClientLayer)

const notesCollection = createCollection(
  syncedCollectionOptions({
    runtime,
    syncClient: AppSyncClient,
    view: Notes,
    audience: OrganizationAudience.make({ organizationId }),
  }),
)

const renameNote = syncedAction({
  runtime,
  syncClient: AppSyncClient,
  view: Notes,
  optimistic: (rename: { noteId: string; title: string }, notes) =>
    notes.update(rename.noteId, (note) => ({ ...note, title: rename.title })),
  send: (rename) => Effect.flatMap(AppRpcClient, (rpcClient) => rpcClient.RenameNote(rename)),
})

await renameNote({ noteId, title })
```

- `syncedAction` returns a promise; a failed `send` rejects it with the error `send` failed with.

- The collection is ready after the first load. A refused audience fails it: `preload()` rejects with `WatchRefused`.
- rowcast owns the optimistic rows; they reach the collection as synced rows. Write through `syncedAction`, not `collection.insert` or `collection.update`.
- A collection of an `on-demand` audience watches it while it has subscribers.
- Rows are the view's decoded type. TanStack DB orders objects by identity, so sort on strings and numbers.

**Effect UI** (`@rowcast/effect-ui`): a stream query per view; the audience's key is the query's args.

```ts
export class NotesQuery extends SyncedQuery.Service<NotesQuery>()("notes/NotesQuery", {
  syncClient: AppSyncClient,
  view: Notes,
}) {}

// in a component
queries: { notes: { query: NotesQuery, args: ({ props }) => ({ organizationId: props.organizationId }) } }

// wiring: the mount owns the query cache; a test adds Query.layer()
NotesQuery.layer.pipe(Layer.provide(AppSyncClientLayer))
```

- The query stays `Initial` until the first load and fails with `WatchRefused` for a refused audience.
- A write is a plain `Command.Service` whose `toLayer` returns `syncClient.action(...)`. rowcast owns the optimistic rows, so the query's own patches stay unused.
- `@effect/ui` is version 0.0.0; the adapter is built against one build of it.

Not built: `Atom` and plain React.

## How it works

- `publish` records "row X changed for audience Y" in your transaction.
- After commit, each change gets a version number. A version is only handed out for a committed change, so nothing appears below a cursor a client already read.
- Many writes to one row leave one entry.
- The stream reads entries after the client's cursor, then reads the rows as they are now.
- First load pages through `list`, then follows the entries.
- A write carries an id from the client; the stream confirms it in the same frame as its rows.
- Watching a new audience restarts the stream: at once for the first, batched for the next ones.

## Status

Built and tested (`packages/rowcast/src`):

- `Audience.Service`, with `make` and `toLayer` (steps 2 and 5).
- `SyncedView.make`, with `toLayer`, `changedOn` and `changed` (steps 3 and 6).
- `Rowcast.make(...).add(...)` and `publish` (steps 4 and 8).
- `AppSync.stream(request)` (step 7): first load in pages, changes after a cursor, removed rows, write confirmations in the frame, watched audiences, refused and dropped audiences.
- `SyncStorage`, the storage port, and `PgSyncStorage`, its Postgres adapter: versions assigned after commit, write confirmations, leftovers, retention.
- `SyncMaintenance`: numbers leftover changes and deletes old records on a schedule. A cursor older than the deleted versions, or newer than the server's newest version, gets a first load.
- `SyncWake`, which wakes open streams, with an in-memory layer for one server process.
- `PgSyncWake.layer` (`rowcast/sql-pg`): `SyncWake` across server processes through Postgres `LISTEN`/`NOTIFY`. Tested against a real Postgres with two `PgClient`s as two servers: a wake reaches the other server, the notifying server's own subscriber gets it once, a key list above the 8000-byte payload limit arrives complete over several notifications, and after its `LISTEN` connection is terminated a server reconnects and wakes every stream. Like the concurrency test, skipped unless `SYNC_TEST_POSTGRES_URL` is set.
- `AppSync.rpc`, and `WriteConfirmationMiddleware` for RPC on both sides, tested end to end in process: a write over RPC is confirmed on the same client's stream, and a write that changes nothing is reported as finished.
- `SyncClient.Service`, with `watch` and `action` (client steps 1 to 3), tested against the server over an in-process RPC client: rows follow writes, an optimistic row shows at once and gives way to the server's row, a failed send removes it, a write that changes nothing removes it, watching an on-demand audience loads it, a refused audience fails the watch.
- `SyncRowStore`, the client's row store port, with a memory layer and an IndexedDB layer: a client that starts again shows the stored rows, keeps its client id and asks for changes after its cursor. The IndexedDB layer is tested against `fake-indexeddb`, and in Chromium by the browser examples.
- `SyncLeader.layerBrowser`: tabs share one stream through Web Locks, a `BroadcastChannel` and the shared store. Tested with two clients in one process, on Node's own Web Locks and `BroadcastChannel`, and in Chromium by the browser examples: one stream for two tabs, a watch and an action in the second tab, and takeover when the first tab closes.
- The whole path over real HTTP: `examples/notes` has a test with two clients against one server.
- `AppSync.endpoint(path)`, `AppSync.handleEndpoint`, `WriteConfirmationMiddleware.HttpApi` on both sides and `SyncClient.layerHttpApi`, tested over real HTTP with SSE: an action shows its optimistic row, then the server's row.
- `syncClient.watchChanges`, `@rowcast/tanstack-db` (`syncedCollectionOptions`, `syncedAction`) and `@rowcast/effect-ui` (`SyncedQuery.Service`), each tested in Node against a client fed with hand-made frames: first load, later changes, an optimistic row, a refused audience.
- Two browser examples on the terminal example's server, `examples/notes-tanstack-db` (React, TanStack DB) and `examples/notes-effect-ui`. Each has a Playwright check (`test:browser`, Chromium only, not part of `pnpm test`) with two tabs: a note added in one tab shows in the other, a rename too, a reload shows the rows from IndexedDB with the network blocked, one tab holds the stream, and the other takes over when it closes.
- Reconnects: a stream that ends is opened again after 1 second; while it keeps ending within 10 seconds and without a message, the delay doubles up to 30 seconds.
- Compile errors, each with a test: an RPC group or an `HttpApi` that lacks the sync stream, or has a write without the write confirmation middleware, is refused by `layerRpc` and `layerHttpApi`.

Not built:

- `refreshOn` (an eager audience changing while a stream is open) and `Audience.Public`.
- A minimum interval between reads, and shared reads between streams.
- Access is checked when a stream opens, not again: a user who loses access keeps getting rows until the stream reconnects.
- On the client: a hidden tab skipping reads until it is shown, a tab ignoring audiences only other tabs watch, giving up the stream on `freeze` or `pagehide`, pending writes kept across a reload, stored rows surviving a row schema change (change the database name when a row's schema changes), batching of restarts, and adapters for `Atom` and plain React.
- A server reset that the cursor does not show: a cursor above the server's newest version gets a first load, but after a reset the server can pass that cursor again, and then the client keeps old rows. That needs an id of the server's data in the request.
- A row's "saving" state in a TanStack DB collection, and a helper for write errors in Effect UI commands.

Not designed:

- Storage for stacks without Effect's `SqlClient` (Drizzle or Prisma used directly).
- The exact shape of `action`.

## Development

```sh
pnpm install
pnpm check
pnpm test
```

Two test files need a real Postgres: the concurrency test runs transactions at the same time, and `PgSyncWake` needs `LISTEN`/`NOTIFY`. They are skipped unless `SYNC_TEST_POSTGRES_URL` points at a server where they may create and drop a database:

```sh
SYNC_TEST_POSTGRES_URL=postgres://user:password@localhost:5432/postgres pnpm test
```
