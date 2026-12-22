# rowcast

> For [Effect](https://effect.website) 4.2 or later. A beta: the API can still change between versions. See [Status](#status).

Live rows on the client, from views you define on the server. One stream per browser. Definitions are values, implementations are layers, and the transport and the events stay yours.

## Install

```sh
pnpm add @rowcast/core@beta effect
```

One package, with an entry per optional part. Each needs its own peer installed:

| Entry                       | For                                          | Also install               |
| --------------------------- | -------------------------------------------- | -------------------------- |
| `@rowcast/core`             | server and client                            |                            |
| `@rowcast/core/sql-pg`      | invalidation across servers through Postgres | `@effect/sql-pg`           |
| `@rowcast/core/indexed-db`  | rows kept in the browser                     | `@effect/platform-browser` |
| `@rowcast/core/tanstack-db` | TanStack DB collections                      | `@tanstack/db`             |
| `@rowcast/core/effect-ui`   | Effect UI queries                            |                            |
| `@rowcast/core/atom`        | Effect atoms                                 |                            |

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
- `key`: fields of any schema whose string form (`Schema.toCodecStringTree`) is one string: strings, numbers, brands, `DateTimeUtc`. A key field named `key` or `audienceName` does not compile.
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

### 7. Build the server

Declare the server once, next to your other services. Its layer resolves your views and audiences once, when it is built:

```ts
export class AppSyncServer extends SyncServer.Service<AppSyncServer>()("app/AppSyncServer", { sync: AppSync }) {}

const AppSyncServerLayer = AppSyncServer.layer.pipe(
  Layer.provide(Layer.mergeAll(NotesLayer, DocumentsLayer, OrganizationAudienceLayer, BatchAudienceLayer)),
  Layer.provide(SyncStorageLayer),
)
```

| Method                                   | Is                                                                                     |
| ---------------------------------------- | -------------------------------------------------------------------------------------- |
| `syncServer.handleEvent(event)`          | records the changes your views route from the event                                    |
| `syncServer.publishViewChanges(changes)` | records changes without an event                                                       |
| `syncServer.getSyncStream(request)`      | the stream for one client, needing your audiences' requirements, such as `CurrentUser` |

`SyncStorageLayer` is step 9; it gives the server both `SyncStorage` and `SyncReactivity`. Handlers take the server when they are built, so their requirements show only what each request needs.

### 8. Mount it on your transport

Effect RPC:

```ts
const AppRpcs = RpcGroup.make(RenameNote, DeleteNote, AppSync.rpc)
  .middleware(SessionMiddleware)
  .middleware(MutationMiddleware.Rpc)

const AppRpcsLayer = AppRpcs.toLayer(
  Effect.gen(function* () {
    const syncServer = yield* AppSyncServer

    return {
      RenameNote: renameNote,
      DeleteNote: deleteNote,
      AppSync: (request) => Stream.unwrap(syncServer.getSyncStream(request)),
    }
  }),
).pipe(Layer.provide(MutationMiddleware.layerRpc))
```

HttpApi with SSE:

```ts
const NotesGroup = HttpApiGroup.make("notes")
  .add(RenameNote)
  .add(AppSync.endpoint("/sync"))
  .middleware(SessionMiddleware)
  .middleware(MutationMiddleware.HttpApi)

handlers.handle("AppSync", ({ payload }) => syncServer.getSyncStream(payload))

const NotesGroupLayer = handlers.pipe(Layer.provide(MutationMiddleware.layerHttpApi))
```

`MutationMiddleware` ties each mutation to the client that sent it, so that client's optimistic rows settle. Like every Effect middleware it is a definition you add to the group and a layer you provide.

A mutation here is one write a client sends, with an id (`x-rowcast-client-id`, `x-rowcast-mutation-id`). The middleware puts it in `CurrentMutation` for the handler, and changes published inside it are tied to it. It is not Effect's `Reactivity.mutation`, which invalidates query keys in one process after an effect runs.

| Helper                             | Is                       | Use                      |
| ---------------------------------- | ------------------------ | ------------------------ |
| `AppSync.rpc`                      | a streaming `Rpc`        | add to an `RpcGroup`     |
| `AppSync.endpoint(path, options?)` | an SSE `HttpApiEndpoint` | add to an `HttpApiGroup` |

An `HttpApi` middleware applies to the endpoints added before it, so add it after the last `.add`.

The SSE endpoint writes a keep-alive comment every 15 seconds, so proxies keep an idle stream open. `AppSync.endpoint("/sync", { keepAlive: "30 seconds" })` changes it.

`MutationMiddleware` fails a mutation with `SyncStorageError` when it cannot record that the mutation was applied. The write itself is already committed then, so do not send it again unless it is safe to repeat; it is in each RPC's and endpoint's errors.

### 9. Tell sync about your writes

Give it storage, once:

```ts
const SyncStorageLayer = PgSyncStorage.layer.pipe(Layer.provideMerge(SyncReactivity.layerMemory))
```

It uses your `SqlClient`, so it joins your transactions. `SyncReactivity` tells open streams that something changed. It is Effect's `Reactivity` (`effect/reactivity`), a private instance under rowcast's own tag, so your app's `Reactivity` is untouched; the memory layer is for one server process.

- `PgSyncStorage.layer` runs its migrations, then serves. It keeps everything in the schema `rowcast`, its migration history too (`rowcast.migrations`), and creates the schema when it is missing. `drop schema rowcast cascade` removes it.
- `PgSyncStorage.layerOptions({ schema, prefix })` places the tables elsewhere: `{ schema: "orders", prefix: "sync" }` gives `orders.sync_pending_changes`. A schema and a prefix are lowercase letters, digits and underscores; together at most 41 characters.
- To migrate in a deploy step with an owner role: `PgSyncStorage.layerMigrations(options)` there, `PgSyncStorage.layerStorage(options)` in the server.
- Creating the schema needs the `CREATE` right on the database. A role without it can use a schema it owns: `layerOptions({ schema: "orders", prefix: "sync" })`. rowcast only runs `create schema` when the schema is missing, since Postgres checks that right even for `create schema if not exists`.
- It ignores your `SqlClient`'s name transforms.
- A database error fails with `SyncStorageError`. In `handleEvent` and `publishViewChanges` it fails your transaction, so you can retry it. Its `cause` holds the database error on the server; it is not sent to clients.

With several server processes, invalidate across them through Postgres `LISTEN`/`NOTIFY` instead:

```ts
import { PgSyncReactivity } from "@rowcast/core/sql-pg"

const SyncStorageLayer = PgSyncStorage.layer.pipe(
  Layer.provideMerge(PgSyncReactivity.layer),
  Layer.provide(PgClientLayer),
)
```

- Each process holds one `LISTEN` connection. The layer is ready once it listens, or after 5 seconds without Postgres; it keeps trying, and invalidates every open stream when it connects.
- A `NOTIFY` that fails three times is logged and dropped: streams on other servers then show that change with the next change to the same view and audience, or after a reconnect.
- If that connection drops, it reconnects, then every open stream reads again, since invalidations sent meanwhile are lost.
- It sends string, number, bigint and boolean keys to the other servers. Other keys are hashed per process, so they only invalidate on this server.
- Its channel follows the placement: `rowcast_invalidation_rowcast` by default. Give `PgSyncReactivity.layerOptions(options)` the options you gave `PgSyncStorage.layerOptions`.

Two apps in one database each take their own schema, so neither touches the other's rows or wakes the other's streams:

```ts
const placement = { schema: "rowcast_orders" }

const SyncStorageLayer = PgSyncStorage.layerOptions(placement).pipe(
  Layer.provideMerge(PgSyncReactivity.layerOptions(placement)),
  Layer.provide(PgClientLayer),
)
```

A database from a version before the schema `rowcast` has its tables as `sync_*` in `public`. The new version does not find them: it creates an empty schema `rowcast`, and clients load from scratch. To keep the rows, stop the old servers and move the tables before you deploy:

```sql
begin;
create schema rowcast;
alter table if exists public.sync_migrations set schema rowcast;
alter table if exists public.sync_pending_changes set schema rowcast;
alter table if exists public.sync_version_counters set schema rowcast;
alter table if exists public.sync_row_versions set schema rowcast;
alter table if exists public.sync_write_rows set schema rowcast;
alter table if exists public.sync_finished_writes set schema rowcast;
alter table if exists public.sync_mutation_rows set schema rowcast;
alter table if exists public.sync_applied_mutations set schema rowcast;
do $$
declare moved record;
begin
  for moved in
    select relname, case relkind when 'i' then 'index' when 'S' then 'sequence' else 'table' end as kind
    from pg_class join pg_namespace on pg_namespace.oid = pg_class.relnamespace
    where nspname = 'rowcast' and relname like 'sync\_%'
  loop
    execute format('alter %s rowcast.%I rename to %I', moved.kind, moved.relname, substr(moved.relname, 6));
  end loop;
end $$;
commit;
```

The tables keep their rows, indexes and sequences, and migrations that had not run yet run on them. Or leave them where they are: `layerOptions({ schema: "public", prefix: "sync" })` for both `PgSyncStorage` and `PgSyncReactivity`.

Run its upkeep in one process:

```ts
const SyncMaintenanceLayer = SyncMaintenance.layer({ keepRecordsFor: "30 days" }).pipe(Layer.provide(SyncStorageLayer))
```

- It numbers changes whose numbering never ran, because the server stopped right after a commit. Without it such a change waits for the next write to the same view and audience.
- It deletes change records older than `keepRecordsFor`. A client that was away longer loads its rows from the start.
- A failed run is logged as a warning; the next one runs on schedule.

Then hand it your events where you already append them, once:

```ts
const DomainEventsLayer = Layer.unwrap(
  Effect.map(Effect.service(AppSyncServer), (syncServer) => DomainEvents.layer({ onAppend: [syncServer.handleEvent] })),
)
```

An event no view routes records nothing. Inside the write's transaction, the changes commit or roll back with it.

That is all. Use cases and repositories never import the library.

No events in your app? Publish the change itself after the write:

```ts
yield * syncServer.publishViewChanges([Notes.changed({ audience, ids: [noteId] })])
```

## Client

### 1. Create the client

```ts
export class AppSyncClient extends SyncClient.Service<AppSyncClient>()("AppSyncClient", {
  sync: AppSync,
}) {}

const AppSyncClientLayer = AppSyncClient.layerRpc(AppRpcs)
```

`layerRpc` needs the RPC protocol you already provide to your own RPC client. It does not compile unless the group contains `AppSync.rpc`.

If your actions send RPCs, the client they send with needs the client half of `MutationMiddleware`. Effect refuses to build it without:

```ts
const AppRpcClientLayer = Layer.effect(AppRpcClient, RpcClient.make(AppRpcs)).pipe(
  Layer.provide(MutationMiddleware.layerRpcClient),
)
```

With an `HttpApi` instead:

```ts
const AppSyncClientLayer = AppSyncClient.layerHttpApi(AppApi)

const AppApiClientLayer = Layer.effect(AppApiClient, HttpApiClient.make(AppApi)).pipe(
  Layer.provide(MutationMiddleware.layerHttpApiClient),
)
```

It needs your `HttpClient`, and does not compile unless a group contains `AppSync.endpoint` and every endpoint that can write (POST, PUT, PATCH, DELETE) has `MutationMiddleware.HttpApi`. Reads and sync endpoints don't need it. If other parts of your API write without actions, pass an `HttpApi` with only the sync group and the groups your actions send to.

- `layer(openStream)` takes any function from a request to a stream of messages, for another transport or for tests.

Give it a place to keep rows, so a reload shows them at once and only asks for what changed since:

```ts
import { layerIndexedDbSyncRowStore } from "@rowcast/core/indexed-db"

const SyncRowStoreLayer = layerIndexedDbSyncRowStore("app-sync")
```

The IndexedDB store has its own entry, `@rowcast/core/indexed-db`, and is built on the IndexedDB modules of `@effect/platform-browser`: install that package in the browser app. A server needs neither. A database written by an earlier version of the store is upgraded when it opens: its rows, cursors and client id stay.

`SyncRowStore.layerMemory` keeps them for the life of the page. `SyncRowStore` is a port: implement it for another store.

Share one stream between tabs:

```ts
const SyncLeaderLayer = SyncLeader.layerBrowser("app-sync")
```

- One tab holds the stream and writes the store. The other tabs read the changed rows from the store when it tells them.
- What the other tabs watch, and the writes they wait on, go through the one stream. When the tab that holds it closes, another tab takes over.
- It needs a store all tabs share, so use it with the IndexedDB store and the same name; with the memory store the client refuses to start. A store of your own must have committed a change, visible to other tabs, before `saveRowsChange` returns.
- A tab whose page is frozen (`freeze`) or left for the back/forward cache (`pagehide`) gives up the stream in that event, so another tab takes it. After `resume` or `pageshow` it takes part again. Where there is no `document` (Node, a worker), this does nothing.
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

Each action is a mutation with its own id. The optimistic row stays until the stream says that mutation is applied and settled, or `send` fails or is interrupted.

The RPC or endpoint that `send` calls needs `MutationMiddleware`. `layerHttpApi` checks this at compile time by method; an RPC has no method, so there it shows only when the action runs. If `send` succeeds without a request that passed through it, rowcast logs an error that names the view and drops the optimistic row, which the server could never settle.

Each call runs in a span, `SyncClient.action`, with `send` inside it. Effect's RPC and HTTP clients send the trace to the server, so one trace runs from the optimistic row to the server's write. The IndexedDB store's reads and writes have spans too (`IndexedDbSyncRowStore.*`).

### 4. Use it in your UI

**TanStack DB** (`@rowcast/core/tanstack-db`): a collection per view and audience, and actions as plain functions.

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

**Effect UI** (`@rowcast/core/effect-ui`): a stream query per view; the audience's key is the query's args.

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
- An `on-demand` audience stays watched for 5 minutes after the last component that reads it leaves (the query cache's default). Set `idleTimeToLive` in the definition to change it; `tags` and `reactivityKeys` pass through to the stream query too.
- A write is a plain `Command.Service` whose `toLayer` returns `syncClient.action(...)`. rowcast owns the optimistic rows, so the query's own patches stay unused.
- A Command run ends with the component that issued it: a write issued from a component that unmounts, such as a dialog's form, is interrupted and its optimistic row is dropped. Issue writes from a component that outlives the form.
- `effect/ui` ships with Effect since 4.2.0; the adapter needs no extra package.

**Atom** (`@rowcast/core/atom`): an atom per view and audience, and a function atom per action, on Effect's atoms (`effect/reactivity`).

```ts
const memoMap = Layer.makeMemoMapUnsafe()
const runtime = Atom.keepAlive(Atom.context({ memoMap })(AppClientLayer))
const managedRuntime = ManagedRuntime.make(AppClientLayer, { memoMap })

const notesAtom = syncedAtomFamily({ runtime, syncClient: AppSyncClient, view: Notes })

const renameNoteAtom = syncedActionAtom({
  runtime,
  syncClient: AppSyncClient,
  view: Notes,
  optimistic: (rename: { noteId: string; title: string }, notes) =>
    notes.update(rename.noteId, (note) => ({ ...note, title: rename.title })),
  send: (rename) => Effect.flatMap(AppRpcClient, (rpcClient) => rpcClient.RenameNote(rename)),
})

// React, with @effect/atom-react
const notes = useAtomValue(notesAtom(OrganizationAudience.make({ organizationId })))
const renameNote = useAtomSet(renameNoteAtom)
```

- `notesAtom(audience)` is an `AsyncResult`: `Initial` until the first load, then `Success` with the rows. A refused audience fails it with `WatchRefused`. Equal audiences give the same atom.
- `waiting` is false once the rows are loaded. The watch never ends, so the adapter clears the flag Effect sets on an open stream.
- An `on-demand` audience is watched while its atom has readers, and for the registry's idle time after the last one: 400 ms in `@effect/atom-react`'s default registry, none in `AtomRegistry.make()`. Set it with `RegistryProvider`'s `defaultIdleTTL`, or per atom with `Atom.setIdleTTL`.
- Keep the runtime alive with `Atom.keepAlive`. Without it the client, its stream and its tab leadership stop whenever no atom is mounted.
- One memo map and one layer value give the atoms and a `ManagedRuntime` the same client.
- Every call of an action atom runs to the end: a second call does not interrupt the first, and an unmounted component does not stop its write. The atom's value settles when all running calls have, so with `mode: "promise"` an overlapping call can resolve with another call's result.
- Create each action atom once, at module level: it is kept alive, so one made inside a component is never released.
- rowcast owns the optimistic rows. Don't use `Atom.optimistic`, and don't refresh a view's atom after a write.

Not built: plain React.

## How it works

- `publish` records "row X changed for audience Y" in your transaction.
- After commit, each change gets a version number. A version is only handed out for a committed change, so nothing appears below a cursor a client already read.
- Many writes to one row leave one entry.
- The stream reads entries after the client's cursor, then reads the rows as they are now.
- First load pages through `list`, then follows the entries.
- A stream holds at most 16 frames its client has not read, each at most `pageSize` rows (500 by default); then it stops reading until the client catches up.
- Changes that arrive while a stream reads cause one more read, however many there were.
- A database error ends the stream, logged as a warning; the client reconnects.
- A mutation carries an id from the client; the stream settles it in the same frame as its rows.
- Watching a new audience restarts the stream: at once for the first, batched for the next ones.

## Status

Built and tested (`packages/rowcast/src`):

- `Audience.Service`, with `make` and `toLayer` (steps 2 and 5). A key with a number and a `DateTimeUtc` field round-trips through its key text; a key field named `key` or `audienceName` fails to compile and throws at definition.
- `SyncedView.make`, with `toLayer`, `changedOn` and `changed` (steps 3 and 6).
- `Rowcast.make(...).add(...)` (step 4).
- `SyncServer.Service` (step 7), built once: its layer resolves the views and audiences, and handlers take it at build. `handleEvent` records the changes a view routes from an event and nothing for an event no view routes; `publishViewChanges` records changes without an event; a change published during a client's mutation settles it; a change published in a transaction that rolls back is not recorded; a storage error fails both with `SyncStorageError`.
- `syncServer.getSyncStream(request)`: first load in pages, changes after a cursor, removed rows, settled mutations in the frame, watched audiences, refused and dropped audiences. A client that stops reading stops the reads once the buffer is full; a burst of changes during a read causes one more read and loses none; a storage error ends the stream.
- `SyncStorage`, the storage port, and `PgSyncStorage`, its Postgres adapter: versions assigned after commit, settled mutations, leftovers, retention, versions and applied mutations from 10 up in number order. Migrations: they create the tables in the schema `rowcast` and nothing in `public`, a database from before the rename keeps its applied mutations, and one moved with the README's SQL keeps its rows; a schema, a prefix and a client with name transforms keep their own tables and columns, and two storages in two schemas of one database do not touch each other's rows. Against a real Postgres: a role that owns only its schema migrates into it with a prefix, and with the defaults fails with a message that names the missing `CREATE` right. A storage error fails publishing and a mutation's middleware with `SyncStorageError`.
- `SyncMaintenance`: numbers leftover changes and deletes old records on a schedule, and keeps running after a failed run. A cursor older than the deleted versions, or newer than the server's newest version, gets a first load.
- `SyncReactivity`, Effect's `Reactivity` under rowcast's own tag, which tells open streams to read again, with an in-memory layer for one server process. A stream registers one key per view and audience it reads, one for its client and one for every stream; an invalidation runs only the streams that registered its key.
- `PgSyncReactivity.layer` (`@rowcast/core/sql-pg`): `SyncReactivity` across server processes through Postgres `LISTEN`/`NOTIFY`. Tested against a real Postgres with two `PgClient`s as two servers: an invalidation reaches the other server, through `invalidate`, `invalidateUnsafe` and `mutation`, but not a server with another placement, the invalidating server's own handler runs once, a key list above the 8000-byte payload limit arrives complete over several notifications, and after its `LISTEN` connection is terminated a server reconnects and invalidates every stream. Like the concurrency test, skipped unless `SYNC_TEST_POSTGRES_URL` is set.
- `AppSync.rpc`, and `MutationMiddleware` for RPC on both sides, tested end to end in process: a mutation over RPC settles on the same client's stream, and a mutation that changes nothing is reported as applied.
- `SyncClient.Service`, with `watch` and `action` (client steps 1 to 3), tested against the server over an in-process RPC client: rows follow writes, an optimistic row shows at once and gives way to the server's row, a failed send removes it, a write that changes nothing removes it, watching an on-demand audience loads it, a refused audience fails the watch, an action's span is the parent of its send and the server handles the write in the same trace, and a client starts and writes without `crypto.randomUUID` (a page served over plain HTTP): its ids come from `getRandomValues`.
- `SyncRowStore`, the client's row store port, with a memory layer and an IndexedDB layer: a client that starts again shows the stored rows, keeps its client id and asks for changes after its cursor. The IndexedDB layer is tested against `fake-indexeddb`, and in Chromium by the browser examples.
- `SyncLeader.layerBrowser`: tabs share one stream through Web Locks, a `BroadcastChannel` and the shared store. Tested with two clients in one process, on Node's own Web Locks and `BroadcastChannel`, and in Chromium by the browser examples: one stream for two tabs, a watch and an action in the second tab, and takeover when the first tab closes. In Node, with page events dispatched by the test: the tab that holds the stream gives it up on `pagehide` and the other tab takes over, it leads again after `pageshow`, and a `freeze` releases the leader lock before the event's microtasks end, that is before the page freezes.
- The whole path over real HTTP: `examples/notes` has a test with two clients against one server.
- `AppSync.endpoint(path)`, a handler on `syncServer.getSyncStream`, `MutationMiddleware.HttpApi` on both sides and `SyncClient.layerHttpApi`, tested over real HTTP with SSE: an action shows its optimistic row, then the server's row, and a row with a `DateTimeUtc` field arrives as a `DateTime`. The endpoint's keep-alive is 15 seconds unless given.
- `syncClient.watchChanges`, `@rowcast/core/tanstack-db` (`syncedCollectionOptions`, `syncedAction`) and `@rowcast/core/effect-ui` (`SyncedQuery.Service`), each tested in Node against a client fed with hand-made frames: first load, later changes, an optimistic row, a refused audience, and an on-demand watch that ends after the query's `idleTimeToLive`.
- `@rowcast/core/atom` (`syncedAtomFamily`, `syncedActionAtom`), tested the same way with an `AtomRegistry` and no React: also a failed send, two overlapping actions that both complete, a write that outlives its last reader, a client that outlives its last atom, a `ManagedRuntime` sharing the client through one memo map, and an on-demand watch that ends after the registry's idle time.
- Two browser examples on the terminal example's server, `examples/notes-tanstack-db` (React, TanStack DB) and `examples/notes-effect-ui`. Each has a Playwright check (`test:browser`, Chromium only, not part of `pnpm test`) with two tabs: a note added in one tab shows in the other, a rename too, a reload shows the rows from IndexedDB with the network blocked, one tab holds the stream, and the other takes over when it closes.
- Reconnects: a stream that ends is opened again after 1 second; while it keeps ending within 10 seconds and without a message, the delay doubles up to 30 seconds.
- Compile errors, each with a test: an RPC group or an `HttpApi` that lacks the sync stream is refused by `layerRpc` and `layerHttpApi`, and so is an `HttpApi` with a POST, PUT, PATCH or DELETE endpoint without `MutationMiddleware`.
- An action whose `send` passes no `MutationMiddleware`, tested over HTTP: it is logged as an error and leaves no optimistic row behind.

Not built:

- `refreshOn` (an eager audience changing while a stream is open) and `Audience.Public`.
- A minimum interval between reads, and shared reads between streams.
- Reads through `Reactivity.query`: it reruns once when invalidated mid-run, but runs each key's reads in their own fiber, so a stream's readers would read concurrently and out of order, its results queue is unbounded, and a failure ends only that query. The stream registers its keys with `SyncReactivity` and coalesces the reads itself instead.
- Access is checked when a stream opens, not again: a user who loses access keeps getting rows until the stream reconnects.
- On the client: a tab ignoring audiences only other tabs watch, pending mutations kept across a reload, stored rows surviving a row schema change (change the database name when a row's schema changes), batching of restarts, and an adapter for plain React.
- A hidden tab skipping store reads until it is shown, decided against: it saves one IndexedDB read per frame, and to stay correct the skipped frames must be merged per view and audience, dropped on `AudienceDropped`, and applied before the tab takes the stream (its cursor goes into the request).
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

Three test files need a real Postgres: the concurrency test runs transactions at the same time, `PgSyncReactivity` needs `LISTEN`/`NOTIFY`, and the schema rights test creates a role. They are skipped unless `SYNC_TEST_POSTGRES_URL` points at a server where they may create and drop a database and a role:

```sh
SYNC_TEST_POSTGRES_URL=postgres://user:password@localhost:5432/postgres pnpm test
```

### Releasing

Versions come from [changesets](https://github.com/changesets/changesets), in beta mode (`.changeset/pre.json`).

1. A change that users see gets a changeset: `pnpm changeset`, committed with the change. It goes in `.changeset/`, never `.changeset/pre/`: that folder holds changesets a beta release already consumed, and the release ignores them.
2. On `main`, the Release workflow opens a "Version Packages" pull request that bumps the version and writes the changelog.
3. Merging that pull request publishes to npm, through npm's trusted publishing: no token is stored.
