# Notes in the browser, with Effect UI

A small notes app on [`@effect/ui`](https://github.com/Effect-TS/ui) that runs rowcast's browser pieces in a real browser: the IndexedDB row store, `SyncLeader` across tabs, and the `@rowcast/effect-ui` adapter. It talks to the notes server of `examples/notes` (organization `org_1`, one demo user).

The app is client only: `BrowserHost.mount` renders it into `#app`, with no server rendering.

## Run it

```sh
# terminal 1: the notes server (in-memory PGlite, so it starts empty)
PORT=3212 pnpm --filter rowcast-example-notes server

# terminal 2: Vite on http://localhost:5212, proxying /rpc to the server
pnpm --filter rowcast-example-notes-effect-ui dev
```

## What to try

- Open the app in two tabs. Add a note in one: it shows at once (optimistic) and appears in the other.
- Click a note's title to rename it; Enter saves, Escape cancels. The other tab follows.
- Reload a tab: the notes show from IndexedDB before the stream has caught up.
- In the Network panel, only one tab has an open `/rpc` request with `"tag":"AppSync"`. Close that tab: another tab opens the stream and keeps receiving changes.
- Stop the server and add a note: the optimistic row goes away and the error shows.

## Browser check

```sh
npx playwright install chromium   # once
pnpm --filter rowcast-example-notes-effect-ui test:browser
```

It starts the server and Vite on 3212 and 5212 unless they already listen, opens two tabs in one Chromium context and checks: an add in tab A reaches tab B, a rename in tab B reaches tab A, a reload of tab A with its `/rpc` blocked still shows the notes, only one tab holds the sync stream (open `/rpc` requests whose body has `"tag":"AppSync"`, per tab), and after the stream's tab closes the other tab takes over and receives a note written from a second browser context. It is not part of `pnpm test`.

## Files

| File                    | Shows                                                                                                                                                                                 |
| ----------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `src/notes-client.ts`   | The client layer: `AppSyncClient.layerRpc`, `layerIndexedDbSyncRowStore`, `SyncLeader.layerBrowser`, and the RPC client for writes with `WriteConfirmationMiddleware.layerRpcClient`. |
| `src/notes-query.ts`    | `NotesQuery`, a `SyncedQuery.Service`: the notes of an organization as an Effect UI stream query.                                                                                     |
| `src/note-commands.ts`  | `AddNote` and `RenameNote`: `Command.Service`s whose layers are `syncClient.action(Notes, { optimistic, send })`.                                                                     |
| `src/notes-page.ts`     | The page: reads `NotesQuery` in `queries`, renders nothing until the first value, runs the commands, shows a failed write.                                                            |
| `src/main.ts`           | Mounts the page with `BrowserHost.mount` and provides the client layer.                                                                                                               |
| `test/browser-check.ts` | The Playwright check above.                                                                                                                                                           |
