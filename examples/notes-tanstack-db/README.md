# notes-tanstack-db

The notes of `examples/notes` in the browser: React, TanStack DB and `@rowcast/core/tanstack-db`, with rows kept in IndexedDB and one sync stream shared between tabs.

## Run it

```sh
PORT=3211 pnpm --filter rowcast-example-notes server
pnpm --filter rowcast-example-notes-tanstack-db dev
```

Open http://localhost:5211. Vite proxies `/rpc` to the notes server on port 3211, so the page and the server share an origin.

The server keeps its notes in memory. After a restart, clear the site's data (DevTools, Application, Clear site data): the stored rows and cursor belong to the old server, and the client does not notice the change.

## What to try

- Add a note, and rename one by clicking its title. Both show at once: the row is optimistic until the server's row replaces it.
- Open a second tab. A note added or renamed in one tab shows in the other.
- Reload a tab. The notes show at once, from IndexedDB, then follow the server again.
- In DevTools, Network, filter on `rpc`: one tab holds the `AppSync` request, which stays open. Close that tab and the other one opens it.
- Stop the server and add a note: the row shows, then goes away with an error.

## Files

| File                    | Shows                                                                                                                                                              |
| ----------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `src/notes-client.ts`   | The client layer (`AppSyncClient.layerRpc` with the IndexedDB row store and `SyncLeader.layerBrowser`, the RPC client for writes), the collection and the actions. |
| `src/notes-page.tsx`    | The UI: a live query on the collection, sorted by title, and the two actions.                                                                                      |
| `vite.config.ts`        | The `/rpc` proxy.                                                                                                                                                  |
| `test/browser-check.ts` | A Playwright check in Chromium: two tabs of one browser, one stream, a reload from IndexedDB, and takeover after the stream's tab closes.                          |

The definitions (`Notes`, `OrganizationAudience`, `AppSync`, `AppRpcs`) come from `rowcast-example-notes/notes-app`; the server is `examples/notes`.

## Browser check

```sh
pnpm --filter rowcast-example-notes-tanstack-db exec playwright install chromium
pnpm --filter rowcast-example-notes-tanstack-db test:browser
```

It starts the server on 3211 and Vite on 5211 unless they already run, and stops what it started. It is not part of `pnpm test`.

It counts the sync stream as the `/rpc` requests whose body has the `AppSync` tag and that have not finished, per tab. The short request an action sends for the latest versions does not count.
