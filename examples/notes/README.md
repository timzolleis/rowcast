# Notes example

One server and any number of terminal clients, over Effect RPC on plain HTTP. The server keeps notes in an in-memory Postgres (PGlite).

```sh
pnpm --filter rowcast-example-notes server
pnpm --filter rowcast-example-notes client watch
pnpm --filter rowcast-example-notes client add Groceries
pnpm --filter rowcast-example-notes client rename <noteId> Shopping
```

Every `watch` terminal prints the notes again each time they change.

- `src/notes-app.ts`: the shared definitions (README steps 1 to 4, and the RPC group).
- `src/notes-server.ts`: the layers (steps 5 to 8).
- `src/notes-client.ts`: the client and two actions.
- `test/notes-over-http.test.ts`: two clients against a real server.
