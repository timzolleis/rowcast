---
"@rowcast/core": patch
---

The server is a service you declare once: `class AppSyncServer extends SyncServer.Service<AppSyncServer>()("app/AppSyncServer", { sync: AppSync }) {}`. Its layer resolves your views, audiences, `SyncStorage` and `SyncReactivity` once, when it is built, so handlers no longer require them per call.

- `AppSync.publish(event)` becomes `syncServer.handleEvent(event)`, and `AppSync.publish(change)` becomes `syncServer.publishViewChanges([change])`. Both need nothing from the caller's context.
- `AppSync.stream(request)` becomes `Stream.unwrap(syncServer.getSyncStream(request))` in an RPC handler, and `AppSync.handleEndpoint` becomes `({ payload }) => syncServer.getSyncStream(payload)` in an `HttpApi` handler. `getSyncStream` requires only your audiences' requirements, such as `CurrentUser`.
- `AppSyncServer.layer` needs every view and audience layer you added to `AppSync`, plus `SyncStorage` and `SyncReactivity`.
