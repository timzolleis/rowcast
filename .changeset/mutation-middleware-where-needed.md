---
"@rowcast/core": patch
---

`layerRpc` and `layerHttpApi` no longer demand `MutationMiddleware` on every RPC and endpoint. Only those an action sends need it, so an API that only syncs views needs none. An action that sends no request through it logs an error and drops its optimistic row, instead of showing it forever.
