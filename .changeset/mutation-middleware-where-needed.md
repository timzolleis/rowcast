---
"@rowcast/core": patch
---

`MutationMiddleware` is no longer demanded on every RPC and endpoint. `layerHttpApi` demands it on endpoints that can write (POST, PUT, PATCH, DELETE), not on reads or sync endpoints. An RPC has no method, so `layerRpc` demands it on none. An action that sends no request through it logs an error and drops its optimistic row, instead of showing it forever.
