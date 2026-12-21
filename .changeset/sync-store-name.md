---
"@rowcast/core": patch
---

`syncStoreName(AppSync, "app-sync")` (`@rowcast/core/indexed-db`) names the browser store after your views' row schemas. Pass it to `layerIndexedDbSyncRowStore` and `SyncLeader.layerBrowser`, and a deploy that changes a row schema loads its rows anew instead of reading rows stored in the old form. A fixed name keeps working.
