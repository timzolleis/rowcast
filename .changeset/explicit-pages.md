---
"@rowcast/core": patch
---

A view's `list` can return `new ViewPage({ rows, nextPageAfter })` for a page, so leaving rows out of it no longer ends the first load early. An array still works: it is the last page when it is shorter than `limit`.
