---
"@rowcast/core": patch
---

Streams that watch the same audience share the reads of changed rows: a changed row goes through `list` once per server process instead of once per open stream. First loads still read per stream.
