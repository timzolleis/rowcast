---
"@rowcast/core": patch
---

Watching a large view costs less per change: a one-row change among 5,000 rows takes 5.7 ms instead of 18.3 ms. Rows are sorted with one `Intl.Collator`, in the same order as before, and checked against the view's schema only while an optimistic edit is pending.
