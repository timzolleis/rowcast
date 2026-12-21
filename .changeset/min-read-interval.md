---
"@rowcast/core": patch
---

`Rowcast.make("AppSync", { minReadInterval: "200 millis" })` makes a stream wait between reads. The first change is sent at once; those within the interval after it arrive in one frame. Without the option nothing changes. `Rowcast.make`'s options are now each optional.
