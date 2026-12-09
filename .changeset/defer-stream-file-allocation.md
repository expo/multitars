---
'multitars': patch
---

Delay preallocation in `StreamFile.bytes()` and `arrayBuffer()` until at least half the declared size has arrived, so a short body cannot trigger a disproportionately large allocation.
