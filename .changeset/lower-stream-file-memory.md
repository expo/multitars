---
'multitars': patch
---

Reduce peak memory when reading large, known-size `StreamFile` bodies with `bytes()` or `arrayBuffer()` by filling the output buffer as chunks arrive.
