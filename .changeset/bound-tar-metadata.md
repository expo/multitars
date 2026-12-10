---
'multitars': patch
---

`untar()` now rejects PAX headers larger than 256 KiB and PAX or GNU paths and link targets longer than 96 KiB. `tar()` output is unchanged.
