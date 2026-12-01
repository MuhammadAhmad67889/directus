---
'@directus/api': patch
---

Fixed the data cache staying stale after Redis came back from an outage or a restart from its snapshot. The data cache is now purged when its Redis connection first comes up and whenever it reconnects after a drop, so a purge lost while Redis was unreachable no longer leaves old list results in place until the TTL ends.
