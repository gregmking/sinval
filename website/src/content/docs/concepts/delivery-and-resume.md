---
title: Delivery and resume
description: Cursors, reconnects, retention, and what at-least-once means for hints.
---

## Cursors

Every SSE frame that moves the client forward carries an `id`, a resume cursor:

```text
id: v1:756:760:757,758
event: hint
data: {"scopeKey":"project:projectId=7c4a…","eventType":"task.changed","entityId":"347e…"}
```

`v1:<xmin>:<xmax>:<in-progress txids>` is a PostgreSQL snapshot. It describes exactly which
transactions the client has seen, so on reconnect the server replays the outbox rows that are
visible now and weren't then. A late commit is never skipped, because it is in the in-progress
list until it commits.

If the in-progress list would make the cursor longer than 2 KB, the server sends `v1x:<xmin>`
instead. Replaying from it may repeat a few hints, which is harmless for invalidation.

## Reconnecting

`SinvalEventSource` (in `@sinvaljs/client`) does all of this for you:

- it reconnects with decorrelated-jitter backoff (1 s to 30 s by default) and sends the last `id`
  it received as `Last-Event-ID`;
- a connection that stays silent past the heartbeat timeout is treated as dead and reopened;
- after the tab has been hidden for 5 minutes it disconnects, and reconnects as soon as the tab
  is visible again;
- going back online skips any pending backoff.

The server replays the missed range, then hands off to live delivery without a gap or a duplicate.
At most 8 replays run at once per hub (`maxConcurrentReplays`), so a reconnect storm after a
deploy can't exhaust the database pool.

## Exactly once, at least once

- **While a connection stays up**, each hint is delivered once.
- **Across a drop in the middle of a tick**, the client may receive some hints twice. The cursor
  only advances at the end of a tick, so a reconnect replays the whole tick rather than lose the
  rest of it. Repeated hints cost at most a refetch, and coalescing usually absorbs them.
- **Across a leader failover**, the new leader resumes from the last snapshot the old one
  persisted. Again: possibly repeated, never skipped.

## Retention and resync

Replay reads the outbox, which keeps hints for `retainForMs` (default one hour). A client whose
cursor is older than that gets one frame:

```text
event: sinval.resync_required
data: {"reason":"retention_expired"}
```

and then live delivery continues. Cache adapters treat it as "refetch everything in these scopes".
The same event is sent when Redis fan-out loses a range it can't refill (`broker_gap`), and the
client sends one to itself when the server refuses its cursor (HTTP 400).

## Fresh connections

A page usually loads its data and opens the stream at the same moment. A write that commits after
the data was read but before the stream's starting snapshot would otherwise be missed. So when a
connection starts without a cursor, the cache adapters refetch the queries they track, unless
[epochs](/sinval/concepts/epochs/) show the cached data is at least as new as the connection's
starting point. On first load this can cost one extra fetch per query. Resumed connections need
no catch-up.

## Slow clients

The hub never buffers without limit. A connection with more than 1 MiB of unsent output
(`highWaterBytes`), or one that falls more than 5000 ticks behind while it is still replaying
(`maxBufferedTicks`), is closed. The client reconnects with its cursor and catches up through
replay, so nothing is lost.
