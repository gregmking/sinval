---
title: HTTP and SSE protocol
description: The wire format between the hub and a client, for custom clients and debugging.
sidebar:
  label: HTTP and SSE protocol
---

`SinvalEventSource` implements all of this. You only need this page to write a client in another
language, or to debug with `curl`.

## Request

```http
GET /sinval/events?scope=project:projectId=7c4a…&scope=project:projectId=91b0… HTTP/1.1
Accept: text/event-stream
Authorization: Bearer …
Last-Event-ID: v1:756:760:757,758
```

- One `scope` query parameter per scope key, URL-encoded: 1 to 64 keys (the hub's
  `maxScopesPerConnection`), each non-empty, at most 512 characters, and not `*`.
- `Last-Event-ID` is optional: the `id` of the last frame received, to resume. Cursors longer than
  4 KB are rejected.
- Authentication is whatever your `getPrincipal` reads: a header, a cookie.

## Responses

| Status | Body                                     | Meaning                                                          |
| :----- | :--------------------------------------- | :--------------------------------------------------------------- |
| 200    | `text/event-stream`                      | The stream                                                       |
| 400    | `{"error": "bad_request", "message": …}` | Malformed scopes or `Last-Event-ID`. Drop the cursor and resync. |
| 401    | `{"error": "unauthorized"}`              | No principal. Refresh credentials and retry.                     |
| 403    | `{"error": "forbidden"}`                 | A requested scope is not authorized. Don't retry as is.          |
| 405    | `{"error": "method_not_allowed"}`        | Not a `GET` (web handler)                                        |

The stream response has `cache-control: no-cache, no-transform` and `x-accel-buffering: no`. It
starts with `retry: 2000` (the web handler's `retryMs`), a hint for the reconnect delay.

## Frames

Standard Server-Sent Events, one blank line between frames.

**Hint:**

```text
id: v1:756:760:757,758
event: hint
data: {"scopeKey":"project:projectId=7c4a…","eventType":"task.changed","entityId":"347e…"}
```

`entityId` is omitted when the hint has none.

**Heartbeat** (every 15 s by default, `heartbeatMs`), a comment, sometimes with a new cursor:

```text
id: v1:761:761:
: heartbeat
```

A fresh connection (no `Last-Event-ID`) first receives a heartbeat whose `id` is its starting
cursor. Treat a connection silent for much longer than the heartbeat interval as dead (the client
uses 45 s).

**Resync required:**

```text
id: v1:900:900:
event: sinval.resync_required
data: {"reason":"retention_expired","scopes":["project:projectId=7c4a…"]}
```

`reason` is `retention_expired` (the connection fell behind retention) or `broker_gap` (the tick
feed skipped a range); `manual` is reserved and accepted by the parser. The hub lists the affected
scopes; a client should treat a frame without `scopes` as covering all of them. Refetch everything
in those scopes; live delivery continues.

**Revoked:**

```text
event: sinval.revoked
data: {"scopes":["project:projectId=7c4a…"]}
```

Those scopes are removed from the connection. Drop cached data for them, and don't request them
on reconnect. If no scope remains, the server closes the stream. A revoked frame usually has no
`id`; it doesn't move the cursor.

## Cursors

`v1:<xmin>:<xmax>:<xip>` is a PostgreSQL snapshot (`pg_snapshot` text form with `v1:` in front and
`:` before the comma-separated in-progress list). When the in-progress list would make it longer
than 2 KB, the server sends `v1x:<xmin>` instead; resuming from it may repeat some hints.

Clients must treat cursors as opaque, store the `id` of the **last frame received**, and send it
back unchanged. The server only advances the cursor at the end of a tick, so resuming after a drop
in the middle of a tick repeats that tick rather than skipping its remainder.

## Epoch header

Responses from your API may carry `X-Sinval-Epoch: e1:<xmin>:<xmax>:<xip>`, the snapshot the
response was read at. See [Epochs](/sinval/concepts/epochs/). Compare epochs with
`compareSnapshots` from `@sinvaljs/core`, or reimplement the visible-set comparison described in
[ADR-005](https://github.com/gregmking/sinval/blob/main/docs/adr/005-tanstack-query-coalescing-jitter-and-epoch-fencing.md).

## Building blocks in @sinvaljs/core

`formatSseFrame` / `parseSseFrame`, `encodeCursor` / `decodeCursor`, and `encodeEpoch` /
`compareSnapshots` implement all of the above for custom transports. See the
[API reference](/sinval/reference/api/sinvaljs/core/).
