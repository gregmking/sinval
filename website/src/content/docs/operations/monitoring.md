---
title: Monitoring
description: Health checks, metrics and events to watch.
---

## Standalone service

`GET /health` answers 200 `{"ok": true, "leader": ..., "connections": ...}`, or 503 when the
database is unreachable or the service is shutting down. Use it for readiness and liveness checks.

`GET /metrics` serves Prometheus text (turn it off with `SINVAL_METRICS=false`):

| Metric                                     | Type    | Meaning                                                                                                                   |
| :----------------------------------------- | :------ | :------------------------------------------------------------------------------------------------------------------------ |
| `sinval_connections`                       | gauge   | Open SSE connections on this instance                                                                                     |
| `sinval_connections_opened_total{resumed}` | counter | Connections opened, fresh or resumed                                                                                      |
| `sinval_connections_closed_total{reason}`  | counter | Connections closed: `client`, `revoked`, `evicted_slow_consumer`, `evicted_replay_backlog`, `replay_failed`, `hub_closed` |
| `sinval_replays_total{outcome}`            | counter | Replays from `Last-Event-ID`: `complete` or `resync_required`                                                             |
| `sinval_resyncs_total{reason}`             | counter | `resync_required` frames sent                                                                                             |
| `sinval_revocations_total`                 | counter | Revocations applied to open connections                                                                                   |
| `sinval_hub_errors_total`                  | counter | Errors on individual connections                                                                                          |
| `sinval_ticks_total{kind}`                 | counter | Tick pages delivered to the hub on this instance                                                                          |
| `sinval_hints_total`                       | counter | Outbox rows delivered to the hub on this instance                                                                         |
| `sinval_relay_leader`                      | gauge   | 1 if this instance holds the relay lock                                                                                   |
| `sinval_relay_lag_txids`                   | gauge   | Transaction ids assigned since the relay's last delivered snapshot (leader only)                                          |
| `sinval_relay_errors_total`                | counter | Relay errors; it reconnects on its own                                                                                    |
| `sinval_relay_events_total{type}`          | counter | Relay events: `leader_acquired`, `connection_lost`, `reconnected`, `headroom`, `runway_low`, `prune`                      |
| `sinval_partition_runway_txids`            | gauge   | Transaction ids of partition runway left                                                                                  |
| `sinval_fanout_fills_total{reason}`        | counter | With Redis: ranges read from PostgreSQL instead of the stream (`gap`, `malformed`, `idle`)                                |
| `sinval_fanout_redis_errors_total`         | counter | With Redis: read errors (retried)                                                                                         |

## What to alert on

- **Exactly one leader.** `sum(sinval_relay_leader)` should be 1 across instances. 0 for more than a
  few seconds means nothing is draining the outbox.
- **Relay lag.** `sinval_relay_lag_txids` growing steadily means the relay is falling behind
  commits.
- **Partition runway.** `sinval_partition_runway_txids` falling toward zero, or
  `sinval_relay_events_total{type="runway_low"}` increasing, means maintenance isn't keeping up.
  Running out makes emits fail.
- **Evictions.** A rising `sinval_connections_closed_total{reason=~"evicted_.*"}` means clients or
  proxies can't keep up with the stream.
- **Resyncs.** A rising `sinval_resyncs_total` means clients are coming back after retention more
  often than expected, which costs full refetches.

## In your own server

The library packages don't export metrics themselves. They report events you can count:

- `SinvalHub`: `onEvent` with `connected`, `closed` (and its reason), `replayed`, `resync_sent`,
  `revoked`, `error`.
- `SinvalPgRelay`: `onEvent` with `leader_acquired`, `connection_lost`, `reconnected`, `headroom`,
  `runway_low`, `prune`, and `onError`; `relay.isLeader` and `relay.lastSnapshot` for gauges.
- `SinvalRedisSubscriber`: `onEvent` with `filled` and `redis_error`.

In the browser, `useSinvalStatus(source)` (or `source.on('status', ...)`) gives the connection state
for a "live" indicator: `connecting`, `open`, `backoff`, `paused`, `closed` or `failed`.
