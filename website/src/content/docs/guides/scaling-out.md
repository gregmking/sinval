---
title: Scaling out with Redis or Valkey
description: Run several server instances, each delivering every hint.
sidebar:
  label: Scaling out
---

With one server instance you need nothing extra: the relay hands each tick to the hub in the same
process. With several, every instance must see every hint, because any instance can hold a given
browser's connection.

```bash
npm install @sinvaljs/broker-redis ioredis
```

Every instance runs a relay; the PostgreSQL advisory lock makes one of them the leader. The
leader publishes each tick to a Redis or Valkey stream, and every instance reads the whole stream
into its own hub:

```ts
import { SinvalRedisPublisher, SinvalRedisSubscriber } from '@sinvaljs/broker-redis';
import { Redis } from 'ioredis';

const publisher = new SinvalRedisPublisher({ redis: new Redis(redisUrl) });
const relay = new SinvalPgRelay({ connect, onTick: publisher.publish });
await relay.start();

// XREAD blocks, so give the subscriber its own connection.
const subscriber = new SinvalRedisSubscriber({
  redis: new Redis(redisUrl),
  executor: pool,
  onTick: (tick) => hub.onTick(tick),
});
await subscriber.start();
```

With the [standalone service](/sinval/guides/standalone-service/), set `SINVAL_REDIS_URL` instead.

## Redis is a fast path, not the record

Each instance checks that ticks arrive in an unbroken sequence. Anything missing is read from the
PostgreSQL outbox instead: trimmed stream entries, a leader that died mid-tick, a lost or flushed
stream, a corrupt entry. So Redis can lose data without sinval losing a hint, and it needs no
persistence.

Each instance reads the whole stream with `XREAD`. A consumer group would split hints between
instances, and an instance would never see the hints another one consumed; the test suite runs
exactly that as a negative control.

## Failover

If the leader dies or loses its database session, PostgreSQL releases its advisory lock when it
ends that session, and another instance's relay takes the lock on its next attempt (followers try
every `maxPollMs`, 250 ms by default). The new leader resumes from the last snapshot
the old one persisted, so some hints may be delivered twice and none is skipped.

## Requirements

- Redis 7 or later, or Valkey 8 or later. Any client with `call(command, ...args)` works;
  `ioredis` works as is.
- One stream key per deployment (`sinval:ticks` by default). Deployments that share a Redis need
  different keys.

The design and the failure cases it handles are in
[ADR-006](https://github.com/gregmking/sinval/blob/main/docs/adr/006-redis-valkey-stream-fanout.md).
