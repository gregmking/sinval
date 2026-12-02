# @sinvaljs/broker-redis

Fan [sinval](https://github.com/gregmking/sinval) hints out to every server instance through a
Redis or Valkey stream.

```bash
npm install @sinvaljs/broker-redis ioredis
```

With one server instance you do not need this package. With several, one relay leader publishes
each tick to a stream and every instance reads all of it:

```ts
import { SinvalRedisPublisher, SinvalRedisSubscriber } from '@sinvaljs/broker-redis';
import { Redis } from 'ioredis';

// Every instance runs a relay; the advisory lock makes one of them the leader.
const publisher = new SinvalRedisPublisher({ redis: new Redis(redisUrl) });
const relay = new SinvalPgRelay({ connect, onTick: publisher.publish });
await relay.start();

// Every instance reads the stream into its own hub. XREAD blocks, so give it its own connection.
const subscriber = new SinvalRedisSubscriber({
  redis: new Redis(redisUrl),
  executor: pool,
  onTick: (tick) => hub.onTick(tick),
});
await subscriber.start();
```

Redis is a fast path, not the source of truth
([ADR-006](https://github.com/gregmking/sinval/blob/main/docs/adr/006-redis-valkey-stream-fanout.md)).
Each instance checks that ticks arrive in an unbroken sequence; anything missing (trimmed entries,
a leader that died mid-tick, a lost stream, a corrupt entry) is read from the PostgreSQL outbox
instead. Each instance reads the whole stream with `XREAD`; a consumer group would split hints
between instances and lose them.

Tested against Redis 7 and Valkey 8. Any client with `call(command, ...args)` works; `ioredis` works
as is.

## License

MIT
