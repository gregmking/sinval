import { SinvalRedisPublisher, SinvalRedisSubscriber } from '@sinvaljs/broker-redis';
import { sinvalFastify } from '@sinvaljs/fastify';
import {
  SinvalPgRelay,
  ensureSinvalSchema,
  type SinvalPgRelayOptions,
  type SinvalTick,
} from '@sinvaljs/pg';
import { SinvalHub, type SinvalHubEvent, type SinvalHubOptions } from '@sinvaljs/server';
import Fastify, { type FastifyInstance } from 'fastify';
import { Redis } from 'ioredis';
import pg from 'pg';
import { createPrincipalResolver, createScopeAuthorizer } from './auth.js';
import type { StandaloneConfig } from './config.js';
import { StandaloneMetrics } from './metrics.js';

/** Knobs for tests and embedding; a deployment configures everything through `StandaloneConfig`. */
export interface StandaloneOverrides {
  readonly hub?: Partial<Omit<SinvalHubOptions, 'executor' | 'schema' | 'authorizeScopes'>>;
  readonly relay?: Partial<
    Omit<SinvalPgRelayOptions, 'onTick' | 'schema' | 'connect' | 'sessionClient'>
  >;
  /** Start the relay's loop (default). `false` only initializes its cursor; call `tickOnce()`. */
  readonly startRelay?: boolean;
  /** Fastify's logger. Default: JSON logs at `config.logLevel`. */
  readonly logger?: boolean;
  readonly onHubEvent?: (event: SinvalHubEvent) => void;
}

export interface StandaloneService {
  readonly server: FastifyInstance;
  readonly hub: SinvalHub;
  readonly relay: SinvalPgRelay;
  readonly metrics: StandaloneMetrics;
  /** `http://host:port` the server listens on. */
  readonly url: string;
  /**
   * End SSE streams, stop accepting requests, stop the relay and fan-out, close connections.
   * Streams are ended before the server waits for open requests: an SSE response never finishes
   * on its own, so the other order hangs until every client leaves.
   */
  stop(): Promise<void>;
}

/** Start the relay, the hub and the HTTP server described by `config`. */
export async function startStandalone(
  config: StandaloneConfig,
  overrides: StandaloneOverrides = {},
): Promise<StandaloneService> {
  const owner = new pg.Pool({ connectionString: config.databaseUrl, max: 10 });
  const authPool = new pg.Pool({ connectionString: config.authDatabaseUrl, max: 10 });
  const swallow = () => undefined;
  owner.on('error', swallow);
  authPool.on('error', swallow);
  const redisClients: Redis[] = [];
  const cleanup = async () => {
    for (const c of redisClients) c.disconnect();
    await owner.end();
    await authPool.end();
  };

  try {
    if (!config.readOnly) {
      await ensureSinvalSchema(owner, {
        schema: config.schema,
        ...(config.txidSpan !== undefined ? { txidSpan: config.txidSpan } : {}),
      });
    } else {
      const res = await owner.query<{ outbox: string | null; meta: string | null }>(
        `SELECT to_regclass($1)::text AS outbox, to_regclass($2)::text AS meta`,
        [`"${config.schema}".sinval_outbox`, `"${config.schema}".sinval_meta`],
      );
      if (res.rows[0]?.outbox == null || res.rows[0].meta == null) {
        throw new Error(
          `Read-only mode, but schema "${config.schema}" has no sinval outbox. ` +
            'Install it first: sinval schema ensure (from @sinvaljs/pg), or start once without read-only mode.',
        );
      }
    }

    const metrics = new StandaloneMetrics();
    for (const [name, type, help] of [
      ['sinval_connections', 'gauge', 'Open SSE connections on this instance.'],
      ['sinval_connections_opened_total', 'counter', 'SSE connections opened.'],
      ['sinval_relay_errors_total', 'counter', 'Relay errors (it reconnects on its own).'],
    ] as const) {
      metrics.declare(name, type, help);
    }

    // Assigned below; the hub's event handler only runs once connections exist.
    let hubRef: SinvalHub | null = null;
    const hub = new SinvalHub({
      executor: owner,
      schema: config.schema,
      authorizeScopes: createScopeAuthorizer(config.authorize, authPool),
      ...(config.heartbeatMs !== undefined ? { heartbeatMs: config.heartbeatMs } : {}),
      ...(config.maxScopesPerConnection !== undefined
        ? { maxScopesPerConnection: config.maxScopesPerConnection }
        : {}),
      ...overrides.hub,
      onEvent: (event) => {
        metrics.onHubEvent(event, hubRef?.connectionCount ?? 0);
        overrides.hub?.onEvent?.(event);
        overrides.onHubEvent?.(event);
      },
    });
    hubRef = hub;
    const deliver = (tick: SinvalTick) => {
      metrics.onTick(tick);
      hub.onTick(tick);
    };

    // With Redis, the relay leader publishes and every instance (the leader too) reads back.
    let publisher: SinvalRedisPublisher | null = null;
    let subscriber: SinvalRedisSubscriber | null = null;
    if (config.redisUrl !== null) {
      const writeConn = new Redis(config.redisUrl, { maxRetriesPerRequest: null });
      const readConn = new Redis(config.redisUrl, { maxRetriesPerRequest: null });
      redisClients.push(writeConn, readConn);
      for (const c of redisClients) c.on('error', swallow);
      const streamKey =
        config.redisStreamKey !== undefined ? { streamKey: config.redisStreamKey } : {};
      publisher = new SinvalRedisPublisher({ redis: writeConn, ...streamKey });
      subscriber = new SinvalRedisSubscriber({
        redis: readConn,
        executor: owner,
        schema: config.schema,
        ...streamKey,
        onTick: deliver,
        onEvent: (e) => {
          metrics.onSubscriberEvent(e);
        },
      });
    }

    const server = Fastify({
      logger: overrides.logger === false ? false : { level: config.logLevel },
      trustProxy: true,
    });

    const relay = new SinvalPgRelay({
      connect: async () => {
        const client = new pg.Client({ connectionString: config.databaseUrl });
        client.on('error', swallow);
        await client.connect();
        return client;
      },
      schema: config.schema,
      wakeup: config.wakeup,
      retainForMs: config.retentionMs,
      ...(config.notifyChannel !== undefined ? { notifyChannel: config.notifyChannel } : {}),
      ...(config.txidSpan !== undefined ? { txidSpan: config.txidSpan } : {}),
      ...(config.readOnly ? { maintenanceIntervalMs: null } : {}),
      ...overrides.relay,
      onTick: publisher !== null ? publisher.publish : deliver,
      onEvent: (event) => {
        metrics.onRelayEvent(event);
        overrides.relay?.onEvent?.(event);
      },
      onError: (err) => {
        metrics.inc('sinval_relay_errors_total', 'Relay errors (it reconnects on its own).');
        server.log.error({ err }, 'relay error');
        overrides.relay?.onError?.(err);
      },
    });

    metrics.collectOnScrape(async () => {
      metrics.set(
        'sinval_connections',
        'Open SSE connections on this instance.',
        hub.connectionCount,
      );
      metrics.set(
        'sinval_relay_leader',
        'Whether this instance holds the relay lock and drains the outbox.',
        relay.isLeader ? 1 : 0,
      );
      const last = relay.lastSnapshot;
      if (relay.isLeader && last !== null) {
        const res = await owner.query<{ xmax: string }>(
          'SELECT pg_snapshot_xmax(pg_current_snapshot())::text AS xmax',
        );
        const behind = BigInt(res.rows[0]!.xmax) - last.xmax;
        metrics.set(
          'sinval_relay_lag_txids',
          'Transaction IDs assigned since the snapshot the relay last delivered up to.',
          Number(behind > 0n ? behind : 0n),
        );
      }
    });

    // CORS for the configured origins, with credentials (cookies for forward auth).
    const origins = new Set(config.allowedOrigins);
    server.addHook('onRequest', async (request, reply) => {
      const origin = request.headers.origin;
      if (origin !== undefined && origins.has(origin)) {
        reply.header('access-control-allow-origin', origin);
        reply.header('access-control-allow-credentials', 'true');
        reply.header('vary', 'Origin');
        if (request.method === 'OPTIONS') {
          reply.header('access-control-allow-methods', 'GET');
          reply.header(
            'access-control-allow-headers',
            'authorization, last-event-id, content-type',
          );
          reply.header('access-control-max-age', '600');
          return reply.code(204).send();
        }
      } else if (request.method === 'OPTIONS') {
        return reply.code(403).send();
      }
      return undefined;
    });

    let stopping = false;
    server.get('/health', async (_request, reply) => {
      try {
        await owner.query('SELECT 1');
      } catch {
        return reply.code(503).send({ ok: false, error: 'database' });
      }
      if (stopping) return reply.code(503).send({ ok: false, error: 'stopping' });
      return {
        ok: true,
        readOnly: config.readOnly,
        leader: relay.isLeader,
        connections: hub.connectionCount,
      };
    });

    if (config.metrics) {
      server.get('/metrics', async (_request, reply) =>
        reply.type('text/plain; version=0.0.4').send(await metrics.render()),
      );
    }

    const resolvePrincipal = createPrincipalResolver(config.principal);
    await server.register(sinvalFastify, {
      hub,
      path: config.path,
      getPrincipal: (request) => resolvePrincipal(request),
    });

    if (overrides.startRelay === false) {
      await relay.initializeCursor();
    } else {
      await relay.start();
    }
    if (subscriber !== null) await subscriber.start();
    const url = await server.listen({ host: config.host, port: config.port });

    return {
      server,
      hub,
      relay,
      metrics,
      url,
      async stop() {
        stopping = true;
        const closing = server.close();
        hub.close();
        await closing;
        await relay.stop();
        if (subscriber !== null) await subscriber.stop();
        if (publisher !== null) await publisher.close();
        await cleanup();
      },
    };
  } catch (err) {
    await cleanup().catch(swallow);
    throw err;
  }
}
