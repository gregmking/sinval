import { SINVAL_EPOCH_HEADER, SinvalCursorError } from '@sinval/core';
import {
  SinvalAuthorizationError,
  SinvalRequestError,
  type SinvalConnection,
  type SinvalHub,
  type SinvalPrincipal,
} from '@sinval/server';
import { type FastifyPluginAsync, type FastifyReply, type FastifyRequest } from 'fastify';

/**
 * Stamp a response with its data's epoch (from `readSinvalEpoch(tx)`) so clients can fence it
 * (ADR-005). Also lists the header in `Access-Control-Expose-Headers`: without that, browsers hide
 * it from cross-origin `fetch` and fencing silently does nothing. A null epoch sets nothing.
 */
export function setSinvalEpoch(reply: FastifyReply, epoch: string | null): FastifyReply {
  if (epoch === null) {
    return reply;
  }
  reply.header(SINVAL_EPOCH_HEADER, epoch);
  const existing = reply.getHeader('access-control-expose-headers');
  const list = (Array.isArray(existing) ? existing.join(',') : String(existing ?? ''))
    .split(',')
    .map((s) => s.trim())
    .filter((s) => s.length > 0);
  if (!list.some((s) => s.toLowerCase() === SINVAL_EPOCH_HEADER || s === '*')) {
    list.push(SINVAL_EPOCH_HEADER);
    reply.header('access-control-expose-headers', list.join(', '));
  }
  return reply;
}

export interface SinvalFastifyOptions {
  readonly hub: SinvalHub;
  /** Route path. Default `/sinval/events`. */
  readonly path?: string;
  /**
   * Authenticate the request with your existing auth (session, JWT, ...). Return null to answer
   * 401. Never derive the tenant from a client-supplied value you have not verified.
   */
  readonly getPrincipal: (
    request: FastifyRequest,
  ) => SinvalPrincipal | null | Promise<SinvalPrincipal | null>;
  /**
   * Requested scope keys. Default: every `scope` query parameter
   * (`?scope=workspace:workspaceId=...&scope=...`).
   */
  readonly getScopeKeys?: (request: FastifyRequest) => readonly string[];
  /** SSE `retry:` hint sent when the stream opens, in ms. Default 2000. */
  readonly retryMs?: number;
}

const SSE_HEADERS = {
  'content-type': 'text/event-stream; charset=utf-8',
  'cache-control': 'no-cache, no-transform',
  connection: 'keep-alive',
  // Stop nginx and similar proxies from buffering the stream.
  'x-accel-buffering': 'no',
} as const;

function defaultScopeKeys(request: FastifyRequest): readonly string[] {
  const value = (request.query as Record<string, unknown> | undefined)?.scope;
  if (typeof value === 'string') {
    return [value];
  }
  if (Array.isArray(value)) {
    return value.filter((v): v is string => typeof v === 'string');
  }
  return [];
}

function lastEventIdOf(request: FastifyRequest): string | null {
  const header = request.headers['last-event-id'];
  if (typeof header === 'string' && header.length > 0) {
    return header;
  }
  // Browsers' EventSource cannot set headers on a fresh connection; allow a query fallback.
  const query = (request.query as Record<string, unknown> | undefined)?.lastEventId;
  return typeof query === 'string' && query.length > 0 ? query : null;
}

/**
 * Fastify route that serves a `SinvalHub` over Server-Sent Events.
 *
 * Status codes: 401 (no principal), 400 (bad scopes or `Last-Event-ID`), 403 (scope not
 * authorized), then 200 with an open `text/event-stream`. Headers set earlier by hooks (for
 * example `@fastify/cors`) are kept.
 */
export const sinvalFastify: FastifyPluginAsync<SinvalFastifyOptions> = (fastify, options) => {
  const path = options.path ?? '/sinval/events';
  const getScopeKeys = options.getScopeKeys ?? defaultScopeKeys;
  const retryMs = options.retryMs ?? 2000;

  fastify.get(path, async (request, reply) => {
    const principal = await options.getPrincipal(request);
    if (principal === null) {
      return reply.code(401).send({ error: 'unauthorized' });
    }

    const raw = reply.raw;
    let connection: SinvalConnection;
    try {
      connection = await options.hub.connect({
        principal,
        scopeKeys: getScopeKeys(request),
        lastEventId: lastEventIdOf(request),
        sink: {
          write: (chunk) => {
            raw.write(chunk);
          },
          get bufferedBytes() {
            return raw.writableLength;
          },
          close: () => {
            raw.end();
          },
        },
      });
    } catch (err) {
      if (err instanceof SinvalCursorError || err instanceof SinvalRequestError) {
        return reply.code(400).send({ error: 'bad_request', message: err.message });
      }
      if (err instanceof SinvalAuthorizationError) {
        // Do not echo which scopes were denied.
        return reply.code(403).send({ error: 'forbidden' });
      }
      throw err;
    }

    reply.hijack();
    const headers: Record<string, string | number | readonly string[]> = {};
    for (const [name, value] of Object.entries(reply.getHeaders())) {
      if (value !== undefined) {
        headers[name] = value;
      }
    }
    raw.writeHead(200, { ...headers, ...SSE_HEADERS });
    raw.write(`retry: ${retryMs}\n\n`);
    raw.on('close', () => {
      connection.close();
    });
    void connection.closed.then(() => {
      if (!raw.writableEnded) {
        raw.end();
      }
    });
    connection.start();
    return reply;
  });

  return Promise.resolve();
};
