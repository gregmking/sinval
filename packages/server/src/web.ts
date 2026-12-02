import { SINVAL_EPOCH_HEADER, SinvalCursorError } from '@sinval/core';
import { SinvalAuthorizationError, SinvalRequestError } from './errors.js';
import {
  type SinvalConnection,
  type SinvalHub,
  type SinvalPrincipal,
  type SinvalSink,
} from './hub.js';

export type SinvalHeadersInit = NonNullable<ConstructorParameters<typeof Headers>[0]>;

export interface SinvalWebHandlerOptions {
  readonly hub: SinvalHub;
  /**
   * Authenticate the request with your existing auth (session cookie, JWT, ...). Return null to
   * answer 401. Never derive the tenant from an unverified client-supplied value.
   */
  readonly getPrincipal: (
    request: Request,
  ) => SinvalPrincipal | null | Promise<SinvalPrincipal | null>;
  /**
   * Requested scope keys. Default: every `scope` query parameter
   * (`?scope=workspace:workspaceId=...&scope=...`).
   */
  readonly getScopeKeys?: (request: Request) => readonly string[];
  /** SSE `retry:` hint sent when the stream opens, in ms. Default 2000. */
  readonly retryMs?: number;
  /** Optional extra headers merged onto responses (for example CORS headers). */
  readonly headers?: SinvalHeadersInit | ((request: Request) => SinvalHeadersInit | undefined);
}

const SSE_HEADERS = {
  'content-type': 'text/event-stream; charset=utf-8',
  'cache-control': 'no-cache, no-transform',
  'x-accel-buffering': 'no',
} as const;

const encoder = new TextEncoder();

/**
 * Stamp a Web `Headers` object with `X-Sinval-Epoch` (from `readSinvalEpoch(tx)`) and list it in
 * `Access-Control-Expose-Headers` so cross-origin `fetch` can read it (ADR-005). A null epoch
 * leaves `headers` unchanged.
 */
export function applySinvalEpochHeader(headers: Headers, epoch: string | null): Headers {
  if (epoch === null) {
    return headers;
  }
  headers.set(SINVAL_EPOCH_HEADER, epoch);
  const existing = headers.get('access-control-expose-headers') ?? '';
  const list = existing
    .split(',')
    .map((s) => s.trim())
    .filter((s) => s.length > 0);
  if (!list.some((s) => s.toLowerCase() === SINVAL_EPOCH_HEADER || s === '*')) {
    list.push(SINVAL_EPOCH_HEADER);
    headers.set('access-control-expose-headers', list.join(', '));
  }
  return headers;
}

function defaultScopeKeys(request: Request): readonly string[] {
  return new URL(request.url).searchParams.getAll('scope');
}

function lastEventIdOf(request: Request): string | null {
  const header = request.headers.get('last-event-id');
  if (header !== null && header.length > 0) {
    return header;
  }
  const query = new URL(request.url).searchParams.get('lastEventId');
  return query !== null && query.length > 0 ? query : null;
}

function mergeHeaders(base: SinvalHeadersInit | undefined, extra: Record<string, string>): Headers {
  const headers = new Headers(base);
  for (const [k, v] of Object.entries(extra)) {
    headers.set(k, v);
  }
  return headers;
}

function jsonResponse(
  status: number,
  body: Record<string, unknown>,
  baseHeaders: SinvalHeadersInit | undefined,
  extra: Record<string, string> = {},
): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: mergeHeaders(baseHeaders, {
      'content-type': 'application/json; charset=utf-8',
      ...extra,
    }),
  });
}

/**
 * Web-Standard Fetch (`Request` -> `Response`) SSE handler for `SinvalHub`.
 *
 * Works directly in Hono (`app.get('/sinval/events', (c) => handler(c.req.raw))`), Next.js App
 * Router route handlers (`export const GET = handler`), Bun, Deno, and Node 22+.
 *
 * Status codes match `@sinval/fastify`: 405 (non-GET), 401 (no principal), 400 (bad scopes or
 * `Last-Event-ID`), 403 (scope not authorized), then 200 with a `ReadableStream` of SSE bytes.
 */
export function createSinvalHandler(
  options: SinvalWebHandlerOptions,
): (request: Request) => Promise<Response> {
  const getScopeKeys = options.getScopeKeys ?? defaultScopeKeys;
  const retryMs = options.retryMs ?? 2000;

  return async (request: Request): Promise<Response> => {
    const extraHeaders =
      typeof options.headers === 'function' ? options.headers(request) : options.headers;

    if (request.method !== 'GET') {
      return jsonResponse(405, { error: 'method_not_allowed' }, extraHeaders, { allow: 'GET' });
    }

    const principal = await options.getPrincipal(request);
    if (principal === null) {
      return jsonResponse(401, { error: 'unauthorized' }, extraHeaders);
    }

    // Pull-driven byte queue so `sink.bufferedBytes` reflects exact unread bytes when a consumer
    // stalls, letting SinvalHub enforce `highWaterBytes` eviction reliably.
    const queue: Uint8Array[] = [];
    let head = 0;
    let queuedBytes = 0;
    let streamController: ReadableStreamDefaultController<Uint8Array> | null = null;
    let streamClosed = false;

    const drain = (): void => {
      if (streamController === null || streamClosed) {
        return;
      }
      while (head < queue.length && (streamController.desiredSize ?? 0) > 0) {
        const chunk = queue[head++]!;
        queuedBytes -= chunk.byteLength;
        streamController.enqueue(chunk);
      }
      if (head > 0 && head === queue.length) {
        queue.length = 0;
        head = 0;
      } else if (head > 64) {
        queue.splice(0, head);
        head = 0;
      }
    };

    const closeStream = (): void => {
      if (streamClosed) {
        return;
      }
      streamClosed = true;
      queue.length = 0;
      head = 0;
      queuedBytes = 0;
      if (streamController !== null) {
        try {
          streamController.close();
        } catch {
          // Already closed or cancelled by the runtime.
        }
      }
    };

    const sink: SinvalSink = {
      write(chunk: string) {
        if (streamClosed) {
          return;
        }
        const bytes = encoder.encode(chunk);
        queue.push(bytes);
        queuedBytes += bytes.byteLength;
        drain();
      },
      get bufferedBytes() {
        return queuedBytes;
      },
      close: closeStream,
    };

    let connection: SinvalConnection;
    try {
      connection = await options.hub.connect({
        principal,
        scopeKeys: getScopeKeys(request),
        lastEventId: lastEventIdOf(request),
        sink,
      });
    } catch (err) {
      if (err instanceof SinvalCursorError || err instanceof SinvalRequestError) {
        return jsonResponse(400, { error: 'bad_request', message: err.message }, extraHeaders);
      }
      if (err instanceof SinvalAuthorizationError) {
        return jsonResponse(403, { error: 'forbidden' }, extraHeaders);
      }
      throw err;
    }

    const onAbort = (): void => {
      connection.close();
    };
    if (request.signal.aborted) {
      connection.close();
    } else {
      request.signal.addEventListener('abort', onAbort, { once: true });
    }
    void connection.closed.then(() => {
      request.signal.removeEventListener('abort', onAbort);
      closeStream();
    });

    const stream = new ReadableStream<Uint8Array>(
      {
        start(controller) {
          streamController = controller;
          sink.write(`retry: ${retryMs}\n\n`);
          connection.start();
        },
        pull() {
          drain();
        },
        cancel() {
          streamClosed = true;
          connection.close();
        },
      },
      // Keep the runtime's internal queue to 1 chunk so backpressure accumulates in `queuedBytes`
      // where SinvalHub can observe and enforce `highWaterBytes`.
      { highWaterMark: 1 },
    );

    return new Response(stream, {
      status: 200,
      headers: mergeHeaders(extraHeaders, SSE_HEADERS),
    });
  };
}
