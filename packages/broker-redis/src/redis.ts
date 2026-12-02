/**
 * The one method sinval needs from a Redis or Valkey client: send a command, get its reply.
 * An `ioredis` (or `iovalkey`) client satisfies it as is. For `node-redis`, wrap it:
 * `{ call: (cmd, ...args) => client.sendCommand([cmd, ...args.map(String)]) }`.
 */
export interface SinvalRedisClient {
  call(command: string, ...args: (string | number)[]): Promise<unknown>;
}

/** A subscriber's own connection: `XREAD BLOCK` holds it, so it must not be shared. */
export interface SinvalRedisBlockingClient extends SinvalRedisClient {
  /** Called by `stop()` to interrupt a blocked read. `ioredis`' `disconnect()` fits. */
  disconnect?(): void;
}

export const DEFAULT_STREAM_KEY = 'sinval:ticks';

export interface StreamEntry {
  readonly id: string;
  readonly fields: readonly unknown[];
}

/** Parse an `XREAD`/`XRANGE` entry list: `[[id, [field, value, ...]], ...]`. */
export function parseEntries(raw: unknown): StreamEntry[] {
  if (!Array.isArray(raw)) {
    throw new Error('Unexpected stream reply from Redis.');
  }
  return (raw as unknown[]).map((entry) => {
    if (!Array.isArray(entry) || typeof entry[0] !== 'string' || !Array.isArray(entry[1])) {
      throw new Error('Unexpected stream entry from Redis.');
    }
    return { id: entry[0], fields: entry[1] as unknown[] };
  });
}

/** Parse an `XREAD` reply for one stream: null (timeout) or `[[key, entries]]`. */
export function parseXread(raw: unknown): StreamEntry[] {
  if (raw === null) {
    return [];
  }
  if (!Array.isArray(raw) || raw.length === 0) {
    throw new Error('Unexpected XREAD reply from Redis.');
  }
  const first: unknown = raw[0];
  if (!Array.isArray(first) || first.length !== 2) {
    throw new Error('Unexpected XREAD reply from Redis.');
  }
  return parseEntries(first[1]);
}

/** Milliseconds part of a stream id (`<ms>-<seq>`): when the entry was added. */
export function streamIdTime(id: string): number {
  const dash = id.indexOf('-');
  return Number(dash === -1 ? id : id.slice(0, dash));
}
