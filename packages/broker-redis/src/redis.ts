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

/**
 * Parse an `XREAD` reply for one stream. Clients shape it differently depending on protocol:
 *
 * - RESP2: `[[key, entries]]`.
 * - RESP3 (a map), flattened by `ioredis`' default `replyMapping: 'legacy'`: `[key, entries]`.
 * - RESP3 as a plain object (`ioredis` `replyMapping: 'resp3'`): `{ [key]: entries }`.
 * - RESP3 as a `Map` (`node-redis`): `Map { key => entries }`.
 *
 * `null` (or an empty map) means the read timed out.
 */
export function parseXread(raw: unknown): StreamEntry[] {
  if (raw === null || raw === undefined) {
    return [];
  }
  if (raw instanceof Map) {
    if (raw.size === 0) return [];
    if (raw.size === 1) return parseEntries([...raw.values()][0]);
  } else if (Array.isArray(raw)) {
    const items = raw as unknown[];
    if (items.length === 1 && Array.isArray(items[0]) && items[0].length === 2) {
      return parseEntries((items[0] as unknown[])[1]);
    }
    if (items.length === 2 && typeof items[0] === 'string') {
      return parseEntries(items[1]);
    }
    if (items.length === 0) return [];
  } else if (typeof raw === 'object') {
    const values = Object.values(raw);
    if (values.length === 0) return [];
    if (values.length === 1) return parseEntries(values[0]);
  }
  throw new Error('Unexpected XREAD reply from Redis.');
}

/** Milliseconds part of a stream id (`<ms>-<seq>`): when the entry was added. */
export function streamIdTime(id: string): number {
  const dash = id.indexOf('-');
  return Number(dash === -1 ? id : id.slice(0, dash));
}
