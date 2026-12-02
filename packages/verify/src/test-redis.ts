import net from 'node:net';

/**
 * Redis for the verification suite: `SINVAL_TEST_REDIS_URL` (CI runs Redis 7 and Valkey 8) or,
 * without it, an in-process stand-in that speaks enough of the Redis protocol for sinval
 * (streams, consumer groups for the negative control). Every test talks to it through real
 * `ioredis` connections over TCP either way.
 */
export interface TestRedis {
  readonly host: string;
  readonly port: number;
  /** 'external' when SINVAL_TEST_REDIS_URL is set. */
  readonly kind: 'external' | 'stand-in';
  stop(): Promise<void>;
}

export async function startTestRedis(): Promise<TestRedis> {
  const external = process.env.SINVAL_TEST_REDIS_URL?.trim();
  if (external) {
    const url = new URL(external);
    return {
      host: url.hostname,
      port: Number(url.port || 6379),
      kind: 'external',
      stop: () => Promise.resolve(),
    };
  }
  const server = new StandInRedis();
  const port = await server.listen();
  return { host: '127.0.0.1', port, kind: 'stand-in', stop: () => server.close() };
}

/**
 * TCP proxy in front of Redis, so tests can sever or stall one pod's connection the same way
 * against the stand-in and a real server.
 */
export class TcpProxy {
  private readonly server: net.Server;
  private readonly pairs = new Set<{ client: net.Socket; upstream: net.Socket }>();
  private paused = false;
  port = 0;

  constructor(
    private readonly targetHost: string,
    private readonly targetPort: number,
  ) {
    this.server = net.createServer((client) => {
      const upstream = net.connect(this.targetPort, this.targetHost);
      const pair = { client, upstream };
      this.pairs.add(pair);
      client.pipe(upstream);
      upstream.pipe(client);
      if (this.paused) upstream.pause();
      const drop = () => {
        this.pairs.delete(pair);
        client.destroy();
        upstream.destroy();
      };
      client.on('error', drop).on('close', drop);
      upstream.on('error', drop).on('close', drop);
    });
  }

  async listen(): Promise<number> {
    await new Promise<void>((resolve) => this.server.listen(0, '127.0.0.1', resolve));
    this.port = (this.server.address() as net.AddressInfo).port;
    return this.port;
  }

  /** Stop passing Redis replies on (the pod stalls); requests still go through. */
  pause(): void {
    this.paused = true;
    for (const p of this.pairs) p.upstream.pause();
  }

  resume(): void {
    this.paused = false;
    for (const p of this.pairs) p.upstream.resume();
  }

  /** Cut every connection, like a network failure. Clients reconnect through the proxy. */
  sever(): void {
    for (const p of [...this.pairs]) {
      p.client.destroy();
      p.upstream.destroy();
    }
  }

  async close(): Promise<void> {
    this.sever();
    await new Promise<void>((resolve) =>
      this.server.close(() => {
        resolve();
      }),
    );
  }
}

// ---------------------------------------------------------------------------------------------
// The stand-in: RESP2 over TCP, streams only.

type Id = readonly [bigint, bigint];
interface Entry {
  readonly id: Id;
  readonly fields: readonly string[];
}
interface Stream {
  entries: Entry[];
  lastId: Id;
  groups: Map<string, Id>;
}
interface Waiter {
  readonly socket: net.Socket;
  readonly key: string;
  readonly retry: () => boolean;
  readonly timer: ReturnType<typeof setTimeout> | null;
}

const cmp = (a: Id, b: Id) =>
  a[0] !== b[0] ? (a[0] < b[0] ? -1 : 1) : a[1] < b[1] ? -1 : a[1] > b[1] ? 1 : 0;
const fmtId = (id: Id) => `${id[0]}-${id[1]}`;
function parseId(raw: string): Id {
  const [ms, seq] = raw.split('-');
  return [BigInt(ms!), BigInt(seq ?? '0')];
}

class RespError extends Error {}

/** Redis' and Valkey's default `stream-node-max-entries`. */
const STREAM_NODE_ENTRIES = 100;

function encode(value: unknown, resp3 = false): string {
  if (value === null) return resp3 ? '_\r\n' : '*-1\r\n';
  if (value instanceof RespError) return `-${value.message}\r\n`;
  if (typeof value === 'number') return `:${value}\r\n`;
  if (value instanceof Map) {
    const body = [...value.entries()]
      .map(([k, v]) => `${encode(k, resp3)}${encode(v, resp3)}`)
      .join('');
    return resp3 ? `%${value.size}\r\n${body}` : `*${value.size * 2}\r\n${body}`;
  }
  if (typeof value === 'object' && 'simple' in value) {
    return `+${(value as { simple: string }).simple}\r\n`;
  }
  if (typeof value === 'string') return `$${Buffer.byteLength(value)}\r\n${value}\r\n`;
  if (Array.isArray(value))
    return `*${value.length}\r\n${value.map((v) => encode(v, resp3)).join('')}`;
  throw new Error(`cannot encode a ${typeof value}`);
}
const OK = { simple: 'OK' };

class StandInRedis {
  private readonly streams = new Map<string, Stream>();
  private readonly waiters = new Set<Waiter>();
  private readonly sockets = new Set<net.Socket>();
  private readonly resp3Sockets = new WeakSet<net.Socket>();
  private readonly server = net.createServer((socket) => {
    this.accept(socket);
  });

  async listen(): Promise<number> {
    await new Promise<void>((resolve) => this.server.listen(0, '127.0.0.1', resolve));
    return (this.server.address() as net.AddressInfo).port;
  }

  async close(): Promise<void> {
    for (const s of this.sockets) s.destroy();
    await new Promise<void>((resolve) =>
      this.server.close(() => {
        resolve();
      }),
    );
  }

  private accept(socket: net.Socket): void {
    this.sockets.add(socket);
    let buffer = Buffer.alloc(0);
    socket.on('data', (chunk) => {
      buffer = Buffer.concat([buffer, chunk]);
      for (;;) {
        const parsed = parseCommand(buffer);
        if (parsed === null) break;
        buffer = buffer.subarray(parsed.consumed);
        this.run(socket, parsed.args);
      }
    });
    const gone = () => {
      this.sockets.delete(socket);
      for (const w of this.waiters) {
        if (w.socket === socket) {
          if (w.timer) clearTimeout(w.timer);
          this.waiters.delete(w);
        }
      }
    };
    socket.on('close', gone).on('error', gone);
  }

  private reply(socket: net.Socket, value: unknown): void {
    if (!socket.destroyed) socket.write(encode(value, this.resp3Sockets.has(socket)));
  }

  private stream(key: string, create: boolean): Stream | undefined {
    let s = this.streams.get(key);
    if (s === undefined && create) {
      s = { entries: [], lastId: [0n, 0n], groups: new Map() };
      this.streams.set(key, s);
    }
    return s;
  }

  private run(socket: net.Socket, args: string[]): void {
    const cmd = (args[0] ?? '').toUpperCase();
    try {
      switch (cmd) {
        case 'HELLO': {
          const proto = Number(args[1] ?? '2');
          if (proto === 3) {
            this.resp3Sockets.add(socket);
          } else if (proto === 2) {
            this.resp3Sockets.delete(socket);
          } else {
            this.reply(socket, new RespError('NOPROTO unsupported protocol version'));
            return;
          }
          this.reply(
            socket,
            new Map<string, unknown>([
              ['server', 'stand-in'],
              ['version', '7.2.0'],
              ['proto', proto],
            ]),
          );
          return;
        }
        case 'PING': {
          this.reply(socket, { simple: 'PONG' });
          return;
        }
        case 'INFO': {
          this.reply(socket, '# Server\r\nredis_version:7.2.0\r\nloading:0\r\n');
          return;
        }
        case 'SELECT':
        case 'CLIENT':
        case 'FLUSHALL':
        case 'FLUSHDB':
          if (cmd.startsWith('FLUSH')) this.streams.clear();
          {
            this.reply(socket, OK);
            return;
          }
        case 'QUIT':
          this.reply(socket, OK);
          socket.end();
          return;
        case 'DEL': {
          let n = 0;
          for (const k of args.slice(1)) if (this.streams.delete(k)) n++;
          this.reply(socket, n);
          return;
        }
        case 'XLEN': {
          this.reply(socket, this.stream(args[1]!, false)?.entries.length ?? 0);
          return;
        }
        case 'XADD': {
          this.reply(socket, this.xadd(args));
          return;
        }
        case 'XTRIM': {
          const s = this.stream(args[1]!, false);
          const n = Number(args.at(-1));
          const removed = s ? Math.max(0, s.entries.length - n) : 0;
          if (s && removed > 0) s.entries.splice(0, removed);
          this.reply(socket, removed);
          return;
        }
        case 'XRANGE':
        case 'XREVRANGE': {
          this.reply(socket, this.xrange(args, cmd === 'XREVRANGE'));
          return;
        }
        case 'XGROUP': {
          this.reply(socket, this.xgroup(args));
          return;
        }
        case 'XREAD':
        case 'XREADGROUP': {
          this.xread(socket, args, cmd === 'XREADGROUP');
          return;
        }
        case 'XACK': {
          this.reply(socket, args.length - 3);
          return;
        }
        default: {
          this.reply(socket, new RespError(`ERR unknown command '${args[0]}'`));
          return;
        }
      }
    } catch (err) {
      this.reply(socket, new RespError(`ERR ${(err as Error).message}`));
    }
  }

  private xadd(args: string[]): string {
    const key = args[1]!;
    let i = 2;
    let maxLen: number | null = null;
    let approximate = false;
    if (args[i]?.toUpperCase() === 'MAXLEN') {
      i++;
      if (args[i] === '~' || args[i] === '=') approximate = args[i++] === '~';
      maxLen = Number(args[i++]);
    }
    if (args[i] !== '*') throw new Error('only * ids are supported');
    const fields = args.slice(i + 1);
    const s = this.stream(key, true)!;
    const ms = BigInt(Date.now());
    const id: Id = ms > s.lastId[0] ? [ms, 0n] : [s.lastId[0], s.lastId[1] + 1n];
    s.lastId = id;
    s.entries.push({ id, fields });
    if (maxLen !== null) {
      if (approximate) {
        // Like Redis and Valkey, `~` only removes whole internal nodes, and only while at least
        // `maxLen` entries remain, so a stream can hold far more than `maxLen` and a short one
        // may not be trimmed at all. Real nodes close at `stream-node-max-entries` (100) or
        // `stream-node-max-bytes` (4 KB), whichever comes first; this models the first only.
        // Tests that need entries gone must trim exactly (`XTRIM ... MAXLEN n`).
        while (s.entries.length - STREAM_NODE_ENTRIES >= maxLen) {
          s.entries.splice(0, STREAM_NODE_ENTRIES);
        }
      } else if (s.entries.length > maxLen) {
        s.entries.splice(0, s.entries.length - maxLen);
      }
    }
    for (const w of [...this.waiters]) {
      if (w.key === key && w.retry()) {
        if (w.timer) clearTimeout(w.timer);
        this.waiters.delete(w);
      }
    }
    return fmtId(id);
  }

  private xrange(args: string[], reverse: boolean): unknown[] {
    const s = this.stream(args[1]!, false);
    if (!s) return [];
    const countAt = args.findIndex((a) => a.toUpperCase() === 'COUNT');
    const count = countAt === -1 ? Infinity : Number(args[countAt + 1]);
    const list = reverse ? [...s.entries].reverse() : s.entries;
    return list.slice(0, count).map((e) => [fmtId(e.id), [...e.fields]]);
  }

  private xgroup(args: string[]): unknown {
    if (args[1]?.toUpperCase() !== 'CREATE') throw new Error('only XGROUP CREATE');
    const s = this.stream(
      args[2]!,
      args.some((a) => a.toUpperCase() === 'MKSTREAM'),
    );
    if (!s) throw new Error('no such key');
    if (s.groups.has(args[3]!))
      return new RespError('BUSYGROUP Consumer Group name already exists');
    s.groups.set(args[3]!, args[4] === '$' ? s.lastId : parseId(args[4]!));
    return OK;
  }

  private xread(socket: net.Socket, args: string[], group: boolean): void {
    const opt = (name: string) => {
      const at = args.findIndex((a) => a.toUpperCase() === name);
      return at === -1 ? null : args[at + 1]!;
    };
    const count = Number(opt('COUNT') ?? Infinity);
    const block = opt('BLOCK');
    const streamsAt = args.findIndex((a) => a.toUpperCase() === 'STREAMS');
    const key = args[streamsAt + 1]!;
    const rawId = args[streamsAt + 2]!;
    const groupName = group ? args[args.findIndex((a) => a.toUpperCase() === 'GROUP') + 1]! : null;
    const s0 = this.stream(key, false);
    const after: Id | null = group
      ? null
      : rawId === '$'
        ? (s0?.lastId ?? [0n, 0n])
        : parseId(rawId);

    const attempt = (): boolean => {
      const s = this.stream(key, false);
      if (!s) return false;
      let from = after;
      if (groupName !== null) {
        const last = s.groups.get(groupName);
        if (last === undefined) {
          this.reply(socket, new RespError('NOGROUP No such key or consumer group'));
          return true;
        }
        from = last;
      }
      const out = s.entries.filter((e) => cmp(e.id, from!) > 0).slice(0, count);
      if (out.length === 0) return false;
      if (groupName !== null) s.groups.set(groupName, out.at(-1)!.id);
      const entries = out.map((e) => [fmtId(e.id), [...e.fields]]);
      this.reply(
        socket,
        this.resp3Sockets.has(socket) ? new Map([[key, entries]]) : [[key, entries]],
      );
      return true;
    };
    if (attempt()) return;
    if (block === null) {
      this.reply(socket, null);
      return;
    }
    const ms = Number(block);
    const waiter: Waiter = {
      socket,
      key,
      retry: attempt,
      timer:
        ms === 0
          ? null
          : setTimeout(() => {
              this.waiters.delete(waiter);
              this.reply(socket, null);
            }, ms),
    };
    this.waiters.add(waiter);
  }
}

/** Parse one RESP array-of-bulk-strings command, or null if incomplete. */
function parseCommand(buf: Buffer): { args: string[]; consumed: number } | null {
  if (buf.length === 0) return null;
  if (buf[0] !== 0x2a /* '*' */) {
    // Inline command (e.g. from redis-cli): one line.
    const end = buf.indexOf('\r\n');
    if (end === -1) return null;
    return { args: buf.subarray(0, end).toString().trim().split(/\s+/), consumed: end + 2 };
  }
  let pos = 0;
  const line = (): string | null => {
    const end = buf.indexOf('\r\n', pos);
    if (end === -1) return null;
    const s = buf.subarray(pos, end).toString();
    pos = end + 2;
    return s;
  };
  const head = line();
  if (head === null) return null;
  const n = Number(head.slice(1));
  const args: string[] = [];
  for (let i = 0; i < n; i++) {
    const len = line();
    if (len === null) return null;
    const size = Number(len.slice(1));
    if (buf.length < pos + size + 2) return null;
    args.push(buf.subarray(pos, pos + size).toString());
    pos += size + 2;
  }
  return { args, consumed: pos };
}
