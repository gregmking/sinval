import { parseSseFrame, type SinvalSseFrame } from '@sinvaljs/core';

export interface SseClientOptions {
  readonly headers?: Record<string, string>;
  readonly lastEventId?: string | null;
}

/**
 * Minimal streaming SSE client for the verification suite: records every parsed frame, tracks
 * the last received `id` exactly as a browser would (`Last-Event-ID`), and can drop the
 * connection at any moment.
 */
export class SseTestClient {
  readonly frames: SinvalSseFrame[] = [];
  /** `performance.now()` when each frame in `frames` was parsed (for latency benchmarks). */
  readonly receivedAt: number[] = [];
  lastEventId: string | null;
  status = 0;
  /** Resolves when the stream ends (server close, abort, or error). */
  readonly ended: Promise<void>;
  private readonly controller = new AbortController();
  private resolveEnded!: () => void;
  private endedFlag = false;

  private constructor(lastEventId: string | null) {
    this.lastEventId = lastEventId;
    this.ended = new Promise((resolve) => {
      this.resolveEnded = resolve;
    });
  }

  static async open(url: string, options: SseClientOptions = {}): Promise<SseTestClient> {
    const client = new SseTestClient(options.lastEventId ?? null);
    const headers: Record<string, string> = { accept: 'text/event-stream', ...options.headers };
    if (client.lastEventId !== null) {
      headers['last-event-id'] = client.lastEventId;
    }
    let res: Response;
    try {
      res = await fetch(url, { headers, signal: client.controller.signal });
    } catch (err) {
      client.finish();
      throw err;
    }
    client.status = res.status;
    if (res.status !== 200 || res.body === null) {
      await res.body?.cancel();
      client.finish();
      return client;
    }
    void client.read(res.body);
    return client;
  }

  get isOpen(): boolean {
    return !this.endedFlag;
  }

  /** Entity ids of every hint frame received, in order. */
  get hintIds(): string[] {
    return this.frames.flatMap((f) =>
      f.kind === 'hint' && f.hint.entityId !== null ? [f.hint.entityId] : [],
    );
  }

  framesOf<K extends SinvalSseFrame['kind']>(kind: K): Extract<SinvalSseFrame, { kind: K }>[] {
    return this.frames.filter((f): f is Extract<SinvalSseFrame, { kind: K }> => f.kind === kind);
  }

  /** Drop the connection, like a network failure or closed tab. */
  async disconnect(): Promise<void> {
    this.controller.abort();
    await this.ended;
  }

  async waitFor(predicate: () => boolean, timeoutMs = 5000, what = 'condition'): Promise<void> {
    const deadline = Date.now() + timeoutMs;
    while (!predicate()) {
      if (Date.now() > deadline) {
        throw new Error(`Timed out after ${timeoutMs}ms waiting for ${what}.`);
      }
      await new Promise((r) => setTimeout(r, 10));
    }
  }

  private async read(body: ReadableStream<Uint8Array>): Promise<void> {
    const reader = body.getReader();
    const decoder = new TextDecoder();
    let buffer = '';
    try {
      for (;;) {
        const { done, value } = await reader.read();
        if (done) {
          break;
        }
        buffer += decoder.decode(value, { stream: true });
        let idx: number;
        while ((idx = buffer.indexOf('\n\n')) !== -1) {
          const block = buffer.slice(0, idx);
          buffer = buffer.slice(idx + 2);
          const frame = parseSseFrame(block);
          if (frame === null) {
            continue;
          }
          this.frames.push(frame);
          this.receivedAt.push(performance.now());
          if (frame.id !== undefined) {
            this.lastEventId = frame.id;
          }
        }
      }
    } catch {
      // Aborted or reset: same as a dropped connection.
    } finally {
      this.finish();
    }
  }

  private finish(): void {
    if (!this.endedFlag) {
      this.endedFlag = true;
      this.resolveEnded();
    }
  }
}
