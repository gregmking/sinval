import type { SinvalSubscriberEvent } from '@sinvaljs/broker-redis';
import type { SinvalRelayEvent, SinvalTick } from '@sinvaljs/pg';
import type { SinvalHubEvent } from '@sinvaljs/server';

type Labels = Readonly<Record<string, string>>;

interface Series {
  readonly help: string;
  readonly type: 'counter' | 'gauge';
  readonly values: Map<string, number>;
}

function labelKey(labels: Labels): string {
  const keys = Object.keys(labels).sort();
  return keys.length === 0
    ? ''
    : `{${keys.map((k) => `${k}="${labels[k]!.replace(/[\\"\n]/g, (c) => (c === '\n' ? '\\n' : `\\${c}`))}"`).join(',')}}`;
}

/** A small Prometheus registry: counters and gauges in the text exposition format. */
export class StandaloneMetrics {
  private readonly series = new Map<string, Series>();
  /** Gauges computed when scraped. */
  private readonly collectors: (() => Promise<void> | void)[] = [];

  private get(name: string, type: Series['type'], help: string): Series {
    let s = this.series.get(name);
    if (s === undefined) {
      s = { help, type, values: new Map() };
      this.series.set(name, s);
    }
    return s;
  }

  inc(name: string, help: string, labels: Labels = {}, by = 1): void {
    const s = this.get(name, 'counter', help);
    const key = labelKey(labels);
    s.values.set(key, (s.values.get(key) ?? 0) + by);
  }

  set(name: string, help: string, value: number, labels: Labels = {}): void {
    this.get(name, 'gauge', help).values.set(labelKey(labels), value);
  }

  /** Declare a series so it is exported as 0 before its first event. */
  declare(name: string, type: Series['type'], help: string): void {
    const s = this.get(name, type, help);
    if (s.values.size === 0) s.values.set('', 0);
  }

  collectOnScrape(fn: () => Promise<void> | void): void {
    this.collectors.push(fn);
  }

  async render(): Promise<string> {
    for (const fn of this.collectors) await fn();
    const lines: string[] = [];
    for (const [name, s] of this.series) {
      lines.push(`# HELP ${name} ${s.help}`, `# TYPE ${name} ${s.type}`);
      for (const [labels, value] of s.values) lines.push(`${name}${labels} ${value}`);
    }
    return lines.join('\n') + '\n';
  }

  // The service's own series. Named here so the names are in one place.

  onHubEvent(event: SinvalHubEvent, openConnections: number): void {
    this.set('sinval_connections', 'Open SSE connections on this instance.', openConnections);
    switch (event.type) {
      case 'connected':
        this.inc('sinval_connections_opened_total', 'SSE connections opened.', {
          resumed: String(event.resumed),
        });
        break;
      case 'closed':
        this.inc('sinval_connections_closed_total', 'SSE connections closed, by reason.', {
          reason: event.reason,
        });
        break;
      case 'replayed':
        this.inc('sinval_replays_total', 'Replays from Last-Event-ID, by outcome.', {
          outcome: event.outcome,
        });
        break;
      case 'resync_sent':
        this.inc('sinval_resyncs_total', 'resync_required frames sent.', {
          reason: event.reason,
        });
        break;
      case 'revoked':
        this.inc('sinval_revocations_total', 'Revocations applied to open connections.');
        break;
      case 'error':
        this.inc('sinval_hub_errors_total', 'Errors on individual connections.');
        break;
    }
  }

  onTick(tick: SinvalTick): void {
    this.inc('sinval_ticks_total', 'Tick pages delivered to the hub on this instance, by kind.', {
      kind: tick.kind,
    });
    if (tick.kind !== 'resync_required') {
      this.inc(
        'sinval_hints_total',
        'Outbox rows delivered to the hub on this instance.',
        {},
        tick.rows.length,
      );
    }
  }

  onSubscriberEvent(event: SinvalSubscriberEvent): void {
    if (event.type === 'filled') {
      this.inc('sinval_fanout_fills_total', 'Ranges read from PostgreSQL instead of the stream.', {
        reason: event.reason,
      });
    } else if (event.type === 'redis_error') {
      this.inc('sinval_fanout_redis_errors_total', 'Redis read errors (retried).');
    }
  }

  onRelayEvent(event: SinvalRelayEvent): void {
    this.inc('sinval_relay_events_total', 'Relay operational events, by type.', {
      type: event.type,
    });
    if (event.type === 'headroom') {
      this.set(
        'sinval_partition_runway_txids',
        'Transaction IDs of outbox partition runway left.',
        Number(event.result.runwayTxids),
      );
    }
  }
}
