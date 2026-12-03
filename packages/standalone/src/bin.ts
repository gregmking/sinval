#!/usr/bin/env node
// sinval-standalone [--config sinval.json]: run the relay, the hub and the SSE route.
// Configuration comes from the file and from SINVAL_* environment variables (which win).
import { parseArgs } from 'node:util';
import { StandaloneConfigError, loadConfig } from './config.js';
import { startStandalone } from './service.js';

const { values } = parseArgs({
  options: { config: { type: 'string', short: 'c' }, help: { type: 'boolean', short: 'h' } },
});
if (values.help === true) {
  console.log(
    'Usage: sinval-standalone [--config <file.json>]\n' +
      'Configuration: see https://github.com/gregmking/sinval/tree/main/packages/standalone#configuration',
  );
  process.exit(0);
}

try {
  const config = loadConfig(values.config);
  const service = await startStandalone(config);
  let stopping = false;
  const shutdown = (signal: string) => {
    if (stopping) return;
    stopping = true;
    service.server.log.info({ signal }, 'shutting down');
    setTimeout(() => {
      service.server.log.error('graceful shutdown timed out');
      process.exit(1);
    }, config.shutdownTimeoutMs).unref();
    service.stop().then(
      () => process.exit(0),
      (err: unknown) => {
        service.server.log.error({ err }, 'shutdown failed');
        process.exit(1);
      },
    );
  };
  process.on('SIGTERM', () => {
    shutdown('SIGTERM');
  });
  process.on('SIGINT', () => {
    shutdown('SIGINT');
  });
} catch (err) {
  console.error(err instanceof StandaloneConfigError ? `Configuration: ${err.message}` : err);
  process.exit(1);
}
