import crypto from 'node:crypto';
import fs from 'node:fs/promises';
import net from 'node:net';
import os from 'node:os';
import path from 'node:path';
import { Client, Pool } from 'pg';

export interface TestPostgresHarness {
  readonly connectionString: string;
  readonly pool: Pool;
  createSessionClient(): Promise<Client>;
  createIsolatedSchema(): Promise<string>;
  stop(): Promise<void>;
}

async function getFreePort(): Promise<number> {
  return new Promise((resolve, reject) => {
    const srv = net.createServer();
    srv.unref();
    srv.on('error', reject);
    srv.listen(0, '127.0.0.1', () => {
      const addr = srv.address();
      if (!addr || typeof addr === 'string') {
        srv.close();
        reject(new Error('Failed to obtain ephemeral TCP port.'));
        return;
      }
      const { port } = addr;
      srv.close(() => {
        resolve(port);
      });
    });
  });
}

/**
 * Boot a real multi-connection PostgreSQL instance for integration verification.
 *
 * Uses `SINVAL_TEST_DATABASE_URL` when provided (e.g. Docker Compose or GitHub
 * Actions Postgres 17 service); otherwise starts a local ephemeral PostgreSQL
 * server via `embedded-postgres`.
 */
export async function startTestPostgres(): Promise<TestPostgresHarness> {
  const externalUrl = process.env.SINVAL_TEST_DATABASE_URL?.trim();
  const createdSchemas: string[] = [];

  if (externalUrl) {
    const pool = new Pool({ connectionString: externalUrl, max: 60 });
    return {
      connectionString: externalUrl,
      pool,
      async createSessionClient() {
        const client = new Client({ connectionString: externalUrl });
        await client.connect();
        return client;
      },
      async createIsolatedSchema() {
        const schema = `sinval_test_${crypto.randomBytes(4).toString('hex')}`;
        await pool.query(`CREATE SCHEMA "${schema}"`);
        createdSchemas.push(schema);
        return schema;
      },
      async stop() {
        for (const schema of createdSchemas) {
          await pool.query(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`);
        }
        await pool.end();
      },
    };
  }

  if (process.platform === 'win32' && process.arch === 'arm64') {
    throw new Error(
      'SINVAL_TEST_DATABASE_URL is not set, and embedded-postgres does not ship native win32/arm64 binaries. Start PostgreSQL (e.g. `docker compose up -d postgres`) and set SINVAL_TEST_DATABASE_URL=postgres://sinval:sinval_dev_password@127.0.0.1:5432/sinval.',
    );
  }

  const { default: EmbeddedPostgres } = await import('embedded-postgres');
  const port = await getFreePort();
  const dataDir = path.join(os.tmpdir(), `sinval-epg-${crypto.randomBytes(6).toString('hex')}`);
  const pg = new EmbeddedPostgres({
    databaseDir: dataDir,
    user: 'postgres',
    password: 'sinval_test_password',
    port,
    persistent: false,
    onLog: () => undefined,
    onError: () => undefined,
  });

  await pg.initialise();
  await pg.start();
  await pg.createDatabase('sinval_test');

  const connectionString = `postgres://postgres:sinval_test_password@127.0.0.1:${port}/sinval_test`;
  const pool = new Pool({ connectionString, max: 60 });

  return {
    connectionString,
    pool,
    async createSessionClient() {
      const client = new Client({ connectionString });
      await client.connect();
      return client;
    },
    async createIsolatedSchema() {
      const schema = `sinval_test_${crypto.randomBytes(4).toString('hex')}`;
      await pool.query(`CREATE SCHEMA "${schema}"`);
      createdSchemas.push(schema);
      return schema;
    },
    async stop() {
      await pool.end();
      await pg.stop();
      await fs.rm(dataDir, { recursive: true, force: true });
    },
  };
}
