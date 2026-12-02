import { execFile, spawn } from 'node:child_process';
import crypto from 'node:crypto';
import fs from 'node:fs/promises';
import net from 'node:net';
import os from 'node:os';
import path from 'node:path';
import { promisify } from 'node:util';
import { Client, Pool } from 'pg';

const execFileAsync = promisify(execFile);

function runIgnoringOutput(command: string, args: readonly string[]): Promise<void> {
  return new Promise((resolve, reject) => {
    const child = spawn(command, args, { stdio: 'ignore', windowsHide: true });
    child.once('error', reject);
    child.once('exit', (code) => {
      if (code === 0) {
        resolve();
      } else {
        reject(new Error(`${path.basename(command)} exited with code ${code}`));
      }
    });
  });
}

export interface TestPostgresHarness {
  readonly connectionString: string;
  readonly pool: Pool;
  createSessionClient(): Promise<Client>;
  createIsolatedSchema(): Promise<string>;
  stop(): Promise<void>;
}

interface ServerHandle {
  readonly connectionString: string;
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
 * `embedded-postgres` resolves its native package from `os.arch()` and has no win32/arm64 build.
 * Windows on ARM runs x64 binaries under emulation, so start the x64 build's `initdb`/`pg_ctl`
 * directly (pnpm installs it via `supportedArchitectures` in pnpm-workspace.yaml).
 */
async function startWindowsX64Emulated(): Promise<ServerHandle> {
  const binaries = (await import('@embedded-postgres/windows-x64')) as {
    initdb: string;
    pg_ctl: string;
  };
  const port = await getFreePort();
  const password = crypto.randomBytes(12).toString('hex');
  const dataDir = path.join(os.tmpdir(), `sinval-pg-${crypto.randomBytes(6).toString('hex')}`);
  const pwFile = `${dataDir}.pw`;
  await fs.writeFile(pwFile, password);
  try {
    await execFileAsync(binaries.initdb, [
      '-D',
      dataDir,
      '-U',
      'postgres',
      `--pwfile=${pwFile}`,
      '-A',
      'scram-sha-256',
      '-E',
      'UTF8',
    ]);
  } finally {
    await fs.rm(pwFile, { force: true });
  }
  // Not execFile: the postmaster inherits pg_ctl's stdio handles on Windows, so piped output
  // never closes and execFile would wait forever. Ignore stdio and wait for pg_ctl's own exit.
  await runIgnoringOutput(binaries.pg_ctl, [
    '-D',
    dataDir,
    '-o',
    `-p ${port} -c max_connections=200`,
    '-l',
    path.join(dataDir, 'server.log'),
    '-w',
    'start',
  ]);
  return {
    connectionString: `postgres://postgres:${password}@127.0.0.1:${port}/postgres`,
    async stop() {
      await execFileAsync(binaries.pg_ctl, ['-D', dataDir, '-m', 'fast', '-w', 'stop']);
      await fs.rm(dataDir, { recursive: true, force: true });
    },
  };
}

async function startEmbedded(): Promise<ServerHandle> {
  const { default: EmbeddedPostgres } = await import('embedded-postgres');
  const port = await getFreePort();
  const password = crypto.randomBytes(12).toString('hex');
  const dataDir = path.join(os.tmpdir(), `sinval-epg-${crypto.randomBytes(6).toString('hex')}`);
  const pg = new EmbeddedPostgres({
    databaseDir: dataDir,
    user: 'postgres',
    password,
    port,
    persistent: false,
    postgresFlags: ['-c', 'max_connections=200'],
    onLog: () => undefined,
    onError: () => undefined,
  });
  await pg.initialise();
  await pg.start();
  return {
    connectionString: `postgres://postgres:${password}@127.0.0.1:${port}/postgres`,
    async stop() {
      await pg.stop();
      await fs.rm(dataDir, { recursive: true, force: true });
    },
  };
}

/**
 * Boot a real multi-connection PostgreSQL instance for integration verification.
 *
 * Uses `SINVAL_TEST_DATABASE_URL` when provided (Docker Compose, CI service containers);
 * otherwise starts a throwaway local server from the `embedded-postgres` binaries.
 */
export async function startTestPostgres(): Promise<TestPostgresHarness> {
  const externalUrl = process.env.SINVAL_TEST_DATABASE_URL?.trim();
  const server: ServerHandle | null = externalUrl
    ? null
    : process.platform === 'win32' && process.arch === 'arm64'
      ? await startWindowsX64Emulated()
      : await startEmbedded();
  const connectionString = externalUrl ?? server!.connectionString;

  const pool = new Pool({ connectionString, max: 60 });
  // Terminated backends (relay chaos tests) must not crash the test process.
  pool.on('error', () => undefined);
  const createdSchemas: string[] = [];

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
      for (const schema of createdSchemas) {
        await pool.query(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`);
      }
      await pool.end();
      await server?.stop();
    },
  };
}
