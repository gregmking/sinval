import { setSinvalEpoch, sinvalFastify } from '@sinvaljs/fastify';
import {
  SinvalPgRelay,
  emitHint,
  ensureSinvalSchema,
  readSinvalEpoch,
  withTenantTransaction,
} from '@sinvaljs/pg';
import { SinvalHub, type SinvalPrincipal } from '@sinvaljs/server';
import Fastify, { type FastifyRequest } from 'fastify';
import pg from 'pg';
import { contract } from './contract.js';

const connectionString = process.env.DATABASE_URL;
const pool = new pg.Pool({ connectionString });

// 1. Create the outbox table and its first partitions (idempotent; run it at deploy time).
await ensureSinvalSchema(pool);

// 2. The hub holds the open SSE connections. It asks you which scopes a user may subscribe to,
//    reading permissions from the database.
const hub = new SinvalHub({
  executor: pool,
  authorizeScopes: async (principal, requested) => {
    const { rows } = await pool.query<{ project_id: string }>(
      'SELECT project_id FROM project_members WHERE tenant_id = $1 AND user_id = $2',
      [principal.tenantId, principal.principalId],
    );
    const allowed = new Set(
      rows.map((row) => contract.encodeScope('project', { projectId: row.project_id })),
    );
    return requested.filter((key) => allowed.has(key));
  },
});

// 3. The relay reads committed hints from the outbox and hands each tick to the hub. It needs its
//    own session-mode connection (not one behind a transaction-pooling PgBouncer).
const relay = new SinvalPgRelay({
  connect: async () => {
    const client = new pg.Client({ connectionString });
    await client.connect();
    return client;
  },
  onTick: (tick) => {
    hub.onTick(tick);
  },
});
await relay.start();

// Your existing authentication. Never take the tenant from an unverified client value.
function authenticate(request: FastifyRequest): SinvalPrincipal | null {
  const user = request.headers['x-demo-user'];
  return typeof user === 'string' ? { tenantId: 'demo', principalId: user } : null;
}

const app = Fastify();

// 4. The SSE endpoint: GET /sinval/events?scope=<scope key>&scope=...
await app.register(sinvalFastify, { hub, getPrincipal: authenticate });

// 5. Writes emit a hint in the same transaction, so a hint exists exactly when the write commits.
app.post<{ Params: { projectId: string }; Body: { title: string } }>(
  '/projects/:projectId/tasks',
  async (request, reply) => {
    const user = authenticate(request);
    if (user === null) {
      return reply.code(401).send();
    }
    const { projectId } = request.params;
    return withTenantTransaction(pool, user.tenantId, async (tx) => {
      const { rows } = await tx.query<{ id: string }>(
        'INSERT INTO tasks (tenant_id, project_id, title) VALUES ($1, $2, $3) RETURNING id',
        [user.tenantId, projectId, request.body.title],
      );
      const id = rows[0]!.id;
      await emitHint(tx, contract, 'task.changed', {
        tenantId: user.tenantId,
        scope: { projectId },
        entityId: id,
      });
      return { id };
    });
  },
);

// 6. Reads stay ordinary HTTP. Under REPEATABLE READ the response can carry its snapshot as
//    X-Sinval-Epoch, which lets the client drop a response older than what it already shows.
app.get<{ Params: { projectId: string } }>('/projects/:projectId/tasks', async (request, reply) => {
  const user = authenticate(request);
  if (user === null) {
    return reply.code(401).send();
  }
  const client = await pool.connect();
  try {
    await client.query('BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY');
    const { rows } = await client.query(
      'SELECT id, title, done FROM tasks WHERE tenant_id = $1 AND project_id = $2 ORDER BY title',
      [user.tenantId, request.params.projectId],
    );
    const { epoch } = await readSinvalEpoch(client);
    await client.query('COMMIT');
    return setSinvalEpoch(reply, epoch).send(rows);
  } catch (err) {
    await client.query('ROLLBACK');
    throw err;
  } finally {
    client.release();
  }
});

await app.listen({ port: 3000 });

process.once('SIGTERM', () => {
  void (async () => {
    await app.close();
    await relay.stop();
    hub.close();
    await pool.end();
  })();
});
