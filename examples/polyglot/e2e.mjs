// End-to-end check for the polyglot examples, run in CI against a running app (Django or Go) and
// a running @sinvaljs/standalone. No dependencies: Node 22's fetch reads the SSE stream.
//
//   APP_URL=http://127.0.0.1:8000 SINVAL_URL=http://127.0.0.1:8080 node examples/polyglot/e2e.mjs
const APP = process.env.APP_URL ?? 'http://127.0.0.1:8000';
const SINVAL = process.env.SINVAL_URL ?? 'http://127.0.0.1:8080';
const PROJECT = '7c4a2a52-3d8e-4f43-9f0e-8b1a7f1a2b3c';
const SCOPE = `project:projectId=${PROJECT}`;
const TASK = '5d1f6a8e-0000-4000-8000-000000000001';

function assert(cond, message) {
  if (!cond) throw new Error(`FAILED: ${message}`);
  console.log(`ok - ${message}`);
}

/** Open an SSE stream as `user` and collect its frames. */
async function openStream(user) {
  const controller = new AbortController();
  const res = await fetch(`${SINVAL}/sinval/events?scope=${encodeURIComponent(SCOPE)}`, {
    headers: { 'x-demo-user': user },
    signal: controller.signal,
  });
  const frames = [];
  let ended = false;
  if (res.status === 200) {
    void (async () => {
      const decoder = new TextDecoder();
      let buffer = '';
      try {
        for await (const chunk of res.body) {
          buffer += decoder.decode(chunk, { stream: true });
          let i;
          while ((i = buffer.indexOf('\n\n')) >= 0) {
            const block = buffer.slice(0, i);
            buffer = buffer.slice(i + 2);
            const frame = { id: null, event: 'message', data: '' };
            for (const line of block.split('\n')) {
              if (line.startsWith('id:')) frame.id = line.slice(3).trim();
              else if (line.startsWith('event:')) frame.event = line.slice(6).trim();
              else if (line.startsWith('data:')) frame.data += line.slice(5).trim();
            }
            if (frame.id !== null || frame.data !== '') frames.push(frame);
          }
        }
      } catch {
        // aborted
      }
      ended = true;
    })();
  }
  return {
    status: res.status,
    frames,
    get ended() {
      return ended;
    },
    close: () => controller.abort(),
  };
}

async function until(predicate, what, ms = 10_000) {
  const deadline = Date.now() + ms;
  while (!predicate()) {
    if (Date.now() > deadline) throw new Error(`FAILED: timed out waiting for ${what}`);
    await new Promise((r) => setTimeout(r, 50));
  }
}

const app = (path, init = {}) =>
  fetch(`${APP}${path}`, { ...init, headers: { 'x-demo-user': 'alice', ...init.headers } });

const tasks = await (await app(`/projects/${PROJECT}/tasks`)).json();
assert(Array.isArray(tasks) && tasks.length === 2, 'the app lists the project tasks');

const alice = await openStream('alice');
assert(alice.status === 200, 'a member opens a hint stream');
await until(() => alice.frames.some((f) => f.id !== null), 'the first cursor');

const bob = await openStream('bob');
assert(bob.status === 403, 'a non-member is refused (403)');

const done = await app(`/tasks/${TASK}/done`, { method: 'POST' });
assert(done.status === 200, 'the app marks a task done');
await until(
  () => alice.frames.some((f) => f.data.includes('task.changed') && f.data.includes(TASK)),
  'the task.changed hint',
);
const hint = JSON.parse(alice.frames.find((f) => f.data.includes(TASK)).data);
assert(hint.scopeKey === SCOPE, `the hint is for the subscribed scope (${hint.scopeKey})`);

const removed = await app(`/projects/${PROJECT}/members/alice/remove`, { method: 'POST' });
assert(removed.status === 200, 'the app removes alice from the project');
await until(
  () => alice.frames.some((f) => f.event === 'sinval.revoked'),
  'the sinval.revoked frame',
);
await until(() => alice.ended, 'the stream to close');
assert(true, 'the revocation closes her stream');

const again = await openStream('alice');
assert(again.status === 403, 'reconnecting after the revocation is refused');

alice.close();
console.log('All checks passed.');
