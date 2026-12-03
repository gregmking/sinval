# sinval from Django or Go

The same small API twice, in [Django REST Framework](django/) and in [Go with pgx](go/), with
[`@sinvaljs/standalone`](../../packages/standalone) serving the hint stream. Neither backend runs
any JavaScript: they write hints with SQL in their own transactions
([Emitting hints from SQL](https://gregmking.github.io/sinval/guides/emitting-from-sql/)), and the browser uses the same client code as the
[quick start](../quickstart/client.tsx).

```
browser ──── /projects/…, /tasks/… ───▶ Django or Go ──┐
   │                                        ▲          │ UPDATE tasks …;
   │                                        │ whoami   │ SELECT sinval_emit_hint(…)
   └──── /sinval/events?scope=… ──▶ sinval-standalone ◀┴─ PostgreSQL
```

| Endpoint                                    | What it does                                                                   |
| :------------------------------------------ | :----------------------------------------------------------------------------- |
| `GET /projects/{id}/tasks`                  | Lists a project's tasks, with `X-Sinval-Epoch` from `sinval_epoch()`.          |
| `POST /tasks/{id}/done`                     | Updates a task and calls `sinval_emit_hint` in the same transaction.           |
| `POST /projects/{id}/members/{user}/remove` | Deletes a membership and calls `sinval_emit_revocation`.                       |
| `GET /whoami`                               | Forward auth for the standalone service: `{"tenantId", "principalId"}` or 401. |

The standalone service asks `/whoami` who is connecting, then asks the database which scopes
they may see, through `sinval_allowed_scopes` in [schema.sql](schema.sql). Removing a member
ends their open stream within a relay tick, and they can't reconnect.

The examples identify users by an `x-demo-user` header, so they can be run with `curl`. A real
app uses its own session or token in the authentication class (Django) or `currentUser` (Go),
and `/whoami` answers from the same thing.

## Run it

You need PostgreSQL 14 or later, Node.js 22, and Python 3.10+ or Go 1.25+.

```bash
export DATABASE_URL=postgres://localhost/sinval_example
npx -p @sinvaljs/pg -p pg sinval schema ensure   # the outbox and the SQL functions
psql "$DATABASE_URL" -f schema.sql               # the example's tables and authorization

# One of:
(cd django && pip install -r requirements.txt && python manage.py runserver 127.0.0.1:8000)
(cd go && go run .)

# The hint service, asking the app who is connecting:
SINVAL_DATABASE_URL=$DATABASE_URL SINVAL_AUTH_MODE=forward \
  SINVAL_FORWARD_AUTH_URL=http://127.0.0.1:8000/whoami SINVAL_FORWARD_AUTH_HEADERS=x-demo-user \
  SINVAL_WAKEUP=notify npx @sinvaljs/standalone
```

Then, in another terminal:

```bash
node e2e.mjs
```

It lists alice's tasks, opens her hint stream, checks that bob is refused, marks a task done and
waits for the `task.changed` hint, then removes alice from the project and checks that her stream
is revoked and she can't reconnect. CI runs it against both backends.

## In the browser

Serve the app and the hint service from one origin (a reverse proxy routing `/sinval/` to the
standalone service), and [the quick start's client](../quickstart/client.tsx) works unchanged:
it fetches `/projects/{id}/tasks`, reads `X-Sinval-Epoch`, and subscribes to
`/sinval/events`. On separate origins, set `SINVAL_ALLOWED_ORIGINS` on the service and point
`SinvalEventSource`'s `url` at it.

## Why REPEATABLE READ

`sinval_epoch()` describes the data a transaction read and wrote only when one snapshot covers
the whole transaction, so the read and write endpoints run in `REPEATABLE READ`. Under the
default `READ COMMITTED` it returns `NULL` and the response is sent without an epoch: still
correct, just not protected against an older response overwriting a newer one (ADR-005).
