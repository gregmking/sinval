# ADR-009: Emitting from Any Language, and the Relay and Hub as a Standalone Service

- **Status:** Accepted
- **Date:** 2026-12-03

## Context

Through 0.2, every part of sinval that touches the server is a TypeScript library: `emitHint`
writes the outbox row, and the relay, the hub and the SSE route run inside a Node.js process. A
team whose API is written in Python, Go, Ruby or anything else can't adopt sinval, even though
nothing in the design needs Node.js: the outbox is a PostgreSQL table, the cursor is a PostgreSQL
snapshot, and the browser speaks SSE.

Two things stand in the way:

1. **Emitting.** A hint has to be written in the application's own transaction, from the
   application's own language, and it has to land in exactly the scope the browser subscribed
   to. The scope key is a string the TypeScript contract builds (`encodeScopeKey`); any other
   implementation that disagrees on one character routes hints to a scope nobody listens to, and
   nothing fails: the update silently never arrives.
2. **Serving.** The relay and hub need a process to run in, which needs to know who a connection
   is and which scopes it may see. Today the application answers both in TypeScript.

## Decision

### 1. SQL functions, installed beside the outbox

`ensureSinvalSchema` (and `sinval schema ensure`) installs, in the outbox's schema:

| Function                                                                                                     | Does                                                     |
| :----------------------------------------------------------------------------------------------------------- | :------------------------------------------------------- |
| `sinval_emit_hint(tenant_id, scope_name, params jsonb, event_type, entity_id = NULL, notify_channel = NULL)` | Validates, builds the scope key, inserts the outbox row. |
| `sinval_emit_revocation(tenant_id, principal_id, scope_key, notify_channel = NULL)`                          | The `sinval.revoked` control row, as `emitRevocation`.   |
| `sinval_scope_key(scope_name, params jsonb)`                                                                 | The canonical scope key, as `encodeScopeKey`.            |
| `sinval_hint_on_change(table, tenant_column, scope_name, param_columns jsonb, event_type, ...)`              | Creates a row trigger that emits on every change.        |

The names carry the same `sinval_` prefix as the tables (not a `sinval` schema, as the 0.2 plan
sketched), so they can live in `public` beside application objects without colliding, and the
outbox's configured schema is the only one involved.

`notify_channel` is the SQL form of `emitHint`'s `wakeup: 'notify'`: when given, the function
rings the zero-payload doorbell (ADR-002).

### 2. One canonical scope key, held in place by shared vectors

The canonical form, which every implementation must produce:

- the scope name (`^[a-z][a-zA-Z0-9_-]{0,63}$`);
- if there are parameters, `:` and `name=value` pairs joined by `&`;
- pairs sorted by parameter name in **UTF-16 code unit order** (JavaScript's default sort);
- names and values percent-encoded as `encodeURIComponent` does: UTF-8 bytes, everything except
  `A–Z a–z 0–9 - _ . ! ~ * ' ( )` encoded, uppercase hex;
- values that are strings, `true`/`false`, or integers within ±(2⁵³ − 1) in plain decimal.

Two details make the SQL version more than `string_agg(... ORDER BY key)`:

- **Order.** PostgreSQL's text order depends on the database collation (`en_US` ignores
  punctuation and sorts `a` before `B`), and even `COLLATE "C"`, which is code point order,
  disagrees with UTF-16 for characters above U+FFFF. Keys are sorted by their UTF-16 code units,
  computed by `sinval_utf16_units`.
- **Numbers.** `String(n)` and `jsonb`'s text form differ (`1.50`, `1e21`, `1e-7`). SQL accepts
  only integers in JavaScript's safe range and renders them as JavaScript does (`1.0` becomes
  `1`). Other numbers must be passed as strings; this is a documented difference.

The vectors live in `@sinvaljs/core/conformance/scope-key-vectors.json`, shipped with the
package so implementations in other languages can test against them. CI checks them against
both implementations, plus a property test (300 random parameter objects, arbitrary Unicode,
encoded both ways). Following ADR-008, the vectors are only evidence if wrong encoders fail
them: three mutants of `sinval_scope_key` (unsorted, `COLLATE "C"`, database collation) are
built from its real definition in the test and must each fail at least one vector.

### 3. `emitHint` keeps its own `INSERT`; equivalence is tested

`emitHint` does not call `sinval_emit_hint`. Node apps keep working before the functions are
installed or upgraded, contract validation (including values such as UUIDs) stays in TypeScript
where it is strongest, and no write pays for an extra function call. Instead, CI emits the same
hints through both paths into separate schemas and asserts identical outbox rows, and the I-1
workload (inverted commit order, mid-stream reconnects, both wakeup modes) runs with hints from
each.

### 4. What SQL callers lose, and the contract tables that recover part of it

The TypeScript contract checks event names, the event's scope, whether an entity ID is allowed,
and every parameter value. Without help, SQL can only check the shape (names, lengths, types).

`syncSinvalContract(executor, contract)` (and `sinval contract sync --contract <module>`) writes
the contract's scopes, parameter names and event types to `sinval_contract_scopes` and
`sinval_contract_events`, in one statement. Once the events table has rows, `sinval_emit_hint`
rejects unknown event types, an event used with another scope, an entity ID on an event without
`hasEntityId`, and unknown parameter names. Parameter names are read from Zod (`shape`), Valibot
(`entries`) or a Standard JSON Schema; for other libraries they are left unchecked and the sync
says so. Parameter values stay TypeScript-only.

Response epochs (ADR-005) are recovered fully: `sinval_epoch()` computes the `X-Sinval-Epoch`
value for the calling transaction as `readSinvalEpoch` does, `NULL` under `READ COMMITTED`, and a
property test over held-open and interleaved transactions holds the two to the same output.

### 5. The trigger helper is a convenience with stated costs

`sinval_hint_on_change` creates an `AFTER INSERT OR UPDATE OR DELETE ... FOR EACH ROW` trigger.
It emits for the new row; for a delete, or an update that moves a row to another tenant or
scope, it also emits for the old one; an update that changes nothing emits nothing. A row whose
scope can't be encoded (a `NULL` parameter) fails the write rather than emit a hint that no
client can receive.

Its costs, which the documentation states:

- **One hint per row.** A 10,000-row `UPDATE` emits 10,000 hints. The benchmark measured that
  `UPDATE` at about 0.8 s with the trigger against about 35 ms without it, on a development
  machine. The client coalescer absorbs the burst; the outbox still grows by one row per row.
- **Only what it sees.** `TRUNCATE`, writes to other tables, and changes that matter to a scope
  without touching its rows emit nothing.

The encoding helpers are PL/pgSQL rather than SQL functions, and only the entry points pin
`search_path`: profiling showed that a non-inlined SQL function is planned again in every query
that calls it, and a function-level `SET` costs a few microseconds per call; together they made
`sinval_scope_key` four times slower.

### 6. The standalone service

`@sinvaljs/standalone` runs the relay, the hub and the SSE route as a service (an npm CLI and a
container image), built on `@sinvaljs/fastify`. The application keeps its own API; browsers talk
to the application for data and to sinval for hints.

- **Principal**, configured as one of:
  - **JWT:** a bearer token verified against a JWKS URL, with `tenantId` and `principalId` taken
    from configured claims;
  - **forward auth:** the request's cookies and headers forwarded to an application endpoint,
    which returns `{ tenantId, principalId }` or 401.
- **Scope authorization**, configured as one of:
  - **SQL (default):** a function the application defines, such as
    `app.sinval_allowed_scopes(tenant_id, principal_id, requested text[]) RETURNS text[]`, run on
    a separate, least-privileged role;
  - **webhook:** `{ principal, requested }` POSTed to the application, which returns the allowed
    subset.

**Why the SQL default is safe under ADR-004.** ADR-004 registers a connection before it
authorizes, so a revocation that commits after authorization read committed state is seen as a
live tick, and one that committed before is reflected in what authorization read. That argument
needs authorization to read committed state from the same database as the outbox. A SQL
function in that database does so by construction. A webhook does only if the application reads
its database for every call; one that answers from a cache can approve a scope whose revocation
has already been relayed, and the client then keeps a scope it lost. The revocation-race gate
runs against each mode, with a caching webhook as the negative control that must fail it.

**Image.** `ghcr.io/gregmking/sinval-standalone`, tagged with the exact `@sinvaljs/standalone`
version and its minor line (`0.3.0`, `0.3`), never `latest`; built for `linux/amd64` and
`linux/arm64` in the release workflow from the same commit and run as the npm publish, with a
build-provenance attestation; installing the published tarball rather than building from
source, so the package and the image can't drift.

**Operations.** `/health`; Prometheus metrics (connections, ticks, lag behind commit, evictions,
resyncs); graceful shutdown that ends SSE streams before closing the server; a read-only mode
that serves and relays but never runs partition maintenance, and refuses to start without an
installed outbox.

**Examples.** Django REST Framework and Go (`pgx`, no ORM) apps in `examples/polyglot` emit from
SQL, set epochs with `sinval_epoch()`, answer the service's forward auth and authorize scopes
with an SQL function. CI runs one end-to-end script against each, with the service built from
the workspace rather than the published image: the image installs the same package at release,
and a pull request can't use an image that doesn't exist yet.

## Consequences

- Any language that can run a SQL statement in a transaction can emit hints, with the same
  routing as TypeScript, and a contract check that catches typos in event and parameter names.
- The canonical scope key is now a cross-language format. Changing it is a breaking change for
  every implementation, checked by the vectors; the TypeScript side can't drift alone.
- Value validation is weaker from SQL than from TypeScript. A value that the TypeScript schema
  would reject (`projectId: "not-a-uuid"`) is accepted from SQL; it can only route to a scope
  that no client is authorized for, so the failure is a missed update, not a leak.
- The trigger makes hints possible without changing application code, at a per-row cost that
  the documentation and the benchmark state.
- The standalone service turns sinval into infrastructure to operate: health, metrics, graceful
  shutdown and read-only mode ship with it, and the gregmking.com demo is its first deployment.
