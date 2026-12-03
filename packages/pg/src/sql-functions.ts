import type { QueryExecutor } from './executor.js';
import { assertValidIdent } from './schema.js';

/**
 * SQL functions that let any language emit hints inside its own transaction (ADR-009):
 *
 * ```sql
 * SELECT sinval_emit_hint('acme', 'project', '{"projectId": "7c4a…"}', 'task.changed', '347e…');
 * SELECT sinval_emit_revocation('acme', 'u_123', 'project:projectId=7c4a…');
 * SELECT sinval_scope_key('project', '{"projectId": "7c4a…"}');
 * SELECT sinval_epoch();  -- X-Sinval-Epoch for the calling transaction, as readSinvalEpoch
 * SELECT sinval_hint_on_change('tasks', 'tenant_id', 'project', '{"projectId": "project_id"}',
 *                              'task.changed', entity_column => 'id');
 * ```
 *
 * Every function lives in the outbox's schema and is named with the same `sinval_` prefix as the
 * tables, so it can sit in `public` beside application objects without colliding.
 *
 * `sinval_scope_key` must produce exactly what `encodeScopeKey` produces, or hints are routed to
 * scopes no client subscribed to. Two details make that more than `string_agg(... ORDER BY key)`:
 *
 * - **Order.** JavaScript's default sort compares UTF-16 code units. PostgreSQL's text order
 *   depends on the collation, and even `COLLATE "C"` (code point order) differs for characters
 *   above U+FFFF, which UTF-16 sorts before U+E000–U+FFFF. Keys are sorted by their UTF-16 code
 *   units, computed by `sinval_utf16_units`.
 * - **Numbers.** `String(n)` and `jsonb`'s text form differ (`1.50`, `1e21`), so only integers in
 *   JavaScript's safe range are accepted; anything else must be passed as a string.
 *
 * The entry points (`sinval_emit_hint`, `sinval_emit_revocation`, the trigger) pin `search_path`;
 * the encoding helpers they call per parameter don't, because `SET` on a function costs a few
 * microseconds a call. They are `SECURITY INVOKER` and call only built-ins, which resolve from
 * `pg_catalog` first.
 *
 * The shared conformance vectors (`@sinvaljs/core/conformance/scope-key-vectors.json`) and a
 * property test hold both implementations to the same output.
 */
export function sinvalFunctionsSql(schemaName = 'public'): string {
  const s = `"${assertValidIdent(schemaName, 'schema name')}"`;
  return `
-- One implicit transaction (a simple-protocol query); the lock keeps two processes installing at
-- once from failing with "tuple concurrently updated".
SELECT pg_advisory_xact_lock(hashtext('sinval_functions:${schemaName}'));

CREATE TABLE IF NOT EXISTS ${s}."sinval_contract_scopes" (
  scope_name  TEXT PRIMARY KEY,
  -- NULL when the parameter names could not be read from the contract's schema.
  param_names TEXT[]
);

CREATE TABLE IF NOT EXISTS ${s}."sinval_contract_events" (
  event_type    TEXT PRIMARY KEY,
  scope_name    TEXT NOT NULL,
  has_entity_id BOOLEAN NOT NULL DEFAULT false
);

-- The string as UTF-16 code units, two bytes each, big-endian: bytea comparison of these is
-- JavaScript's default string order. ASCII (one byte per character in UTF-8) takes a fast path
-- that produces the same bytes. (PL/pgSQL rather than SQL: its plans are cached per session, where
-- a non-inlined SQL function is planned again inside every query that calls it.)
CREATE OR REPLACE FUNCTION ${s}.sinval_utf16_units(value text)
RETURNS bytea
LANGUAGE plpgsql IMMUTABLE STRICT PARALLEL SAFE
AS $fn$
DECLARE
  utf8 bytea := convert_to(value, 'UTF8');
  hex text := '';
  cp int;
  ch text;
BEGIN
  IF octet_length(utf8) = length(value) THEN
    RETURN decode(regexp_replace(encode(utf8, 'hex'), '(..)', '00\\1', 'g'), 'hex');
  END IF;
  FOREACH ch IN ARRAY regexp_split_to_array(value, '') LOOP
    cp := ascii(ch);
    IF cp < 65536 THEN
      hex := hex || lpad(to_hex(cp), 4, '0');
    ELSE
      hex := hex || to_hex(55296 + ((cp - 65536) >> 10)) || to_hex(56320 + ((cp - 65536) & 1023));
    END IF;
  END LOOP;
  RETURN decode(hex, 'hex');
END
$fn$;

-- encodeURIComponent: UTF-8 bytes, percent-encoded except A-Z a-z 0-9 - _ . ! ~ * ' ( ).
-- Strings made only of those characters (most IDs) are returned as they are.
CREATE OR REPLACE FUNCTION ${s}.sinval_uri_encode(value text)
RETURNS text
LANGUAGE plpgsql IMMUTABLE STRICT PARALLEL SAFE
AS $fn$
DECLARE
  unreserved constant text :=
    'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_.!~*''()';
  out text := '';
  ch text;
BEGIN
  IF translate(value, unreserved, '') = '' THEN
    RETURN value;
  END IF;
  FOREACH ch IN ARRAY regexp_split_to_array(value, '') LOOP
    IF strpos(unreserved, ch) > 0 THEN
      out := out || ch;
    ELSE
      out := out || upper(regexp_replace(encode(convert_to(ch, 'UTF8'), 'hex'), '(..)', '%\\1', 'g'));
    END IF;
  END LOOP;
  RETURN out;
END
$fn$;

CREATE OR REPLACE FUNCTION ${s}.sinval_scope_key(scope_name text, params jsonb DEFAULT '{}')
RETURNS text
LANGUAGE plpgsql IMMUTABLE PARALLEL SAFE
AS $fn$
DECLARE
  pair record;
  rendered text;
  n numeric;
  parts text[] := ARRAY[]::text[];
BEGIN
  IF scope_name IS NULL OR scope_name !~ '^[a-z][a-zA-Z0-9_-]{0,63}$' THEN
    RAISE EXCEPTION 'Invalid scope name: "%"', scope_name USING ERRCODE = '22023';
  END IF;
  IF params IS NULL THEN
    params := '{}';
  END IF;
  IF jsonb_typeof(params) <> 'object' THEN
    RAISE EXCEPTION 'Scope parameters must be a JSON object, not %', jsonb_typeof(params)
      USING ERRCODE = '22023';
  END IF;
  FOR pair IN
    SELECT p.key, p.value FROM jsonb_each(params) AS p
    ORDER BY ${s}.sinval_utf16_units(p.key)
  LOOP
    CASE jsonb_typeof(pair.value)
      WHEN 'string' THEN
        rendered := pair.value #>> '{}';
      WHEN 'boolean' THEN
        rendered := pair.value::text;
      WHEN 'number' THEN
        n := (pair.value #>> '{}')::numeric;
        IF n <> trunc(n) OR abs(n) > 9007199254740991 THEN
          RAISE EXCEPTION 'Scope parameter "%" is %: only integers up to 2^53 - 1 are encoded the same way as in JavaScript; pass other numbers as strings', pair.key, pair.value
            USING ERRCODE = '22023';
        END IF;
        rendered := trunc(n)::text;
      ELSE
        RAISE EXCEPTION 'Scope parameter "%" must be a string, number or boolean, not %', pair.key, jsonb_typeof(pair.value)
          USING ERRCODE = '22023';
    END CASE;
    parts := parts || (${s}.sinval_uri_encode(pair.key) || '=' || ${s}.sinval_uri_encode(rendered));
  END LOOP;
  IF cardinality(parts) = 0 THEN
    RETURN scope_name;
  END IF;
  RETURN scope_name || ':' || array_to_string(parts, '&');
END
$fn$;

CREATE OR REPLACE FUNCTION ${s}.sinval_emit_hint(
  tenant_id text,
  scope_name text,
  params jsonb,
  event_type text,
  entity_id text DEFAULT NULL,
  notify_channel text DEFAULT NULL
)
RETURNS text
LANGUAGE plpgsql VOLATILE
SET search_path = pg_catalog, pg_temp
AS $fn$
DECLARE
  key text;
  ev record;
  declared text[];
  unknown text;
BEGIN
  IF tenant_id IS NULL OR tenant_id = '' THEN
    RAISE EXCEPTION 'tenantId must be a non-empty string.' USING ERRCODE = '22023';
  END IF;
  IF event_type IS NULL OR event_type !~ '^[a-z][a-zA-Z0-9._-]{0,127}$' THEN
    RAISE EXCEPTION 'Invalid event name: "%"', event_type USING ERRCODE = '22023';
  END IF;
  IF starts_with(event_type, 'sinval.') THEN
    RAISE EXCEPTION 'Event name "%" uses reserved "sinval." control prefix.', event_type
      USING ERRCODE = '22023';
  END IF;
  IF entity_id IS NOT NULL THEN
    -- Measured in UTF-16 code units, as JavaScript's String.length is.
    IF entity_id = ''
       OR (length(entity_id) > 64 AND octet_length(${s}.sinval_utf16_units(entity_id)) > 256) THEN
      RAISE EXCEPTION 'entityId must be between 1 and 128 characters.' USING ERRCODE = '22023';
    END IF;
    IF strpos(entity_id, chr(10)) > 0 OR strpos(entity_id, chr(13)) > 0 THEN
      RAISE EXCEPTION 'entityId must not contain CR or LF characters.' USING ERRCODE = '22023';
    END IF;
  END IF;

  key := ${s}.sinval_scope_key(scope_name, params);

  -- The synced contract, when there is one (sinval contract sync).
  IF EXISTS (SELECT 1 FROM ${s}."sinval_contract_events") THEN
    SELECT c.scope_name, c.has_entity_id INTO ev
    FROM ${s}."sinval_contract_events" AS c
    WHERE c.event_type = sinval_emit_hint.event_type;
    IF NOT FOUND THEN
      RAISE EXCEPTION 'Unknown event type: "%"', event_type USING ERRCODE = '22023';
    END IF;
    IF ev.scope_name <> sinval_emit_hint.scope_name THEN
      RAISE EXCEPTION 'Event "%" belongs to scope "%", not "%".', event_type, ev.scope_name, scope_name
        USING ERRCODE = '22023';
    END IF;
    IF entity_id IS NOT NULL AND NOT ev.has_entity_id THEN
      RAISE EXCEPTION 'Event "%" does not declare hasEntityId: true; omit entity_id or enable it on the contract.', event_type
        USING ERRCODE = '22023';
    END IF;
    SELECT c.param_names INTO declared
    FROM ${s}."sinval_contract_scopes" AS c
    WHERE c.scope_name = sinval_emit_hint.scope_name;
    IF declared IS NOT NULL AND params IS NOT NULL THEN
      SELECT k INTO unknown
      FROM jsonb_object_keys(params) AS k
      WHERE NOT (k = ANY (declared))
      LIMIT 1;
      IF unknown IS NOT NULL THEN
        RAISE EXCEPTION 'Scope "%" has no parameter "%".', scope_name, unknown USING ERRCODE = '22023';
      END IF;
    END IF;
  END IF;

  INSERT INTO ${s}."sinval_outbox" (tenant_id, scope_key, event_type, entity_id)
  VALUES (tenant_id, key, event_type, entity_id);

  IF notify_channel IS NOT NULL THEN
    IF notify_channel !~ '^[a-z_][a-z0-9_]{0,62}$' THEN
      RAISE EXCEPTION 'Invalid PostgreSQL notify channel: "%"', notify_channel USING ERRCODE = '22023';
    END IF;
    PERFORM pg_notify(notify_channel, '');
  END IF;
  RETURN key;
END
$fn$;

CREATE OR REPLACE FUNCTION ${s}.sinval_emit_revocation(
  tenant_id text,
  principal_id text,
  scope_key text,
  notify_channel text DEFAULT NULL
)
RETURNS void
LANGUAGE plpgsql VOLATILE
SET search_path = pg_catalog, pg_temp
AS $fn$
BEGIN
  IF coalesce(tenant_id, '') = '' OR coalesce(principal_id, '') = '' OR coalesce(scope_key, '') = '' THEN
    RAISE EXCEPTION 'tenantId, principalId, and scopeKey must be non-empty strings.'
      USING ERRCODE = '22023';
  END IF;
  INSERT INTO ${s}."sinval_outbox" (tenant_id, scope_key, event_type, entity_id)
  VALUES (tenant_id, scope_key, 'sinval.revoked', principal_id);
  IF notify_channel IS NOT NULL THEN
    IF notify_channel !~ '^[a-z_][a-z0-9_]{0,62}$' THEN
      RAISE EXCEPTION 'Invalid PostgreSQL notify channel: "%"', notify_channel USING ERRCODE = '22023';
    END IF;
    PERFORM pg_notify(notify_channel, '');
  END IF;
END
$fn$;

-- The X-Sinval-Epoch header value for the calling transaction, as readSinvalEpoch computes it
-- (ADR-005): its snapshot with its own txid, if any, made visible. NULL under READ COMMITTED
-- (no single snapshot describes the data) or when the epoch would be too large.
CREATE OR REPLACE FUNCTION ${s}.sinval_epoch()
RETURNS text
LANGUAGE plpgsql VOLATILE
SET search_path = pg_catalog, pg_temp
AS $fn$
DECLARE
  snap pg_snapshot := pg_current_snapshot();
  own bigint := pg_current_xact_id_if_assigned()::text::bigint;
  xmin bigint;
  xmax bigint;
  xip bigint[];
  encoded text;
BEGIN
  IF current_setting('transaction_isolation') NOT IN ('repeatable read', 'serializable') THEN
    RETURN NULL;
  END IF;
  IF own IS NULL THEN
    encoded := 'e1:' || snap::text;
  ELSE
    xmax := pg_snapshot_xmax(snap)::text::bigint;
    xip := ARRAY(SELECT x::text::bigint FROM pg_snapshot_xip(snap) AS x ORDER BY 1);
    -- Canonical form (canonicalSnapshot): fold in-progress ids just below xmax into xmax.
    WHILE cardinality(xip) > 0 AND xip[cardinality(xip)] = xmax - 1 LOOP
      xip := xip[1:cardinality(xip) - 1];
      xmax := xmax - 1;
    END LOOP;
    IF own < xmax THEN
      xip := array_remove(xip, own);
    ELSIF own - xmax > 256 THEN
      RETURN NULL; -- MAX_EPOCH_XIP_EXTENSION
    ELSE
      xip := xip || ARRAY(SELECT generate_series(xmax, own - 1));
      xmax := own + 1;
    END IF;
    WHILE cardinality(xip) > 0 AND xip[cardinality(xip)] = xmax - 1 LOOP
      xip := xip[1:cardinality(xip) - 1];
      xmax := xmax - 1;
    END LOOP;
    xmin := coalesce(xip[1], xmax);
    encoded := 'e1:' || xmin || ':' || xmax || ':' || array_to_string(xip, ',');
  END IF;
  RETURN CASE WHEN length(encoded) <= 2048 THEN encoded END; -- MAX_EPOCH_BYTES
END
$fn$;

-- Row trigger behind sinval_hint_on_change. Arguments: tenant column, scope name, parameter
-- columns (JSON object of parameter name to column name), event type, entity column ('' for
-- none), notify channel ('' for none).
CREATE OR REPLACE FUNCTION ${s}.sinval_hint_trigger()
RETURNS trigger
LANGUAGE plpgsql VOLATILE
SET search_path = pg_catalog, pg_temp
AS $fn$
DECLARE
  tenant_column text := TG_ARGV[0];
  scope_name text := TG_ARGV[1];
  param_columns jsonb := TG_ARGV[2]::jsonb;
  event_type text := TG_ARGV[3];
  entity_column text := nullif(TG_ARGV[4], '');
  notify_channel text := nullif(TG_ARGV[5], '');
  new_row jsonb;
  old_row jsonb;
  new_params jsonb;
  old_params jsonb;
BEGIN
  IF TG_OP <> 'DELETE' THEN
    new_row := to_jsonb(NEW);
  END IF;
  IF TG_OP <> 'INSERT' THEN
    old_row := to_jsonb(OLD);
  END IF;
  IF new_row IS NOT DISTINCT FROM old_row THEN
    RETURN NULL; -- an UPDATE that changed nothing
  END IF;
  IF new_row IS NOT NULL THEN
    SELECT coalesce(jsonb_object_agg(p.key, new_row -> (p.value #>> '{}')), '{}')
      INTO new_params FROM jsonb_each(param_columns) AS p;
    PERFORM ${s}.sinval_emit_hint(new_row ->> tenant_column, scope_name, new_params, event_type,
      CASE WHEN entity_column IS NULL THEN NULL ELSE new_row ->> entity_column END, notify_channel);
  END IF;
  IF old_row IS NOT NULL THEN
    SELECT coalesce(jsonb_object_agg(p.key, old_row -> (p.value #>> '{}')), '{}')
      INTO old_params FROM jsonb_each(param_columns) AS p;
    -- A deleted row, or one that moved to another scope: the old scope changed too.
    IF new_row IS NULL
       OR (old_row ->> tenant_column) IS DISTINCT FROM (new_row ->> tenant_column)
       OR old_params IS DISTINCT FROM new_params THEN
      PERFORM ${s}.sinval_emit_hint(old_row ->> tenant_column, scope_name, old_params, event_type,
        CASE WHEN entity_column IS NULL THEN NULL ELSE old_row ->> entity_column END, notify_channel);
    END IF;
  END IF;
  RETURN NULL;
END
$fn$;

CREATE OR REPLACE FUNCTION ${s}.sinval_hint_on_change(
  target regclass,
  tenant_column text,
  scope_name text,
  param_columns jsonb,
  event_type text,
  entity_column text DEFAULT NULL,
  notify_channel text DEFAULT NULL,
  trigger_name text DEFAULT NULL
)
RETURNS text
LANGUAGE plpgsql VOLATILE
SET search_path = pg_catalog, pg_temp
AS $fn$
DECLARE
  col text;
  trg text;
BEGIN
  IF scope_name IS NULL OR scope_name !~ '^[a-z][a-zA-Z0-9_-]{0,63}$' THEN
    RAISE EXCEPTION 'Invalid scope name: "%"', scope_name USING ERRCODE = '22023';
  END IF;
  IF event_type IS NULL OR event_type !~ '^[a-z][a-zA-Z0-9._-]{0,127}$'
     OR starts_with(event_type, 'sinval.') THEN
    RAISE EXCEPTION 'Invalid event name: "%"', event_type USING ERRCODE = '22023';
  END IF;
  IF param_columns IS NULL THEN
    param_columns := '{}';
  END IF;
  IF jsonb_typeof(param_columns) <> 'object'
     OR EXISTS (SELECT 1 FROM jsonb_each(param_columns) AS p WHERE jsonb_typeof(p.value) <> 'string') THEN
    RAISE EXCEPTION 'param_columns must map each scope parameter to a column name, like {"projectId": "project_id"}'
      USING ERRCODE = '22023';
  END IF;
  FOR col IN
    SELECT tenant_column
    UNION ALL SELECT p.value #>> '{}' FROM jsonb_each(param_columns) AS p
    UNION ALL SELECT entity_column WHERE entity_column IS NOT NULL
  LOOP
    IF col IS NULL OR NOT EXISTS (
      SELECT 1 FROM pg_attribute
      WHERE attrelid = target AND attname = col AND attnum > 0 AND NOT attisdropped
    ) THEN
      RAISE EXCEPTION 'Table % has no column "%"', target, col USING ERRCODE = '42703';
    END IF;
  END LOOP;
  trg := coalesce(trigger_name, left('sinval_' || regexp_replace(event_type, '[^a-zA-Z0-9_]', '_', 'g'), 63));
  EXECUTE format(
    'CREATE OR REPLACE TRIGGER %I AFTER INSERT OR UPDATE OR DELETE ON %s FOR EACH ROW '
    'EXECUTE FUNCTION ${s}.sinval_hint_trigger(%L, %L, %L, %L, %L, %L)',
    trg, target, tenant_column, scope_name, param_columns::text,
    event_type, coalesce(entity_column, ''), coalesce(notify_channel, ''));
  RETURN trg;
END
$fn$;
`;
}

/** Install or upgrade the SQL functions and contract tables. Called by `ensureSinvalSchema`. */
export async function ensureSinvalFunctions(
  executor: QueryExecutor,
  options: { readonly schema?: string } = {},
): Promise<void> {
  await executor.query(sinvalFunctionsSql(options.schema));
}
