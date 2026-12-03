-- The application's tables and its scope authorization function, shared by the Django and Go
-- examples. Run after `sinval schema ensure` (or the standalone service's first start), which
-- installs sinval_scope_key.

CREATE TABLE IF NOT EXISTS project_members (
  tenant_id  text NOT NULL,
  user_id    text NOT NULL,
  project_id uuid NOT NULL,
  PRIMARY KEY (tenant_id, user_id, project_id)
);

CREATE TABLE IF NOT EXISTS tasks (
  id         uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  tenant_id  text NOT NULL,
  project_id uuid NOT NULL,
  title      text NOT NULL,
  done       boolean NOT NULL DEFAULT false
);

-- Which of the requested scopes a user may subscribe to. The standalone service calls it
-- (SINVAL_AUTHORIZE=sql, the default) after registering the connection for revocations, so it
-- must read committed state, as it does here.
CREATE OR REPLACE FUNCTION sinval_allowed_scopes(tenant text, principal text, requested text[])
RETURNS text[] LANGUAGE sql STABLE AS $$
  SELECT coalesce(array_agg(k), '{}')
  FROM unnest(requested) AS k
  WHERE k IN (
    SELECT sinval_scope_key('project', jsonb_build_object('projectId', m.project_id))
    FROM project_members m
    WHERE m.tenant_id = tenant AND m.user_id = principal
  )
$$;

-- Demo data: alice is a member of one project; bob is not.
INSERT INTO project_members VALUES ('acme', 'alice', '7c4a2a52-3d8e-4f43-9f0e-8b1a7f1a2b3c')
  ON CONFLICT DO NOTHING;
INSERT INTO tasks (id, tenant_id, project_id, title) VALUES
  ('5d1f6a8e-0000-4000-8000-000000000001', 'acme', '7c4a2a52-3d8e-4f43-9f0e-8b1a7f1a2b3c', 'Write the docs'),
  ('5d1f6a8e-0000-4000-8000-000000000002', 'acme', '7c4a2a52-3d8e-4f43-9f0e-8b1a7f1a2b3c', 'Ship it')
  ON CONFLICT DO NOTHING;
