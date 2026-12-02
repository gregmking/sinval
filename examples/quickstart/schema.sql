-- The application's own tables. sinval creates its outbox itself (ensureSinvalSchema).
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
