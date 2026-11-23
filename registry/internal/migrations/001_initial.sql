CREATE EXTENSION IF NOT EXISTS pgcrypto;
CREATE EXTENSION IF NOT EXISTS citext;
CREATE TABLE projects (
 project_id text PRIMARY KEY CHECK(project_id ~ '^[A-Za-z0-9][A-Za-z0-9_-]{0,62}$'),
 name citext NOT NULL UNIQUE, description text NOT NULL DEFAULT '',
 status text NOT NULL DEFAULT 'active' CHECK(status IN ('active','archived')),
 created_at timestamptz NOT NULL DEFAULT now(), updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE project_details (
 project_id text PRIMARY KEY REFERENCES projects, storage_prefix text NOT NULL,
 repository_url text, instructions text NOT NULL DEFAULT '', configuration jsonb NOT NULL DEFAULT '{}'
);
CREATE TABLE agents (
 agent_id text PRIMARY KEY CHECK(agent_id ~ '^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$'), name text NOT NULL,
 description text NOT NULL DEFAULT '', capabilities jsonb NOT NULL DEFAULT '[]', metadata jsonb NOT NULL DEFAULT '{}',
 status text NOT NULL DEFAULT 'offline' CHECK(status IN ('online','offline','disabled')),
 max_concurrency int NOT NULL DEFAULT 1 CHECK(max_concurrency BETWEEN 1 AND 64), last_heartbeat timestamptz,
 created_at timestamptz NOT NULL DEFAULT now(), updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE roles (
 role_id text PRIMARY KEY CHECK(role_id ~ '^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$'), name text NOT NULL,
 instructions text NOT NULL DEFAULT '', permissions jsonb NOT NULL DEFAULT '[]', input_schema jsonb, output_schema jsonb
);
CREATE TABLE project_members (
 project_id text REFERENCES projects, agent_id text REFERENCES agents, role_id text NOT NULL REFERENCES roles,
 local_directory text NOT NULL DEFAULT '', permissions jsonb NOT NULL DEFAULT '[]',
 PRIMARY KEY(project_id,agent_id)
);
CREATE INDEX ON project_members(project_id,role_id);
CREATE TABLE credentials (
 key_id text PRIMARY KEY, agent_id text NOT NULL REFERENCES agents, secret_hash bytea NOT NULL,
 expires_at timestamptz NOT NULL, revoked_at timestamptz, created_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE counters (project_id text REFERENCES projects, prefix text, seq bigint NOT NULL, PRIMARY KEY(project_id,prefix));
CREATE TABLE traces (
 project_id text REFERENCES projects, trace_id text CHECK(trace_id ~ '^T[1-9][0-9]*$'),
 root_document_id text, root_revision text, status text NOT NULL DEFAULT 'open' CHECK(status IN ('open','closed','cancelled')),
 created_at timestamptz NOT NULL DEFAULT now(), PRIMARY KEY(project_id,trace_id)
);
CREATE TABLE documents (
 project_id text REFERENCES projects, document_id text CHECK(document_id ~ '^[A-Z]{1,3}[0-9]+$'), doc_type text NOT NULL,
 owner_agent_id text NOT NULL, current_revision text, next_revision_seq int NOT NULL DEFAULT 1,
 created_at timestamptz NOT NULL DEFAULT now(), PRIMARY KEY(project_id,document_id),
 FOREIGN KEY(project_id,owner_agent_id) REFERENCES project_members(project_id,agent_id)
);
CREATE TABLE tasks (
 project_id text REFERENCES projects, task_id text CHECK(task_id ~ '^TASK-[0-9]+$'), trace_id text NOT NULL,
 parent_task_id text, kind text NOT NULL CHECK(kind IN ('root','inference')), subject text NOT NULL, description text NOT NULL DEFAULT '',
 created_by_agent_id text NOT NULL, assigned_role text REFERENCES roles, assigned_agent_id text,
 status text NOT NULL CHECK(status IN ('created','pending','running','completed','failed','cancelled')),
 priority int NOT NULL DEFAULT 0, deadline timestamptz, attempt_count int NOT NULL DEFAULT 0,
 max_attempts int NOT NULL DEFAULT 3 CHECK(max_attempts BETWEEN 1 AND 5), delegation_depth int NOT NULL DEFAULT 0 CHECK(delegation_depth BETWEEN 0 AND 20),
 request_id uuid NOT NULL DEFAULT gen_random_uuid(), result_document_id text, result_revision text,
 created_at timestamptz NOT NULL DEFAULT now(), updated_at timestamptz NOT NULL DEFAULT now(),
 PRIMARY KEY(project_id,task_id), UNIQUE(project_id,request_id),
 FOREIGN KEY(project_id,trace_id) REFERENCES traces,
 FOREIGN KEY(project_id,parent_task_id) REFERENCES tasks,
 FOREIGN KEY(project_id,created_by_agent_id) REFERENCES project_members(project_id,agent_id),
 FOREIGN KEY(project_id,assigned_agent_id) REFERENCES project_members(project_id,agent_id),
 CHECK(kind='root' OR assigned_role IS NOT NULL OR assigned_agent_id IS NOT NULL)
);
CREATE TABLE document_revisions (
 project_id text, document_id text, revision text CHECK(revision ~ '^R[1-9][0-9]*$'), revision_seq int NOT NULL CHECK(revision_seq>0),
 trace_id text NOT NULL, task_id text NOT NULL, author_agent_id text NOT NULL, author_role text NOT NULL REFERENCES roles,
 subject text NOT NULL DEFAULT '', schema_version text NOT NULL DEFAULT '1.0', manifest jsonb,
 status text NOT NULL DEFAULT 'reserved' CHECK(status IN ('reserved','published','abandoned')),
 storage_uri text NOT NULL, object_version text, checksum_sha256 text CHECK(checksum_sha256 ~ '^[a-f0-9]{64}$'), size_bytes bigint CHECK(size_bytes>=0),
 previous_revision text, reserved_at timestamptz NOT NULL DEFAULT now(), reserved_until timestamptz NOT NULL DEFAULT now()+interval '1 hour',
 published_at timestamptz, PRIMARY KEY(project_id,document_id,revision), UNIQUE(project_id,document_id,revision_seq),
 FOREIGN KEY(project_id,document_id) REFERENCES documents,
 FOREIGN KEY(project_id,trace_id) REFERENCES traces,
 FOREIGN KEY(project_id,task_id) REFERENCES tasks,
 FOREIGN KEY(project_id,author_agent_id) REFERENCES project_members(project_id,agent_id),
 FOREIGN KEY(project_id,document_id,previous_revision) REFERENCES document_revisions,
 CHECK(status <> 'published' OR (checksum_sha256 IS NOT NULL AND size_bytes IS NOT NULL AND published_at IS NOT NULL AND manifest IS NOT NULL))
);
ALTER TABLE documents ADD FOREIGN KEY(project_id,document_id,current_revision) REFERENCES document_revisions(project_id,document_id,revision);
ALTER TABLE tasks ADD FOREIGN KEY(project_id,result_document_id,result_revision) REFERENCES document_revisions(project_id,document_id,revision);
ALTER TABLE traces ADD FOREIGN KEY(project_id,root_document_id,root_revision) REFERENCES document_revisions(project_id,document_id,revision);
CREATE TABLE document_dependencies (
 project_id text, dependent_id text, dependent_rev text, source_id text, source_rev text,
 PRIMARY KEY(project_id,dependent_id,dependent_rev,source_id,source_rev),
 FOREIGN KEY(project_id,dependent_id,dependent_rev) REFERENCES document_revisions,
 FOREIGN KEY(project_id,source_id,source_rev) REFERENCES document_revisions,
 CHECK(NOT (dependent_id=source_id AND dependent_rev=source_rev))
);
CREATE INDEX ON document_dependencies(project_id,source_id,source_rev);
CREATE TABLE document_attachments (
 project_id text, document_id text, revision text, rel_path text, content_type text NOT NULL,
 size_bytes bigint NOT NULL CHECK(size_bytes>=0), checksum_sha256 text NOT NULL CHECK(checksum_sha256 ~ '^[a-f0-9]{64}$'), object_version text,
 PRIMARY KEY(project_id,document_id,revision,rel_path), FOREIGN KEY(project_id,document_id,revision) REFERENCES document_revisions
);
CREATE TABLE document_staleness (
 project_id text, document_id text, revision text, caused_by_id text, caused_by_rev text,
 flagged_at timestamptz NOT NULL DEFAULT now(), state text NOT NULL DEFAULT 'open' CHECK(state IN ('open','resolved','dismissed')),
 resolved_by_rev text, note text NOT NULL DEFAULT '', PRIMARY KEY(project_id,document_id,revision,caused_by_id,caused_by_rev),
 FOREIGN KEY(project_id,document_id,revision) REFERENCES document_revisions,
 FOREIGN KEY(project_id,caused_by_id,caused_by_rev) REFERENCES document_revisions,
 FOREIGN KEY(project_id,document_id,resolved_by_rev) REFERENCES document_revisions
);
CREATE TABLE task_inputs (
 project_id text, task_id text, document_id text, revision text,
 PRIMARY KEY(project_id,task_id,document_id,revision), FOREIGN KEY(project_id,task_id) REFERENCES tasks,
 FOREIGN KEY(project_id,document_id,revision) REFERENCES document_revisions
);
CREATE TABLE task_attempts (
 project_id text, task_id text, attempt int, agent_id text NOT NULL,
 started_at timestamptz NOT NULL DEFAULT now(), lease_expires_at timestamptz NOT NULL DEFAULT now()+interval '5 minutes',
 ended_at timestamptz, outcome text NOT NULL DEFAULT 'running' CHECK(outcome IN ('running','succeeded','failed','timed_out','cancelled')), error text,
 PRIMARY KEY(project_id,task_id,attempt), FOREIGN KEY(project_id,task_id) REFERENCES tasks,
 FOREIGN KEY(project_id,agent_id) REFERENCES project_members(project_id,agent_id)
);
CREATE TABLE messages (
 message_id uuid PRIMARY KEY, project_id text NOT NULL REFERENCES projects, trace_id text, task_id text,
 envelope jsonb NOT NULL, created_at timestamptz NOT NULL DEFAULT now(),
 FOREIGN KEY(project_id,trace_id) REFERENCES traces, FOREIGN KEY(project_id,task_id) REFERENCES tasks
);
CREATE TABLE outbox (
 event_id uuid PRIMARY KEY DEFAULT gen_random_uuid(), project_id text NOT NULL REFERENCES projects, subject text NOT NULL,
 payload jsonb NOT NULL, status text NOT NULL DEFAULT 'pending' CHECK(status IN ('pending','published','dead')),
 attempts int NOT NULL DEFAULT 0, next_attempt_at timestamptz NOT NULL DEFAULT now(),
 created_at timestamptz NOT NULL DEFAULT now(), published_at timestamptz
);
CREATE INDEX ON outbox(next_attempt_at) WHERE status='pending';
CREATE TABLE idempotency_keys (
 agent_id text, key text, request_hash bytea NOT NULL, response jsonb NOT NULL, status_code int NOT NULL,
 created_at timestamptz NOT NULL DEFAULT now(), PRIMARY KEY(agent_id,key)
);
CREATE TABLE audit_log (
 id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, at timestamptz NOT NULL DEFAULT now(),
 agent_id text NOT NULL, action text NOT NULL, project_id text, target text, detail jsonb NOT NULL DEFAULT '{}'
);
CREATE FUNCTION revision_immutable() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF TG_OP='DELETE' OR OLD.status<>'reserved' OR NEW.status NOT IN ('published','abandoned') THEN
  RAISE EXCEPTION 'immutable revision' USING ERRCODE='23514';
 END IF;
 IF (to_jsonb(NEW)-ARRAY['status','subject','manifest','object_version','checksum_sha256','size_bytes','published_at'])
  IS DISTINCT FROM (to_jsonb(OLD)-ARRAY['status','subject','manifest','object_version','checksum_sha256','size_bytes','published_at']) THEN
  RAISE EXCEPTION 'reservation identity is immutable' USING ERRCODE='23514';
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER immutable_revision BEFORE UPDATE OR DELETE ON document_revisions FOR EACH ROW EXECUTE FUNCTION revision_immutable();
CREATE FUNCTION edge_guard() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE r document_revisions; s document_revisions;
BEGIN
 IF TG_OP='INSERT' THEN
  SELECT * INTO r FROM document_revisions WHERE project_id=NEW.project_id AND document_id=NEW.dependent_id AND revision=NEW.dependent_rev;
  SELECT * INTO s FROM document_revisions WHERE project_id=NEW.project_id AND document_id=NEW.source_id AND revision=NEW.source_rev;
  IF r.status<>'reserved' OR s.status<>'published' OR r.trace_id<>s.trace_id THEN RAISE EXCEPTION 'invalid dependency' USING ERRCODE='23514'; END IF;
  RETURN NEW;
 END IF;
 RAISE EXCEPTION 'dependencies are append only' USING ERRCODE='23514';
END $$;
CREATE TRIGGER guard_edge BEFORE INSERT OR UPDATE OR DELETE ON document_dependencies FOR EACH ROW EXECUTE FUNCTION edge_guard();
CREATE FUNCTION attachment_guard() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF TG_OP<>'INSERT' OR NOT EXISTS(SELECT 1 FROM document_revisions WHERE project_id=NEW.project_id AND document_id=NEW.document_id AND revision=NEW.revision AND status='reserved') THEN
  RAISE EXCEPTION 'attachments are append only' USING ERRCODE='23514';
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER guard_attachment BEFORE INSERT OR UPDATE OR DELETE ON document_attachments FOR EACH ROW EXECUTE FUNCTION attachment_guard();
CREATE FUNCTION task_transition() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF OLD.status<>NEW.status AND NOT (
  (OLD.status='created' AND NEW.status IN ('pending','cancelled','failed')) OR
  (OLD.status='pending' AND NEW.status IN ('running','cancelled','failed')) OR
  (OLD.status='running' AND NEW.status IN ('pending','completed','failed','cancelled'))) THEN
  RAISE EXCEPTION 'invalid task transition' USING ERRCODE='23514';
 END IF;
 NEW.updated_at=now(); RETURN NEW;
END $$;
CREATE TRIGGER guard_task BEFORE UPDATE ON tasks FOR EACH ROW EXECUTE FUNCTION task_transition();
CREATE FUNCTION audit_immutable() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'audit is append only'; END $$;
CREATE TRIGGER guard_audit BEFORE UPDATE OR DELETE ON audit_log FOR EACH ROW EXECUTE FUNCTION audit_immutable();
