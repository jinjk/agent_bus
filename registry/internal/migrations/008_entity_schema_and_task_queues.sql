-- 008: Migrate to canonical entity schema (prefixed UUIDs, task_md_files, agent_msg, listening-dispatch queues)
-- and remove document_attachments.

DROP TRIGGER IF EXISTS guard_attachment ON document_attachments;
DROP FUNCTION IF EXISTS attachment_guard();
DROP TABLE IF EXISTS document_attachments;

ALTER TABLE projects
  ADD COLUMN IF NOT EXISTS creator text NOT NULL DEFAULT '';

ALTER TABLE modules
  ADD COLUMN IF NOT EXISTS creator text NOT NULL DEFAULT '',
  ADD COLUMN IF NOT EXISTS description text NOT NULL DEFAULT '';

ALTER TABLE project_members
  ADD COLUMN IF NOT EXISTS workspace_path text NOT NULL DEFAULT '';

ALTER TABLE tasks
  ADD COLUMN IF NOT EXISTS name text NOT NULL DEFAULT '',
  ADD COLUMN IF NOT EXISTS labels jsonb NOT NULL DEFAULT '{}'::jsonb,
  ADD COLUMN IF NOT EXISTS workspace_path text NOT NULL DEFAULT '',
  ADD COLUMN IF NOT EXISTS agent_session_id text,
  ADD COLUMN IF NOT EXISTS next_file_seq bigint NOT NULL DEFAULT 1000000 CHECK (next_file_seq >= 1000000);

CREATE TABLE IF NOT EXISTS task_md_files (
  file_name text PRIMARY KEY,
  project_id text NOT NULL REFERENCES projects(project_id),
  task_id text NOT NULL,
  seq_number bigint NOT NULL CHECK (seq_number >= 1000000),
  parent_dir text NOT NULL,
  storage text NOT NULL DEFAULT 'minio' CHECK (storage = 'minio'),
  storage_uri text NOT NULL,
  fields_in_md_file jsonb NOT NULL DEFAULT '{}'::jsonb,
  status text NOT NULL DEFAULT 'reserved' CHECK (status IN ('reserved', 'published', 'abandoned')),
  checksum_sha256 text CHECK (checksum_sha256 ~ '^[a-f0-9]{64}$'),
  size_bytes bigint CHECK (size_bytes >= 0),
  object_version text,
  author_worker_id text NOT NULL,
  author_role_id text NOT NULL,
  reserved_at timestamptz NOT NULL DEFAULT now(),
  reserved_until timestamptz NOT NULL DEFAULT now() + interval '1 hour',
  published_at timestamptz,
  UNIQUE (task_id, seq_number),
  FOREIGN KEY (project_id, task_id) REFERENCES tasks(project_id, task_id)
);

CREATE INDEX IF NOT EXISTS task_md_files_task_idx ON task_md_files (project_id, task_id, seq_number);

ALTER TABLE messages
  ADD COLUMN IF NOT EXISTS reply_to text,
  ADD COLUMN IF NOT EXISTS from_endpoint jsonb,
  ADD COLUMN IF NOT EXISTS to_endpoint jsonb,
  ADD COLUMN IF NOT EXISTS content text,
  ADD COLUMN IF NOT EXISTS action text CHECK (action IS NULL OR action = 'close'),
  ADD COLUMN IF NOT EXISTS files jsonb;
