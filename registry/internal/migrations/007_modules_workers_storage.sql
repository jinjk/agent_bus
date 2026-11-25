CREATE TABLE modules (
 project_id text NOT NULL REFERENCES projects,
 module_id text NOT NULL CHECK(module_id ~ '^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$'),
 name text NOT NULL,
 created_at timestamptz NOT NULL DEFAULT now(),
 PRIMARY KEY(project_id,module_id)
);
INSERT INTO modules(project_id,module_id,name)
 SELECT project_id,'default','Default' FROM projects;

ALTER TABLE project_members ADD COLUMN module_id text NOT NULL DEFAULT 'default';
CREATE TABLE module_roles (
 project_id text NOT NULL,
 module_id text NOT NULL,
 role_id text NOT NULL REFERENCES roles,
 PRIMARY KEY(project_id,module_id,role_id),
 FOREIGN KEY(project_id,module_id) REFERENCES modules
);
INSERT INTO module_roles(project_id,module_id,role_id)
 SELECT project_id,module_id,role_id FROM project_members
 ON CONFLICT DO NOTHING;
INSERT INTO module_roles(project_id,module_id,role_id)
 SELECT project_id,'default',assigned_role FROM tasks WHERE assigned_role IS NOT NULL
 ON CONFLICT DO NOTHING;
ALTER TABLE project_members
 ADD CONSTRAINT project_members_module_role_fkey
 FOREIGN KEY(project_id,module_id,role_id)
 REFERENCES module_roles(project_id,module_id,role_id);

ALTER TABLE tasks ADD COLUMN module_id text NOT NULL DEFAULT 'default';
ALTER TABLE tasks
 ADD CONSTRAINT tasks_module_fkey
 FOREIGN KEY(project_id,module_id) REFERENCES modules(project_id,module_id),
 ADD CONSTRAINT tasks_module_role_fkey
 FOREIGN KEY(project_id,module_id,assigned_role)
 REFERENCES module_roles(project_id,module_id,role_id);

ALTER TABLE tasks DROP CONSTRAINT IF EXISTS tasks_project_id_bound_worker_id_fkey;
ALTER TABLE tasks ADD COLUMN bound_worker_agent_id text;
UPDATE tasks SET bound_worker_agent_id=bound_worker_id WHERE bound_worker_id IS NOT NULL;
ALTER TABLE tasks ADD CONSTRAINT tasks_bound_worker_agent_fkey
 FOREIGN KEY(project_id,bound_worker_agent_id) REFERENCES project_members(project_id,agent_id);

ALTER TABLE task_attempts ADD COLUMN worker_id text;
UPDATE task_attempts a
 SET worker_id=COALESCE(t.bound_worker_id,a.agent_id)
 FROM tasks t
 WHERE t.project_id=a.project_id AND t.task_id=a.task_id;
ALTER TABLE task_attempts ALTER COLUMN worker_id SET NOT NULL;
CREATE UNIQUE INDEX task_attempt_one_active_per_worker
 ON task_attempts(project_id,agent_id,worker_id) WHERE outcome='running';

ALTER TABLE document_revisions
 ADD COLUMN storage_id text NOT NULL DEFAULT encode(gen_random_bytes(16),'hex'),
 ADD COLUMN storage_layout text NOT NULL DEFAULT 'legacy'
 CHECK(storage_layout IN ('legacy','task-scoped'));
CREATE UNIQUE INDEX document_revisions_storage_id
 ON document_revisions(project_id,storage_id);
