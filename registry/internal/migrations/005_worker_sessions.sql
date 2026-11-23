CREATE TABLE worker_runners (
 project_id text NOT NULL, agent_id text NOT NULL, generation uuid NOT NULL,
 expires_at timestamptz NOT NULL,
 PRIMARY KEY(project_id,agent_id),
 FOREIGN KEY(project_id,agent_id) REFERENCES project_members(project_id,agent_id)
);
ALTER TABLE tasks DROP CONSTRAINT tasks_status_check;
ALTER TABLE tasks ADD CHECK(status IN ('created','pending','running','waiting_for_recheck','completed','failed','cancelled'));
ALTER TABLE tasks ADD COLUMN bound_worker_id text, ADD COLUMN sender_session_ref text,
 ADD COLUMN recheck_deadline timestamptz,
 ADD FOREIGN KEY(project_id,bound_worker_id) REFERENCES project_members(project_id,agent_id);
ALTER TABLE task_attempts DROP CONSTRAINT task_attempts_outcome_check;
ALTER TABLE task_attempts ADD CHECK(outcome IN ('running','succeeded','failed','timed_out','cancelled','parked'));
ALTER TABLE task_attempts ADD COLUMN runner_generation uuid, ADD COLUMN session_ref text,
 ADD COLUMN activity text, ADD COLUMN activity_at timestamptz;
ALTER TABLE messages ADD COLUMN markdown text, ADD COLUMN sender_session_ref text,
 ADD COLUMN recipient_session_ref text;
CREATE INDEX ON messages(project_id,task_id,created_at,message_id);
CREATE TABLE task_rechecks (
 project_id text NOT NULL, task_id text NOT NULL, question_id uuid PRIMARY KEY REFERENCES messages,
 reply_id uuid REFERENCES messages,
 FOREIGN KEY(project_id,task_id) REFERENCES tasks
);
CREATE UNIQUE INDEX ON task_rechecks(project_id,task_id) WHERE reply_id IS NULL;
