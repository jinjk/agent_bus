ALTER TABLE tasks DROP CONSTRAINT tasks_status_check;
ALTER TABLE tasks ADD CHECK(status IN ('created','pending','running','waiting','waiting_for_recheck','completed','failed','cancelled'));
ALTER TABLE tasks ADD COLUMN dispatch_message_id uuid REFERENCES messages(message_id);
ALTER TABLE messages ADD COLUMN inbox_worker_id text, ADD COLUMN received_at timestamptz;
CREATE INDEX messages_unread ON messages(project_id,inbox_worker_id,created_at) WHERE received_at IS NULL AND inbox_worker_id IS NOT NULL;

CREATE TABLE message_waits (
 id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
 project_id text NOT NULL,
 task_id text NOT NULL,
 attempt integer NOT NULL,
 ordinal integer NOT NULL CHECK(ordinal BETWEEN 0 AND 31),
 UNIQUE(project_id,task_id,attempt,ordinal),
 worker_id text NOT NULL,
 agent_session_id text,
 request_message_id uuid UNIQUE NOT NULL REFERENCES messages(message_id),
 response_message_id uuid UNIQUE REFERENCES messages(message_id),
 expected_from jsonb NOT NULL,
 expected_message_type text NOT NULL DEFAULT 'response' CHECK(expected_message_type='response'),
 status text NOT NULL DEFAULT 'waiting' CHECK(status IN ('waiting','matched','expired','cancelled')),
 created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 expires_at timestamptz NOT NULL,
 FOREIGN KEY(project_id,task_id,attempt) REFERENCES task_attempts(project_id,task_id,attempt),
 CHECK ((status='matched')=(response_message_id IS NOT NULL))
);
CREATE INDEX waits_expiry ON message_waits(expires_at) WHERE status='waiting';

CREATE OR REPLACE FUNCTION task_transition() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF OLD.status<>NEW.status AND NOT (
  (OLD.status='created' AND NEW.status IN ('pending','cancelled','failed')) OR
  (OLD.status='pending' AND NEW.status IN ('running','cancelled','failed')) OR
  (OLD.status='running' AND NEW.status IN ('pending','waiting','waiting_for_recheck','completed','failed','cancelled')) OR
  (OLD.status IN ('waiting','waiting_for_recheck') AND NEW.status IN ('pending','cancelled','failed'))) THEN
  RAISE EXCEPTION 'invalid task transition' USING ERRCODE='23514';
 END IF;
 IF NEW.status IN ('cancelled','failed','completed') THEN
  UPDATE message_waits SET status=CASE WHEN expires_at<=clock_timestamp() THEN 'expired' ELSE 'cancelled' END
    WHERE project_id=NEW.project_id AND task_id=NEW.task_id AND status='waiting';
 END IF;
 NEW.updated_at=now(); RETURN NEW;
END $$;
