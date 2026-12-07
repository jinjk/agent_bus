-- 009: Drop legacy TASK-<n> and T<n> CHECK constraints in favor of task-<uuid> and non-empty trace_id.

ALTER TABLE traces DROP CONSTRAINT IF EXISTS traces_trace_id_check;
ALTER TABLE traces ADD CONSTRAINT traces_trace_id_check CHECK (length(trace_id) > 0);

ALTER TABLE tasks DROP CONSTRAINT IF EXISTS tasks_task_id_check;
ALTER TABLE tasks ADD CONSTRAINT tasks_task_id_check CHECK (
  task_id ~ '^task-[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$'
);
