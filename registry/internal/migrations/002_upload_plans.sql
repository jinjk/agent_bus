CREATE TABLE upload_plans (
 project_id text, document_id text, revision text, objects jsonb NOT NULL,
 created_at timestamptz NOT NULL DEFAULT now(), PRIMARY KEY(project_id,document_id,revision),
 FOREIGN KEY(project_id,document_id,revision) REFERENCES document_revisions
);
CREATE TABLE task_outputs (
 project_id text, task_id text, output_key text, document_id text NOT NULL, revision text NOT NULL,
 PRIMARY KEY(project_id,task_id,output_key), FOREIGN KEY(project_id,task_id) REFERENCES tasks,
 FOREIGN KEY(project_id,document_id,revision) REFERENCES document_revisions
);
