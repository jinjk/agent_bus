ALTER TABLE document_revisions ADD COLUMN attempt int;
ALTER TABLE document_revisions ADD FOREIGN KEY (project_id,task_id,attempt) REFERENCES task_attempts;
