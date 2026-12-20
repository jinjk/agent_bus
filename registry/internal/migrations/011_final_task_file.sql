-- A worker can publish many intermediate files but mark only one final result.
ALTER TABLE tasks ADD COLUMN result_file_name text REFERENCES task_md_files(file_name);
