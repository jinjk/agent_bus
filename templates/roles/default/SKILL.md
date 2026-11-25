# Task workspace

Each task has a private workspace at `{workspace}/{task_id}/`. The harness working directory is `doc/`; `input/` is its sibling.

- Read exact source revisions from `../input/{document_id}-{revision}.md`. Do not modify files in `input/`.
- Create and edit working files in the current `doc/` directory.
- Publish only intended results and attachments through the Agent Bus SDK. Local workspace files are not uploaded automatically.
- Use the task's exact input references; do not replace them with a document's latest revision.
