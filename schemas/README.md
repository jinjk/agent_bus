# Protocol Schema

The canonical entity, queue, wire message (`agent_msg`), and persisted Markdown document (`task_md_file`) contracts use JSON Schema 2020-12 and are defined in `doc/schema/entities.schema.json` (mirrored to `schemas/entities.schema.json`).

- All core entity IDs are globally unique prefixed UUIDs: `project-<uuid>`, `module-<uuid>`, `role-<uuid>`, `worker-<uuid>`, `task-<uuid>`.
- `agent_msg` is the wire message format for both `role_message_queue` (`c-<project_id>.<module_id>.<role_id>`) and `task_message_queue` (`t-<task_id>`). Optional `action: "close"` signals releasing the runtime `task_message_queue` after completion while preserving persisted history.
- `task_md_file` (`<task_id>_<seq_number>.md`, sequence starting at `1000000`) is stored in MinIO under `agent_bus/<project_name>/<module_name>/<role_name>/<task_id>/`. There are no separate non-Markdown attachments.

`node schemas/generate.mjs` copies `entities.schema.json` to `schemas/` and `sdk/python/agentbus/schemas/`, regenerates `registry/internal/protocol/contracts_generated.go` and `sdk/python/agentbus/models_generated.py`, and writes the shared conformance vectors in `schemas/vectors/{valid,invalid}/`. Go and Python tests run the exact same vectors.
