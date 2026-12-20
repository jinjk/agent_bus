# Protocol Schema

The canonical entity, queue, wire message (`agent_msg`), and persisted Markdown document (`task_md_file`) contracts use JSON Schema 2020-12 and are defined in `doc/schema/entities.schema.json` (mirrored to `schemas/entities.schema.json`).

- All core entity IDs are globally unique prefixed UUIDs: `project-<uuid>`, `module-<uuid>`, `role-<uuid>`, `worker-<uuid>`, `task-<uuid>`.
- `agent_msg` is the wire message format for both `role_message_queue` (`c-<project_id>.<module_id>.<role_id>`) and `task_message_queue` (`t-<task_id>`). Optional `action: "close"` signals releasing the runtime `task_message_queue` after completion while preserving persisted history.
- `task_md_file` (`<task_id>_<seq_number>.md`, sequence starting at `1000000`) is stored in MinIO under `<bucket>/<project_name>/<module_name>/<role_name>/<task_id>/`. There are no separate non-Markdown attachments.

`node schemas/generate.mjs` copies `entities.schema.json` to `schemas/` and `sdk/python/agentbus/schemas/`, regenerates `registry/internal/protocol/contracts_generated.go` and `sdk/python/agentbus/models_generated.py`, and writes the shared conformance vectors in `schemas/vectors/{valid,invalid}/`. Go and Python tests run the exact same vectors.

## Version 2

The root accepts one or more named logical records and an optional `schema_version` of `2.0`. Validate individual envelopes against `#/$defs/agent_msg`. API responses can include additional operational fields. A new document wrapper requires task identity. The parsed field definition also reads older files without task identity. Historical messages can omit message type, timestamp and parent.

Generate artifacts with `node schemas/generate.mjs`. The generator derives Python model fields, types and aliases from object definitions. JSON Schema validators enforce patterns and conditional requirements. See [routing and recovery](../doc/design/05-messaging-nats.md).
