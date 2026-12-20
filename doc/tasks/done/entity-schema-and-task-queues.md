# Entity schema, listening-dispatch queues, and task Markdown storage

**Completed and verified.** The [v2 conversation record](durable-conversations.md) covers the subsequent schema and delivery changes. The [test record](test-run-isolation.md) covers the live Compose suite. The plan below uses the deployed bucket name and separates logical addresses from JetStream filters.

## Scope

Migrate the registry, protocol schemas, NATS messaging, MinIO storage, Python SDK, and harness from the v1 protocol (`envelope.v1`, `document.frontmatter.v1`, `PROJECT-001`/`TASK-n`/`M1:R1`, `document_attachments`) to the canonical data structure in [entities.schema.json](../../schema/entities.schema.json):

- **Prefixed-UUID identifiers and entities:** Use globally unique IDs `project-<uuid>`, `module-<uuid>`, `role-<uuid>`, `worker-<uuid>`, and `task-<uuid>`. Persist `project` (`creator`), `module` (`creator`, `project_id`), `role`, `worker` (`role_id`, `module_id`, `project_id`, `workspace_path`), and `task` (`labels`, `role_id`, `worker_id`, `workspace_path`, `agent_session_id`, `next_file_seq`).
- **Unified wire message (`agent_msg`):** Replace `envelope.v1` and `events/*.v1.json` with `agent_msg` (`id`, `task_id`, `trace_id`, `reply_to`, `from`, `to`, `content`, optional `action: "close"`, optional `files`).
- **Task Markdown files (`task_md_file`) without attachments:** Replace `document.frontmatter.v1` and drop `document_attachments` / `child_files` / `{storage_id}.files/` for now. Name files `<task_id>_<seq_number>.md` using a sequence service starting at `1000000`, carrying `fields_in_md_file` (`trace_id`, `project_id`, `from`, `to`, `subject`, `history`, `content`).
- **Listening–dispatch NATS queues:**
  - `role_message_queue` on `c-<project_id>.<module_id>.<role_id>` (`ROLE_QUEUES` stream, `c.*.*.*`) for incoming role requests, isolating task traffic from internal NATS subjects.
  - `task_message_queue` on `t-<task_id>` (`TASK_QUEUES` stream, `t.*`) created when a new task starts, used for ongoing req/resp via `reply_to`, and released when the registry publishes `agent_msg` with `action: "close"`. Messages and `task_md_file` history remain persisted after the runtime queue is destroyed.
- **Readable name-based paths (local and MinIO):**
  - Local worker workspace: `<project_name>/<module_name>/<role_name>`.
  - Local task workspace: `<worker.workspace_path>/<task_id>`.
  - MinIO (`agent-bus` bucket, no leading `/`): `<project_name>/<module_name>/<role_name>/<task_id>/<task_id>_<seq_number>.md`.

Logical addresses stay in messages and history. The registry maps the leading `c-` and `t-` to `c.` and `t.` on the wire. See [routing](../../design/05-messaging-nats.md#1-routing).

## Design references

- [Canonical entity & messaging schema](../../schema/entities.schema.json)
- [Architecture and target terminology](../../design/agent-message-bus-design.md)
- [Implementation overview and D1–D17](../../design/00-overview.md)
- [Infrastructure (object storage)](../../design/01-infrastructure.md)
- [Registry data model](../../design/02-registry-data-model.md)
- [Registry service](../../design/03-registry-service.md)
- [Protocol and schemas](../../design/04-protocol-schemas.md)
- [NATS messaging](../../design/05-messaging-nats.md)
- [Artifact storage](../../design/06-artifact-storage.md)
- [Agent SDK and harness](../../design/07-agent-sdk.md)
- [Security and ACLs](../../design/08-security-observability.md)
- [PoC and testing](../../design/09-poc-and-testing.md)
- [Working notes and decision log](../../design/queue-message-workspace-storage.md)

## Implementation steps

1. **Migrate protocol schemas and codegen.** Replace `schemas/document.frontmatter.v1.json`, `schemas/envelope.v1.json`, and `schemas/events/*.v1.json` with `entities.schema.json` (and updated `schemas/generate.mjs` + conformance vectors under `schemas/vectors/{valid,invalid}/`). Regenerate Go validators/embedded contracts and Python Pydantic models.
2. **Migrate PostgreSQL schema and registry API.** Add a forward-only SQL migration for prefixed-UUID `projects`, `modules`, `roles`, `workers`, `tasks` (`labels`, `workspace_path`, `agent_session_id`, `next_file_seq` starting at `1000000`), `task_md_files`, and `messages`; drop `document_attachments`. Implement the sequence-number allocation endpoint/service and update reserve/publish/get endpoints and `registry/openapi.yaml`.
3. **Migrate MinIO storage layout.** Switch the default bucket to `agent-bus` and build keys as `<project_name>/<module_name>/<role_name>/<task_id>/<task_id>_<seq_number>.md` (no leading `/`, no `.files/` attachment keys). Preserve checksum verification and `If-None-Match: *` immutability.
4. **Implement listening–dispatch NATS queues and ACLs.** Update `deploy/nats/streams.json` and `registry/internal/natsx/` to provision `ROLE_QUEUES` (`c.*.*.*`) and `TASK_QUEUES` (`t.*`). Support creating `t-<task_id>` on new tasks and releasing the runtime queue upon `agent_msg` with `action: "close"` without deleting persisted `messages` or `task_md_files`. Update NATS ACL generation (`busctl acl`).
5. **Update Python SDK and harness.** Update `sdk/python/agentbus/` (`BusClient`, `ArtifactClient`, workspace manager, `worker.py`) and `harness/agentbus_harness/` (`runner.py`, MCP tools) to use `agent_msg`, `task_md_file`, `c-`/`t-` queues, `action: "close"`, and `<project_name>/<module_name>/<role_name>/<task_id>` local workspaces; remove `child_files` / `fetch_file` attachment handling.
6. **Update tests, PoC, and status.** Update Go unit/contract tests, Python SDK tests, integration tests (`tests/integration/`), `examples/poc/demo.py`, and [doc/design/status.md](../../design/status.md) to cover the rewritten PoC and failure scenarios (09 §2–§3).

## Acceptance criteria

- All entity IDs conform to `project-<uuid>`, `module-<uuid>`, `role-<uuid>`, `worker-<uuid>`, and `task-<uuid>`, validated identically by Go and Python against `entities.schema.json` and shared conformance vectors.
- `ROLE_QUEUES` (`c.*.*.*`) captures only `c.<project_id>.<module_id>.<role_id>` role requests and never captures JetStream internal subjects (`_INBOX.>`, `$JS.>`, `registry.>`).
- Receiving a new task on `c-<project_id>.<module_id>.<role_id>` creates/binds `t-<task_id>` for ongoing `agent_msg` req/resp via `reply_to`; sending `agent_msg` with `action: "close"` releases the runtime `t-<task_id>` queue while persisted `messages` and `task_md_files` remain queryable.
- Concurrent uploads for the same `task_id` receive strictly monotonic sequence numbers starting at `1000000` (`<task_id>_1000000.md`, `<task_id>_1000001.md`, …) with no overwrites or collisions.
- `task_md_file` objects are stored in MinIO at `s3://agent-bus/<project_name>/<module_name>/<role_name>/<task_id>/<task_id>_<seq_number>.md` with verified SHA-256 checksums, and no `document_attachments` or `.files/` paths are created.
- Local workspaces use `<project_name>/<module_name>/<role_name>` for workers and `<worker.workspace_path>/<task_id>` for tasks, fetching only files referenced in `agent_msg.files`.
- `go test ./...`, `pytest sdk/python/tests`, and the PoC / integration scenarios pass end to end.

## Deferred

- Re-introducing non-Markdown binary attachments (only if a concrete use case requires them later).
- Migrating or backfilling legacy v1 data (`PROJECT-001`, `TASK-n`, `storage_layout = legacy`) in place.
- Go and Java SDK implementations of the new schema.
