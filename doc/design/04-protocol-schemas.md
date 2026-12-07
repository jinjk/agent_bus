# 04 — Protocol and Schemas

The language-neutral contract (design §5 and §6). Canonical entity, queue, message, and Markdown document definitions use JSON Schema 2020-12.

## 1. Persisted task Markdown document (`task_md_file`)

Each persisted message document is a `task_md_file`. No separate non-Markdown attachments exist in the system; each message may reference zero or more `task_md_file` documents in `agent_msg.files`.

- **Filename:** `<task_id>_<seq_number>.md`, where `<seq_number>` is allocated by a sequence service starting at `1000000` (for example, `task-55555555-5555-4555-8555-555555555555_1000000.md`).
- **Storage:** MinIO bucket `agent_bus`, relative `parent_dir` `<project_name>/<module_name>/<role_name>/<task_id>` (no leading `/`; uses entity names for readability). Full object key: `<project_name>/<module_name>/<role_name>/<task_id>/<task_id>_<seq_number>.md`.

### 1.1 Fields in `task_md_file` (`fields_in_md_file`)

| Field | Type | Required | Rules |
|---|---|---|---|
| `trace_id` | string | yes | Non-empty end-to-end collaboration trace identifier |
| `project_id` | string | yes | Globally unique `project-<uuid>` |
| `from` | object | yes | Endpoint `{"role_id": "role-<uuid>", "worker_id"?: "worker-<uuid>"}` |
| `to` | object | yes | Endpoint `{"role_id": "role-<uuid>", "worker_id"?: "worker-<uuid>"}` |
| `subject` | string | yes | Non-empty subject (e.g. queue subject or document title) |
| `history` | `agent_msg[]` | yes | Ordered list of prior `agent_msg` records for this task/document |
| `content` | string | yes | Markdown body content |

### 1.2 Parsing (all SDKs must match)

- The front matter is a YAML 1.2 **safe** subset: no anchors/aliases/custom tags, no duplicate keys, scalars restricted to string/number/bool/null, max depth and size limits.
- Round-trip rule: the body bytes are preserved exactly (line endings are not normalized), so checksums are stable.

## 2. Wire message (`agent_msg`)

Primary wire message format for both `role_message_queue` and `task_message_queue`.

```json
{
  "id": "66666666-6666-4666-8666-666666666666",
  "task_id": "task-55555555-5555-4555-8555-555555555555",
  "trace_id": "trace-001",
  "reply_to": "t-task-55555555-5555-4555-8555-555555555555",
  "from": {
    "worker_id": "worker-aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa",
    "role_id": "role-bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"
  },
  "to": {
    "role_id": "role-33333333-3333-4333-8333-333333333333"
  },
  "content": "Create an implementation plan for invoice PDF export.",
  "files": [
    "task-55555555-5555-4555-8555-555555555555_1000000.md"
  ]
}
```

| Field | Type | Required | Rules |
|---|---|---|---|
| `id` | string | yes | Standard hyphenated UUID |
| `task_id` | string | yes | Globally unique `task-<uuid>` |
| `trace_id` | string | yes | Non-empty trace identifier |
| `reply_to` | string | yes | Valid NATS queue subject (`c-...` or `t-...`) for replies |
| `from` | object | yes | `{"role_id": "role-<uuid>", "worker_id"?: "worker-<uuid>"}` |
| `to` | object | yes | `{"role_id": "role-<uuid>", "worker_id"?: "worker-<uuid>"}` |
| `content` | string | yes | Message body text |
| `action` | string | no | Optional control action: `"close"` releases the runtime `task_message_queue` (`t-<task_id>`) on task completion while preserving persisted history |
| `files` | string[] | no | Optional list of `task_md_file` filenames (`<task_id>_<seq_number>.md`) |

Messages are JSON with a maximum size of 64 KiB.

## 3. Identifier and subject rules

All entity IDs are globally unique prefixed UUIDs (legacy `PROJECT-001` / `TASK-2` / `M1:R1` IDs are retired):

| Identifier / Subject | Pattern | Notes |
|---|---|---|
| `project.id` | `^project-<uuid>$` | Globally unique |
| `module.id` | `^module-<uuid>$` | Globally unique, belongs to `project_id` |
| `role.id` | `^role-<uuid>$` | Globally unique |
| `worker.id` | `^worker-<uuid>$` | Globally unique instance of a role |
| `task.id` | `^task-<uuid>$` | Globally unique (no project ID needed in `t-<task_id>`) |
| `agent_msg.id` | `^<uuid>$` | Unique per message |
| `task_md_file.file_name` | `^task-<uuid>_[1-9][0-9]{6,}\.md$` | Sequence allocated starting at `1000000` |
| `role_message_queue.subject` | `^c-project-<uuid>\.module-<uuid>\.role-<uuid>$` | Role listening-dispatch subject |
| `task_message_queue.subject` | `^t-task-<uuid>$` | Per-task runtime subject |

All identifiers are token-safe (no `.`, `*`, `>` or whitespace) so they can be interpolated into NATS subjects without escaping.

## 4. Deliverables

- Canonical JSON Schema 2020-12 contract covering `project`, `module`, `role`, `worker`, `task`, `role_message_queue`, `task_message_queue`, `agent_msg`, and `task_md_file`
- Shared conformance vectors (`valid/` and `invalid/`) tested by Go and Python in CI
- Generated Pydantic models (Python SDK) and Go structs (registry)

## 5. Tasks (checklist)

- [ ] Finalize JSON Schema and conformance vectors for `agent_msg` and `task_md_file`
- [ ] Reference validator in Go (registry) and Python (SDK) with identical error codes
- [ ] Safe front-matter parser with a hostile-input test set (billion-laughs, huge numbers, duplicate keys, BOM, CRLF)
- [ ] Sequence-number allocation service for `<task_id>_<seq_number>.md` (starting at `1000000`)

**Done when:** the Go and Python validators agree on 100% of the vectors and enforce all prefixed-UUID and subject rules.
