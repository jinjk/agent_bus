# 04 — Protocol and Schemas

The language-neutral contract (design §5 and §6.4). Lives in `schemas/` and is consumed by the registry (validation), the SDKs (generation/validation), and the tests (vectors). `schema_version` starts at `"1.0"` and is independent of document revisions.

## 1. Versioned inference document

File `result.md` = YAML front matter + Markdown body.

### 1.1 Front-matter fields (schema 1.0)

| Field | Type | Required | Rules |
|---|---|---|---|
| `schema_version` | string | yes | `"1.0"`. Unknown major → reject. Unknown minor → accept and preserve. |
| `id` | string | yes | Logical doc ID, pattern in §3 |
| `revision` | string | yes | `R{n}`, n ≥ 1 |
| `trace_id` | string | yes | `T{n}` |
| `project_id` | string | yes | Must equal the project in the URL / subject |
| `task_id` | string | no | Required for every non-root document (D5) |
| `from` | string | yes | Author role. Must equal the caller's single role in the project (D12). The authenticated agent ID is injected by the registry in metadata and must match the caller. |
| `to` | string[] | yes | May be empty. Entries: `role` or `agent:<id>` (D3). Informational only (D4). |
| `subject` | string | yes | 1–200 chars |
| `history` | `{id, revision}[]` | yes | May be empty. Must be published revisions of the same project (and trace, D8). Unique entries. No self-reference. |
| `previous_revision` | string | no | Required when revision ≠ R1. Must equal the current published revision (D2). |
| `child_files` | (string \| descriptor)[] | yes | May be empty. Descriptor: `{path, content_type?, size?, sha256?}` |
| `created_at` | RFC 3339 | no | Informational. The registry's `published_at` is authoritative. |

`additionalProperties: true` with an `x-` prefix convention for extension fields. These are stored and passed through but ignored.

### 1.2 Body

Markdown after the closing `---`. Limits: 1 MiB (configurable). The registry stores and checksums the whole file and never interprets the body.

### 1.3 Attachment rules

- `child_files` paths are relative to the document package's `{storage_id}.files/` prefix (design §7). No absolute paths, no `..`, no backslashes, no empty or dot segments, NFC-normalized, ≤ 255 bytes per segment, case-sensitive unique.
- The manifest at publish time lists every attachment with size and sha256. The registry rejects publish if the uploaded set differs from the declared set.
- Limits: max file count (default 100) and max size per file / per revision (project config).

### 1.4 Parsing (all SDKs must match)

- The front matter is a YAML 1.2 **safe** subset: no anchors/aliases/custom tags, no duplicate keys, scalars restricted to string/number/bool/null, max depth and size limits. The file must start with `---\n` and have exactly one front-matter block.
- Version numbers and IDs are always quoted strings (`"1.0"` must not become a float).
- Round-trip rule: the body bytes are preserved exactly (line endings are not normalized), so checksums are stable.

## 2. Message envelope (JSON)

Carried on NATS. References documents and never embeds them (design §6).

```json
{
  "protocol_version": "1.0",
  "message_id": "MSG-…",            // UUIDv7 recommended; unique, used for dedup
  "type": "inference.request",
  "project_id": "PROJECT-001",
  "module_id": "billing",
  "trace_id": "T1",
  "task_id": "TASK-001",
  "attempt": 1,
  "from": {"agent_id": "mgr-1", "role": "manager"},
  "to": {"role": "planner"},          // or {"agent_id": "..."}
  "document": {"id": "M1", "revision": "R1"},
  "in_reply_to": null,
  "created_at": "2026-11-23T06:37:32Z",
  "deadline": null,
  "delegation_depth": 1,
  "max_attempts": 3,
  "payload": {}                       // type-specific, schema per type
}
```

The envelope may use `from`/`to` as the design's shorthand strings in examples. The canonical wire form is the structured object above. The doc keeps parity via a documented mapping.

`module_id` identifies the module for a task. It is present on new registry events; legacy default-module deliveries may omit it and are interpreted as `default`.

### 2.1 Message types (initial set, each with `events/<type>.v1.json`)

| Type | Kind | Delivered via | Payload |
|---|---|---|---|
| `inference.request` | executable | work stream, role or agent subject | `{subject, input_refs[]}` |
| `inference.completed` | informational | agent subject of requester | `{result: {id, revision}}` |
| `inference.dependency.changed` | informational | agent subject of owner and event subject | `{stale, caused_by, path_length}` |
| `result.published` | informational | `project.{p}.event.result.published` | `{document, recipients[]}` |
| `task.accepted` | informational | event subject | `{attempt, agent_id}` |
| `task.progress` | informational | event subject (Core or JS) | `{attempt, percent?, note?}` |
| `task.failed` | informational | agent subject of creator | `{attempt, error, retryable, final}` |
| `task.cancel` | executable | agent subject of executor | `{reason}` |
| `agent.register` / `agent.heartbeat` | operational | Core `registry.agent.*` | see 03 §6 |

Rules: `document` is mandatory for `inference.*` and `result.published`. `in_reply_to` is mandatory for `inference.completed` and `task.failed`. The `to` form is validated against the subject it is published on. A worker treats `to.role` on an `inference.request` as an assertion: it must equal the role of the worker's membership, otherwise the message is terminated and the task failed (05 §4). An agent-addressed request needs no role, because the agent has exactly one role in the project (D12). The envelope is JSON with a maximum size of 64 KiB.

### Planned task-recheck messages (D14)

Reuse the required envelope `task_id` for the affected task. The recheck references the triggering dispatch in `in_reply_to`; the response references the recheck message. Route to the original sender's task session when available, otherwise to the sender's durable inbox. Define and version new event types before rolling out the feature: existing validators reject unknown event types. This does not change document front matter.

## 3. Identifier rules

| ID | Pattern | Allocated by |
|---|---|---|
| `project_id` | `^[A-Za-z0-9][A-Za-z0-9_-]{0,62}$` | Admin |
| `agent_id`, `role` | `^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$` | Admin |
| `document id` | `^[A-Z]{1,3}[0-9]+$` (type prefix + sequence) | Registry |
| `revision` | `^R[1-9][0-9]*$` | Registry |
| `trace_id` | `^T[1-9][0-9]*$` | Registry |
| `task_id` | `^TASK-[0-9]+$` | Registry |
| `message_id` | UUID (v7 preferred) with optional `MSG-` prefix | Sender |

All of these are token-safe: they contain no `.`, `*`, `>` or whitespace, so they can be embedded in NATS subjects without escaping. A single shared validator (and test vectors) per language prevents subject injection.

## 4. Deliverables

- `schemas/document.frontmatter.v1.json`, `schemas/envelope.v1.json`, `schemas/events/*.v1.json` (JSON Schema 2020-12)
- `schemas/vectors/valid/*` and `schemas/vectors/invalid/*`: complete `.md` and `.json` samples, including the design's M1:R1, P1:R1 and P1:R2 examples (the valid set), and one invalid case per rule above (traversal path, duplicate history, float version, unknown major, etc.). Each invalid vector has a sibling `.expect` file naming the error code.
- `schemas/README.md`: compatibility policy (additive within a major, new major = new subject/stream version), and mapping between design shorthand and wire form
- Per-language conformance test that runs the same vectors (Python and Go in CI)
- Pydantic/dataclass models for the Python SDK and Go structs generated from the schemas (no hand-copied types)

## 5. Tasks (checklist)

- [ ] Write the JSON Schemas and vectors (M0)
- [ ] Reference validator in Go (registry) and Python (SDK) with identical error codes
- [ ] Safe front-matter parser with a hostile-input test set (billion-laughs, huge numbers, duplicate keys, BOM, CRLF)
- [ ] Path normalizer for `child_files`
- [ ] Doc: wire-form vs design shorthand mapping

**Done when:** the Go and Python validators agree on 100% of the vectors, and the three design examples parse as valid.
