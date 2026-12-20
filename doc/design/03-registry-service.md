# 03 — Registry Service (Go, REST)

Authoritative metadata and identity plane. One binary `registryd` with internal modules, plus the `busctl` admin CLI. Stateless apart from PostgreSQL, so it can run as multiple replicas (the outbox relay and sweepers coordinate via `FOR UPDATE SKIP LOCKED` / advisory locks).

## 1. Module layout (`registry/internal`)

| Module | Responsibility |
|---|---|
| `api` | HTTP router (chi), request validation from OpenAPI, error model, auth middleware, idempotency middleware |
| `store` | SQL queries, transaction helpers |
| `tasks` | Task creation, readiness (fan-in), claim/attempt tracking, state machine, timeout sweeper, cancellation |
| `publish` | Reserve → verify → commit pipeline for document revisions |
| `staleness` | Reverse traversal on publish, staleness rows, `inference.dependency.changed` events |
| `outbox` | Relay from `outbox` table to JetStream |
| `reconcile` | Orphan upload cleanup, abandoned reservations, interrupted-publication recovery |
| `auth` | Credential verification, permission resolution (agent × project × role) |
| `natsx` | NATS client wrapper: heartbeat subscription, JetStream publish with MsgId, consumer provisioning |
| `s3x` | S3 client wrapper: presign, head, delete, conditional put |

## 2. REST API (v1, all under `/v1`)

Errors use RFC 7807 problem+json with a stable `code` field. Mutating calls accept `Idempotency-Key`. List endpoints use cursor pagination. `openapi.yaml` is written first (M0) and request/response types are generated from it.

### Projects and directories
| Method + path | Purpose |
|---|---|
| `POST /projects` | Create (admin). Also creates `project_details` and provisions the NATS consumers for its roles. |
| `GET /projects/{pid}` / `PATCH` | Read / update details, configuration, repository URL |
| `GET /projects/{pid}/directory` | Shared S3 prefix plus the caller's own `local_directory` mapping |

### Agents, roles, membership
| Method + path | Purpose |
|---|---|
| `POST /agents`, `GET /agents/{id}` | Admin registration; read an agent and its capabilities |
| `POST /agents/{id}/heartbeat` | HTTP heartbeat used by the SDK |
| `GET/PUT /roles/{role}` | Role definitions (admin) |
| `PUT /projects/{pid}/members/{agent}` | Assign an agent to the project with `{module_id, role, local_directory, permissions}`. An agent has one module-role per project; changing it replaces the membership and triggers NATS consumer provisioning. |
| `GET /projects/{pid}/members/me` | The caller's own module-role, role/project instructions, `max_concurrency`, effective permissions, durable names and `local_directory`. The SDK loads skills from repository templates initially. |
| `GET /projects/{pid}/members?module=&role=` | Discovery of participants and capabilities (principle 4) |

### Tasks, messages and worker recovery

These routes are relative to `/v1/projects/{pid}`. See the [OpenAPI contract](../../registry/openapi.yaml) and the [registry router](../../registry/internal/api/api.go).

| Method and path | Purpose |
|---|---|
| `POST /tasks`, `GET /tasks/{tid}` | Create a task for a module and role, then inspect its binding, attempts and publication state. |
| `POST /tasks/{tid}/attempts` | Claim or resume work. On resume the response includes replies in the original request order. |
| `POST /tasks/{tid}/attempts/{n}/session` | Persist an opaque session reference for recovery. |
| `POST /tasks/{tid}/attempts/{n}/wait` | Atomically send 1–32 requests and park the active attempt. The timeout defaults to 3600 seconds and accepts 1–604800 seconds, bounded by the task deadline. |
| `POST /tasks/{tid}/messages` | Send a message or reply to the parent named by `in_reply_to`. The registry validates endpoints and the parent's stored return address. |
| `GET /inbox`, `POST /inbox/{mid}/ack` | Read addressed messages and bound pending work. Acknowledge a processed message. |
| `GET /tasks/{tid}/history` | Read the ordered communication history. |
| `POST /tasks/{tid}/attempts/{n}/progress`, `…/complete`, `…/fail` | Renew, complete or fail an active attempt. |
| `POST /tasks/{tid}/cancel` | Cancel work and close unresolved waits. |

The original recheck operations remain separate. See [worker sessions and rechecks](../tasks/done/worker-sessions-and-rechecks.md).

### Ops
`GET /healthz`, `GET /readyz` (DB + NATS + S3 checks), `GET /metrics`.

## 3. Task Markdown publication

Under `/v1/projects/{pid}/tasks/{tid}/files`, the SDK uses `POST /reserve`, `POST /{file_name}/uploads`, a signed PUT to storage and `POST /{file_name}/publish`. Readers use `GET /{file_name}` for published metadata and a signed download. See the [upload and verification flow](06-artifact-storage.md#3-upload-flow-agent-side-driven-by-the-sdk).

A worker can pass `final_attempt` on publication. The registry verifies the active attempt and records the final file atomically with publication. A second final file is rejected. Sending a message referencing the file and completing the task are separate operations.

## 4. Task engine

```text
pending → running → completed
             ├──→ pending (retry)
             ├──→ waiting → pending (all replies received)
             └──→ waiting_for_recheck → pending (recheck answered)
```

The first authorized claim binds the worker. A parked attempt releases the execution slot. A successful wait queues a new attempt for that worker. Timeout or an error reply fails a wait, and cancellation closes any unresolved waits. Terminal tasks cannot resume. See [delivery and recovery](05-messaging-nats.md#3-waiting-and-recovery) for the outbox and inbox behavior.

## 5. Staleness (design goal, §5.4)

Runs inside the publish transaction when the new revision has a `previous_revision`:
1. Recursive reverse traversal (02 §4) from all older revisions of the document.
2. Exclude dependents that already depend on the new revision or a newer one.
3. Upsert `document_staleness(state='open')` for each affected revision.
4. For each affected revision's owner agent, emit one `inference.dependency.changed` event with `{stale: {id, revision}, caused_by: {id, revision}, path_length}`. The event goes to `project.{pid}.agent.{owner}.message` and the trace event subject.
5. Nothing is regenerated or rewritten. Old revisions stay valid. When an agent publishes a revision whose `history` includes the new source, matching staleness rows move to `resolved`.

## 6. Heartbeat and registration over NATS (proposed)

- The registry subscribes to Core NATS `registry.agent.heartbeat` (queue group `registry`). Payload: `{agent_id, load, ts}`. Updates are batched (flush every 5 s) into `agents.last_heartbeat`.
- A sweeper marks agents `offline` after 3 missed intervals (default 10 s interval, 30 s threshold).
- `registry.agent.register` / `.unregister` are Core NATS request/reply wrappers over the same logic as REST and exist for SDK convenience. REST remains the source of truth.
- An agent's `status`/`last_heartbeat` is advisory only. It never gates task delivery (JetStream does that).

## 7. Outbox relay (`outbox` module)

- Loop: `SELECT ... WHERE status='pending' AND next_attempt_at<=now() ORDER BY created_at LIMIT 100 FOR UPDATE SKIP LOCKED`, then publish each with `js.PublishMsg` using header `Nats-Msg-Id = event_id` and wait for the PubAck. Then mark `published`. On error: `attempts++`, exponential backoff, and `dead` after N attempts (alert metric).
- Wake-up via Postgres `LISTEN/NOTIFY` on insert, with a 1 s poll fallback.
- Per-subject ordering: publish in `created_at` order within a batch. The relay does not promise global ordering. Consumers must not depend on it (they reference exact revisions).
- Duplicates are possible (relay crash between publish and mark) and are absorbed by JetStream's dedup window and consumer idempotency.

## 8. Reconciler (`reconcile` module, every 5 min)

- Reservations past `reserved_until` and still `reserved` → `abandoned`. Delete their S3 objects (staging keys and the reserved storage ID's object keys).
- Orphan scan: list S3 keys under `documents/` that have no `document_revisions` row (or an `abandoned` one) older than a grace period → delete, and report the count in a metric.
- Interrupted publication: a revision with `status='published'` but missing objects (should be impossible) → raise an alert, never repair automatically.
- Outbox `dead` rows surfaced via metric and an admin endpoint for manual replay.

## 9. `busctl` admin CLI

`migrate`, `bootstrap` (streams, bucket), `seed-dev`, `create-project`, `add-agent`, `assign-role`, `issue-creds` (registry token + NATS creds), `revoke-creds`, `outbox replay <event_id>`, `reconcile --dry-run`.

## 10. Tasks (checklist)

- [ ] `openapi.yaml` and generated server stubs/types (M0)
- [ ] Config, logging (slog JSON), DB pool, graceful shutdown
- [ ] Auth middleware and permission resolver (08)
- [ ] Idempotency middleware (table + request-hash conflict detection → 422)
- [ ] Projects/agents/roles/membership endpoints (M2)
- [ ] Task engine, state machine, sweeper, cancellation (M2)
- [ ] Reserve / publish pipeline with S3 verification (M3)
- [ ] Lineage and staleness endpoints (M3)
- [ ] Outbox relay and NATS provisioning on membership changes (M4)
- [ ] Heartbeat subscriber and offline sweeper (M2/M4)
- [ ] Reconciler (M3/M7)
- [ ] Unit tests per module, API tests against a real Postgres (testcontainers), full integration in 09

**Done when:** the publish endpoint is idempotent under 50 concurrent identical requests, and a crash injected at each step of §3 never leaves a visible half-published revision.
