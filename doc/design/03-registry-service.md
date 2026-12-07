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
| `POST /agents/{id}/heartbeat` | HTTP heartbeat fallback (the primary path is NATS, see §6) |
| `GET/PUT /roles/{role}` | Role definitions (admin) |
| `PUT /projects/{pid}/members/{agent}` | Assign an agent to the project with `{module_id, role, local_directory, permissions}`. An agent has one module-role per project; changing it replaces the membership and triggers NATS consumer provisioning. |
| `GET /projects/{pid}/members/me` | The caller's own module-role, role/project instructions, `max_concurrency`, effective permissions, durable names and `local_directory`. The SDK loads skills from repository templates initially. |
| `GET /projects/{pid}/members?module=&role=` | Discovery of participants and capabilities (principle 4) |

### Requirements, tasks
| Method + path | Purpose |
|---|---|
| `POST /projects/{pid}/requirements` | Create a trace, a root task and the reservation for the root document (D5) |
| `POST /projects/{pid}/tasks` | Create a task: `{trace_id, parent_task_id?, module_id?, assigned_role \| assigned_agent, inputs[], subject, deadline?, max_attempts?}`. If omitted, `module_id` inherits from a parent task or defaults to `default`. |
| `GET /projects/{pid}/tasks/{tid}` | State, attempts, result reference |
| `POST /projects/{pid}/tasks/{tid}/attempts` | Called by a worker on receipt (`task.accepted`). Returns an attempt number and a lease. 409 if the task is already running under a live lease or is terminal. |
| `POST .../attempts/{n}/progress` | Extends the lease (the progress ack) |
| `POST .../attempts/{n}/complete` | `{result: {id, revision}}`. Requires the result revision to be published. |
| `POST .../attempts/{n}/fail` | `{error, retryable}` |
| `POST /projects/{pid}/tasks/{tid}/cancel` | Cancel and emit `task.cancel` |

### Documents
| Method + path | Purpose |
|---|---|
| `POST /projects/{pid}/documents/reserve` | `{doc_type, document_id? (revision of an existing doc), previous_revision?, trace_id, task_id?}` → `{id, revision, upload: {entry_url, expires}, reservation_ttl}` |
| `POST /projects/{pid}/documents/{id}/revisions/{rev}/publish` | `{manifest}`: full front matter and entry checksum. The publish transaction is in §3. |
| `GET /projects/{pid}/documents/{id}/revisions/{rev}` | Metadata plus `download_url` (presigned GET) for the entry document. Never resolves "latest". |
| `GET /projects/{pid}/documents/{id}/current` | Explicit current published revision |
| `GET /projects/{pid}/documents/{id}/revisions` | Revision history with `previous_revision` links |
| `GET /projects/{pid}/documents/{id}/revisions/{rev}/lineage?direction=up\|down&depth=` | Ancestors (`up`) or dependents (`down`) |
| `GET /projects/{pid}/staleness?agent=&state=open` | Open stale items for an agent |
| `POST /projects/{pid}/staleness/dismiss` | Owner dismisses with a note |

### Planned worker-session operations (D14)

The module-role status view lists workers and their tasks with liveness, task lifecycle, reported activity and update timestamps. Rechecks return to the same bound local worker context.

### Ops
`GET /healthz`, `GET /readyz` (DB + NATS + S3 checks), `GET /metrics`.

## 3. Publish pipeline (the core flow)

Matches design §8 and the Reliability section. Three phases keep S3 and PostgreSQL consistent without a distributed transaction.

**Phase A — reserve** (`documents/reserve`), one DB transaction:
1. Authorize (`doc.publish` in the project; the author role is the caller's role in the project).
2. Allocate the next `<seq_number>` for the task (starting at `1000000`) from the sequence service so the filename is `<task_id>_<seq_number>.md`.
3. Insert the reserved `task_md_file` metadata row (`reserved_until = now() + TTL (default 1h)`).
4. Return a presigned PUT URL scoped to `s3://agent_bus/<project_name>/<module_name>/<role_name>/<task_id>/<task_id>_<seq_number>.md` (06 §3).

**Phase B — upload** (agent, directly to S3). No registry involvement. The document is invisible until committed in Phase C.

**Phase C — publish** (`.../publish`), keyed by `Idempotency-Key`:
1. Parse and validate `fields_in_md_file` (`trace_id`, `project_id`, `from`, `to`, `subject`, `history`, `content`) against the `task_md_file` schema (04 §1).
2. Verify the S3 object: HEAD the object, compare size and SHA-256 (via the stored checksum header, or by streaming if the backend lacks checksum support). Any mismatch → 422 and the reservation stays open for retry.
3. **Single DB transaction:**
   - mark the `task_md_file` published (set checksum, size, `published_at`)
   - persist the associated `agent_msg` record and update task state
   - publish the `agent_msg` referencing `<task_id>_<seq_number>.md` in `files` to `c-<project_id>.<module_id>.<role_id>` or `t-<task_id>`
4. Respond `201` with the final `task_md_file` reference. A repeated request with the same idempotency key returns the stored response.

The notification is emitted only from the outbox, i.e. after the commit, and only because the objects were verified before the commit.

## 4. Task engine

State machine (guards enforced in `tasks` and mirrored by DB trigger):

```text
created ──(inputs all published)──► pending ──(attempt started)──► running ──► completed
   │                                   │                              │  ├──► failed (retries exhausted)
   └────────────── cancel ─────────────┴──────────────────────────────┘  └──► pending (retry; attempt++)
                                  any non-terminal ──► cancelled
```

- **Creation:** validate the target `role_id` has at least one worker in the module, allocate `task-<uuid>`, and dispatch the initial `agent_msg` to `c-<project_id>.<module_id>.<role_id>` with `reply_to: t-<task_id>`.
- **Attempts:** `POST attempts` verifies the caller's `role_id` and `worker_id`, records the active attempt lease, and transitions the task to `running`. If a redelivered `agent_msg` arrives for a `running` task with a live lease held by another worker, return 409 and the SDK acks and drops the message. If the same worker retries, return the existing attempt (idempotent).
- **Timeout sweeper** (every 15 s, `SKIP LOCKED`): attempts past their lease become `timed_out`. If retries remain, move back to `pending` and redeliver with backoff. Otherwise mark `failed` and notify on `reply_to`.
- **Completion:** marks the task `completed`, persists the final `agent_msg` (and any `task_md_file` references) on `t-<task_id>`, and the client sends `agent_msg` with `action: "close"` to release the runtime `t-<task_id>` queue.
- **Cancellation:** marks the task `cancelled`, sends `agent_msg` with `action: "close"` on `t-<task_id>` to stop execution and release the runtime queue, and ends the live attempt as `cancelled`.
- **Deadline:** a task past `deadline` is failed by the sweeper (non-retryable).

## 5. Staleness (design §5.4)

Runs inside the publish transaction when the new revision has a `previous_revision`:
1. Recursive reverse traversal (02 §4) from all older revisions of the document.
2. Exclude dependents that already depend on the new revision or a newer one.
3. Upsert `document_staleness(state='open')` for each affected revision.
4. For each affected revision's owner agent, emit one `inference.dependency.changed` event with `{stale: {id, revision}, caused_by: {id, revision}, path_length}`. The event goes to `project.{pid}.agent.{owner}.message` and the trace event subject.
5. Nothing is regenerated or rewritten. Old revisions stay valid. When an agent publishes a revision whose `history` includes the new source, matching staleness rows move to `resolved`.

## 6. Heartbeat and registration over NATS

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
