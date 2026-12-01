# Implementation Plan — Overview

Source: [agent-message-bus-design.md](agent-message-bus-design.md) (baseline v0.2).
This plan turns the design into buildable work. Each component has its own file.

See [implementation status](status.md) for what is runnable and [change plans](../tasks/changes/README.md) for upcoming work.

| File | Component |
|---|---|
| [01-infrastructure.md](01-infrastructure.md) | NATS/JetStream, MinIO, PostgreSQL, local dev stack |
| [02-registry-data-model.md](02-registry-data-model.md) | PostgreSQL schema, migrations, constraints, queries |
| [03-registry-service.md](03-registry-service.md) | Go REST service, task engine, outbox relay, staleness, reconciler |
| [04-protocol-schemas.md](04-protocol-schemas.md) | Document front matter + message envelope schemas, ID rules, conformance vectors |
| [05-messaging-nats.md](05-messaging-nats.md) | Subjects, streams, consumers, delivery semantics |
| [06-artifact-storage.md](06-artifact-storage.md) | S3 layout, upload/download, checksums, presigned access |
| [07-agent-sdk.md](07-agent-sdk.md) | Python SDK first, then Go/Java; harness runner and task-scoped MCP server |
| [08-security-observability.md](08-security-observability.md) | AuthN/Z, ACLs, TLS, logging, metrics |
| [09-poc-and-testing.md](09-poc-and-testing.md) | Test strategy, PoC scenario, failure-injection tests |

## 1. Decisions taken to unblock implementation

The design's section 11 lists open decisions. The plan resolves them with the defaults below, so work can start. D12 and D13 come from the v0.2 design review.
Each is cheap to revisit because it is isolated behind the registry API or the schema version.

| # | Open item | Default chosen |
|---|---|---|
| D1 | ID allocation | The registry allocates IDs per project: documents `{prefix}{n}` (M1, P1, D1…), revisions `R{n}`, traces `T{n}`, tasks `TASK-{n}`. Prefix comes from the document type. Internal PKs are bigint/UUID; human IDs are unique per project. |
| D2 | Revision concurrency | Optimistic. A publish must name `previous_revision`; the registry rejects it with 409 unless it equals the current revision. Revision numbers are allocated on reservation, under a row lock on `documents`. |
| D3 | Recipient syntax | `to[]` entries are strings: bare `planner` = role (the default, principle 3), `agent:<agent_id>` = specific agent. The prefix keeps role names and agent IDs from colliding. |
| D4 | Informational vs executable | Only `inference.request` (and `task.cancel`) are executable and go through the work-queue stream. `result.published`, `inference.dependency.changed` and `task.*` are informational events. A document's `to` is metadata; delivery happens only through a task or event. |
| D5 | Must results belong to a task? | Yes, except root requirements. A human/manager root requirement is created via `POST /projects/{id}/requirements`, which creates a trace plus an implicit root task of kind `root` (already completed). |
| D6 | Fan-in / dependencies | Tasks carry `task_inputs` (required document refs). The registry holds a task in `created` until all inputs are published, then moves it to `pending` and emits the request. The bus does not enforce this. |
| D7 | Downstream delegation | Any agent with the `task.create` permission delegates by creating a task. Completion goes to the requester; routing onward is a separate create-task call. `delegation_depth` is limited (default 5, per-project config). |
| D8 | Trace semantics | A new requirement family gets a new trace. A revision keeps the trace. Cross-trace `history` references are rejected in schema 1.0 (flagged as a policy gate). |
| D9 | Stale policy | The registry flags dependents and notifies owners. It never auto-regenerates or re-points references. Staleness is cleared by the owner publishing a new revision that cites the newer source, or by an explicit `dismiss`. |
| D10 | Auth model | Per-agent API credential for the registry (bearer token). Per-agent NATS credentials with subject ACLs generated from memberships. Agents never hold S3 keys; they use short-lived presigned URLs issued by the registry. |
| D11 | Language split | The registry is Go. The SDK is Python first (reference), then Go, then Java. JSON Schema is the language-neutral source of truth. |
| D12 | Roles, workers and runners | An agent holds exactly one module-role per project (`project_members` is unique on project and agent). The authorized client hosts local worker contexts for that membership up to `max_concurrency`; each context is bound to at most one executing task. A participant needing several roles in a project registers one agent ID per role. |
| D13 | Agent harness integration | [OpenCode is the first planned real adapter](../tasks/changes/opencode-harness-adapter.md). Harnesses are driven by a runner built on the SDK; the model reaches the platform only through a task-scoped MCP server and never through the bus. The runner decides completion from registry state. Role instructions and configured skills are made available to the harness; each new task gets its own conversation (07 §3). |
| D14 | Worker sessions and rechecks | A bound task retains its worker and its own session. One task executes at a time per worker; a recheck parks that session and releases the slot. A reply is routed by task ID and queues resumption. A replacement runner for the same worker can recover recorded history. Role status lists each worker and its tasks. See the [design](agent-message-bus-design.md#44-worker-sessions-and-rechecks-planned) and [implemented scope](status.md). |
| D15 | Module hierarchy | `project.module.role.worker.task <--> agent session`. A module groups roles for one area of work within a project. Each membership has one module-role; task and artifact records retain the module. See [target terminology](agent-message-bus-design.md#target-terminology). |
| D16 | Role skills and task workspace | Repository `templates/` supplies role skills initially, with module-role and role-specific overrides. The SDK creates `{workspace}/{task_id}/doc` and `input`; exact Markdown revisions are copied to read-only `input/`. MinIO remains immutable artifact storage, not the live workspace. Skill provisioning/versioning in MinIO is deferred. |
| D17 | Module-role queue dispatch | The durable work subject is `{project_id}.{module_id}.{role_id}`. It omits worker and task tokens. The authorized Agent Bus client dispatches to local worker contexts under `max_concurrency`, while the registry binds retries to the same context. Legacy project-role deliveries remain consumable for the default module during migration. |

## 2. Repository layout

```text
agent_bus/
├── doc/
│   ├── design/              # architecture, component designs, implementation status
│   └── tasks/
│       ├── changes/         # active change plans
│       └── done/            # completed change plans
├── deploy/                  # docker-compose, nats.conf, minio bootstrap, .env.example
├── schemas/                 # JSON Schema 2020-12 + conformance vectors (shared by all languages)
│   ├── document.frontmatter.v1.json
│   ├── envelope.v1.json
│   ├── events/*.v1.json
│   └── vectors/{valid,invalid}/
├── registry/                # Go module
│   ├── cmd/registryd/
│   ├── cmd/busctl/          # admin CLI: migrate, bootstrap, create-project, issue-creds
│   ├── internal/{api,store,migrations,tasks,publish,staleness,outbox,reconcile,auth,natsx,s3x,config}
│   └── openapi.yaml
├── sdk/
│   ├── python/              # reference implementation
│   ├── go/
│   └── java/
├── harness/                 # agentbus-runner, agentbus-mcp, per-harness adapters (Python, on the SDK)
└── examples/poc/            # manager / planner / reviewer demo agents
```

## 3. Milestones and ordering

Design phases 1–4 map to the milestones below. Contracts come first (schemas and OpenAPI), so SDK and registry work can proceed in parallel.

```text
M0 Contracts ──► M1 Infra ──► M2 Registry core ──► M3 Publish pipeline ──► M5 SDK (Python)
      │                           │                       │                    │
      └──────────────► M4 NATS delivery/outbox ◄──────────┘                    ▼
                                                                          M6 PoC + failure tests ──► M7 Hardening
```

| Milestone | Scope | Exit criteria |
|---|---|---|
| **M0 Contracts** | Schemas (04), OpenAPI skeleton, state machines, conformance vectors | Schemas validate all vectors. OpenAPI lints. The Phase 3 "finalize schema" item is done. |
| **M1 Infra** (design Phase 1) | Compose stack (01), migrations tooling | `make up` starts NATS+JS, MinIO and Postgres. Streams and bucket bootstrap are idempotent. |
| **M2 Registry core** (Phase 2) | Projects, agents, roles, memberships, heartbeat, tasks CRUD and state machine (02, 03) | API tests pass. Heartbeat marks agents online/offline. |
| **M3 Publish pipeline** (Phase 2/3) | Reserve → upload → publish, dependencies, attachments, staleness (03, 06) | Idempotent publish. Cycle and unpublished-ref rejection. Stale flagging works via recursive SQL. |
| **M4 NATS delivery** (Phase 3) | Outbox relay, streams/consumers, role and direct routing, ACL generation (05) | A request reaches exactly one role worker. The relay survives a NATS outage without loss. |
| **M5 SDK** (Phase 3) | Python SDK: identity, subscribe, pull/push, task lifecycle (07) | The design section 9 example runs against a local stack. |
| **M5b Harness** (Phase 3) | Runner, task-scoped MCP server, stub harness, first real adapter (07 §3). Follows M5 and runs alongside M6; SDK-only agents do not depend on it. | A stub harness completes a planner task end to end; a crash or hang still yields one published result. |
| **M6 PoC** (Phase 4) | M1:R1→P1:R1→reviewer, M1:R2 stale propagation, failure scenarios (09) | All Phase 4 checklist items are automated in CI. |
| **M7 Hardening** | TLS, ACL tests, metrics, retention, MinIO edition check, Go SDK | Security checklist (08) is green. Deployment doc written. |

## 4. Cross-cutting rules (apply to every component)

1. **Immutability.** There is no UPDATE or DELETE path for a published `document_revisions` row or its S3 objects. Enforce this with DB triggers and by never granting overwrite credentials.
2. **Exact references.** Every cross-document reference is `{id, revision}`. No "latest" resolution anywhere except an explicit, separately named `current` lookup endpoint.
3. **Publish only after durable registration.** Ack the JetStream message only after the registry transaction commits.
4. **Idempotency everywhere.** Every mutating API call accepts an `Idempotency-Key`. Every consumer dedups on `message_id`.
5. **Registry is the authority** for identity, membership, task state and document visibility. NATS carries references. S3 holds bytes.
6. **Received content is untrusted data.** The SDK never executes document content. It exposes it as data only. For harness agents the content reaches a model that has tools, so containment comes from the sandbox, the tool allowlist and task-scoped credentials (07 §3.6).
7. **Everything bounded.** Retries, attempts, delegation depth, message size, attachment size, concurrency.
8. **The model never operates the bus.** Delivery, leases, acks and completion belong to deterministic runtime code. Identity and role come from credentials and the registry, never from model output.

## 5. Remaining open questions (not blocking the MVP)

- MinIO edition/licensing and maintenance status (check before production). The S3 abstraction means it can be swapped.
- Management UI and workflow engine (explicitly deferred).
- Retention numbers (defaults in 06 are placeholders).
- Approval / supersession workflow for revisions (the MVP has only stale flag + dismiss).
- A real IdP/OIDC for human users (the MVP uses admin API keys).
- Sandbox technology for unattended harness runs.
- How adapters expose opaque session references for routing. The bus provides shared Markdown history for continuation, not native session or memory restoration.
