# Distributed AI Agent Collaboration Platform

**Design baseline:** v0.2 — 2026-11-23  
**Status:** Architecture baseline with a [target module hierarchy](#41-core-entities). See [implemented scope](status.md) for what is runnable.

**Changes since v0.1:** an agent holds one role per project and a worker is bound to one project membership (§3, §4.1); agent harnesses integrate through a runner plus a task-scoped MCP server (§9.1).

## 1. Goal

Build an agent message bus application connecting multiple autonomous AI agents or groups of agents. Each agent performs one specific role in a project and collaborates remotely on projects. The platform is collaboration infrastructure, not an LLM or agent reasoning framework.

Agents may run on different machines, use different programming languages, models and tools, and maintain independent local workspaces. They exchange explicitly published inference results, not their entire working directories or private internal state.

## 2. Architecture decisions

| Component | Selection / status |
|---|---|
| Messaging | NATS (selected) |
| Durable task and event delivery | NATS JetStream |
| Shared inference results and attachments | MinIO via standard S3 API (selected design; deployment edition to be verified) |
| Agent workspace | Private local file system |
| Registry | Required; PostgreSQL recommended |
| Registry service | Go recommended; REST API |
| Message format | JSON |
| Inference document format | Markdown with YAML front matter |
| Source control | Git, where appropriate |
| Agent integration | Common SDK, potentially Python, Go and Java |
| Agent harness integration (Copilot, Claude Code, Codex, …) | Runner built on the SDK plus a task-scoped MCP server (§9.1) |
| Shared network file system | Not required |
| Workflow engine, semantic memory, UI | Deferred |

Keep the S3 endpoint configurable so another compatible storage provider can replace MinIO without changing the document protocol. Verify maintenance, licensing and security update availability for the chosen MinIO distribution before production deployment.

```mermaid
flowchart TB
    UI[Management UI / API] --> Registry[Registry Service]
    Registry --> DB[(PostgreSQL)]
    Registry <--> NATS[NATS + JetStream]
    NATS <--> A[Manager Agent]
    NATS <--> B[Planner Agent]
    NATS <--> C[Worker / Reviewer Agents]
    A <--> S3[(MinIO / S3)]
    B <--> S3
    C <--> S3
    A --- LA[Private local workspace A]
    B --- LB[Private local workspace B]
    C --- LC[Private local workspace C]
    Registry -. Artifact metadata / access .-> S3
```

NATS is the communication plane; MinIO is the shared artifact plane; the registry is the authoritative metadata and identity plane. Agents execute locally.

## 3. Fundamental principles

1. Agents are autonomous and loosely coupled; their LLMs, tools and execution logic are not dictated by the platform.
2. Communication is message-driven, asynchronous and project-scoped.
3. Address a role by default; address a specific agent when needed. Multiple agents can implement a role. An agent holds exactly one role in a project.
4. Agents discover projects, participants, roles and capabilities through the registry.
5. Only explicitly published inference results and relevant supporting files are shared through MinIO. Temporary files, private memory, execution environment and local work remain private.
6. Every shareable inference result has a Markdown entry document with structured metadata. Attachments may be JSON, images, code, datasets or other formats.
7. Every document has a logical ID; every change creates a new immutable revision. Never silently overwrite a published revision.
8. Every derived result references the exact source document revisions that triggered or informed it.
9. A trace ID connects the collaboration initiated by a requirement. Document, task, message and trace identities have distinct meanings.
10. Register published results, and only notify recipients once the referenced objects are available.
11. Dependency changes should notify affected agents; do not automatically regenerate every downstream result.
12. Use project-specific authorization, idempotent processing, bounded retries and delegation limits.
13. A **worker** is a stable, project-scoped instance of a role, backed by one project membership with one role, one local workspace, and one execution configuration. A **runner** is the runtime process serving that worker. Identity and role come from credentials and the registry, never from the model or message content.
14. Deterministic code owns the task loop (delivery, leases, acknowledgement, retries). A model-driven agent works inside one task and never operates the bus directly.

## 4. Registry system

PostgreSQL is recommended because the entities have relational constraints and dependency traversal can initially use recursive SQL queries. A separate graph database is unnecessary for the MVP.

### 4.1 Core entities

#### Target terminology

`project.module.role.worker.task <--> agent session`

| Term | Meaning |
|---|---|
| Project | Top-level collaboration scope. A project contains one or more modules. |
| Module | A named area of work within one project, such as `billing` or `search`. A module can have several roles; `billing.planner` and `search.planner` are distinct role scopes even if they use the same role definition. |
| Role | A function within a module, such as planner or reviewer. A role can have several workers. |
| Worker | A stable local execution context for one authorized Agent Bus client within a module-role. The client can host multiple contexts up to `max_concurrency`; each context executes at most one task at a time. |
| Task | A unit of work. A task can target a module role before it has a worker; a successful claim binds it to a worker in that role. |
| Agent session | The agent-owned execution context for one task, not a shared context for the worker or role. The bus can record an opaque session reference alongside the task ID. If recovery replaces that reference, the task ID stays the same and earlier references remain in history. |

For example, `shop.billing.planner.planner-1.TASK-42` identifies the worker binding for `TASK-42` in the `billing` module. The dotted form explains the relationship; it does not define an ID format, NATS subject, or filesystem path.

#### Module-aware implementation

The registry stores one module-role per agent membership. Each task records its module and binds to a stable local worker context on first claim. The worker context is part of the task binding, not a NATS subject token or a separately credentialed agent. Legacy project-role messages are interpreted as `module_id=default` during rollout.

| Entity / table | Important fields and purpose |
|---|---|
| `projects` | id, name, description, status, created_at, updated_at |
| `project_details` | project_id, logical shared directory / storage prefix, repository_url (optional), instructions, configuration |
| `agents` | id, name, description, capabilities, status, max_concurrency, last_heartbeat, metadata |
| `roles` | id, name, description, instructions, permissions, optional input/output schema; skill templates initially live in the repository |
| `modules` / `module_roles` | Project-scoped modules and the roles enabled in each module |
| `project_members` | project_id, agent_id, module_id, role_id, local_directory, permissions; one row per (project, agent) |
| `tasks` | id, project_id, module_id, trace_id, parent_task_id, subject, description, created_by, assigned_role, assigned_agent, bound worker context, status, priority, deadline, timestamps |
| `traces` | id, project_id, root document ID/revision, status, timestamps |
| `documents` | project_id, document_id, document type, current revision, owner |
| `document_revisions` | project_id, document_id, revision, trace_id, task_id, author agent/role, subject, storage ID/layout/URI, checksum, previous_revision, published_at |
| `document_dependencies` | dependent document ID/revision, source document ID/revision, project scope |
| `document_attachments` | document ID/revision, relative path, content type, size, checksum |
| `messages` | message_id, project_id, trace_id, task_id, from/to, type, document reference, in_reply_to, timestamp; audit metadata |
| `outbox` | durable pending publication events, event ID, payload, publish status |

An agent may participate in several projects and play a different role in each, but it holds exactly one module-role within a project. A participant that needs several roles in one project registers one agent ID per role. This keeps each agent's local environment specialised for one job and makes a direct message to an agent unambiguous. Role examples: manager, planner, architect, developer, researcher, reviewer, tester, writer.

#### Role skills and task workspace

A role may use multiple skill files. Initially, skill templates live in the repository `templates/` directory, with optional module-role overrides and role-specific defaults. Each skill describes how the role works and how to use the task workspace. MinIO provisioning and registry-managed skill versioning are deferred; skills are instructions, not task input documents.

The task workspace is local to the agent host, not a live MinIO prefix. For each task, the SDK creates:

```text
{local_directory}/{task_id}/
├── doc/       # writable task workspace; harness working directory
└── input/     # exact Markdown documents pulled for this task; read-only inputs
```

The SDK pulls each referenced message document at its exact `document_id` and `revision` into `input/{document_id}-{revision}.md`; its front matter and registry metadata preserve that identity. The agent works in `doc/`. A skill tells the agent how to use both directories and which files to publish. The SDK publishes only explicitly selected outputs; it does not automatically upload or synchronize the task workspace. MinIO stores immutable published artifacts, not this live workspace.

### 4.2 Project directories

The logical project directory in S3 is different from the local workspace. Each agent may have a different local path; store that mapping per project membership rather than requiring a shared mount.

```yaml
project_id: PROJECT-001
shared:
  directory: s3://projects/PROJECT-001/
local:
  directory: /workspace/PROJECT-001/
repository:
  url: null
```

Local paths refer to the relevant agent host, not a directory the registry server can necessarily access. No automatic synchronization of the local workspace is required.

Because a membership carries exactly one role, the local directory is also the role-specific environment: role instructions, tool configuration and any local memory live there and are not shared with other roles.

### 4.3 Task lifecycle

`created -> pending -> running -> completed` with `failed` and `cancelled` alternatives. Failed tasks can be retried according to a bounded retry policy. Track attempts independently of document revisions. Task completion is distinct from document publication: an agent may produce multiple documents during one task.

### 4.4 Worker sessions and rechecks (planned)

- **Binding and execution.** A task targets a specific worker or a role. For a role-addressed task the first authorized claim binds it to a worker (for example, worker `R1` in the `planner` role). Each session belongs to exactly one task. A worker executes at most one task session at a time; it can retain several parked sessions without executing them.
- **Pause for recheck.** If instructions are unclear or risky, the worker can request clarification or review. The registry puts only that task in `waiting_for_recheck`. The runner ends the current turn and releases its execution slot after the pause is durably recorded. Other tasks can continue, including on the same worker in separate sessions. A pause is neither a failure nor a completion.
- **Reply and resume.** Route the question to the original sender's task session if available, otherwise to that sender's durable inbox. Both messages carry the original `task_id` and use `in_reply_to` for correlation. Allow one outstanding recheck per task. The sender can clarify, provide authorized pinned input revisions, or cancel. A valid reply makes the same session runnable again; it waits if its worker is busy and does not interrupt the running task. A late reply cannot revive a terminal task.
- **Communication history.** Agent Bus maintains a durable Markdown record of all task collaboration exchanged through the bus, including requests, rechecks, replies and results. The registry indexes those records by task and, where available, by the participating agent session references. Preserve exact document revisions and message correlations so the history can be retrieved in order. Store Markdown in the shared artifact store under the applicable access and retention rules. The agent owns its native session and memory; Agent Bus may record an opaque session reference for routing and provenance, but does not maintain a session-to-memory mapping, store private memory, or restore it.
- **Recovery and cleanup.** A busy worker or a parked session keeps its task binding. After confirmed runner loss, a replacement runner for the same worker can reload the task's shared Markdown history; stale runner writes are rejected. Keep the task ID. If the agent supplies a new session reference, retain the old reference on historical records. End the live execution on completion, cancellation or terminal failure without deleting the task's communication history.
- **Status.** A project-scoped read-only tool lists workers for a role and their tasks, including idle workers and unavailable workers with open tasks. Report worker liveness, task lifecycle (`running`, `waiting_for_recheck`, etc.), and reported task activity (`analyzing`, `implementing`, `debating`, or `unknown`) separately. Include task/session IDs and update times, not private session content.

## 5. Versioned inference document protocol

This is the central abstraction of the platform. It combines email-style addressing, immutable document revisions and inference dependency tracking.

| Field | Meaning |
|---|---|
| `id` | Logical document identity, e.g. M1 or P1 |
| `revision` | Immutable version of that document, e.g. R1, R2 |
| `trace_id` | End-to-end collaboration chain, e.g. T1 |
| `project_id` | Project scope |
| `task_id` | Associated execution task, where applicable |
| `from` | Sender / author; role and preferably authenticated agent ID |
| `to` | Intended recipient roles or agent IDs; array |
| `subject` | Human-readable document subject |
| `history` | Direct triggering or source document references, each with exact ID and revision; array |
| `previous_revision` | Prior version of this same logical document, if one exists |
| `child_files` | Supporting artifacts attached to this revision; array of relative paths or structured descriptors |
| `content` | Markdown body after the YAML front matter |
| `schema_version` | Version of the document protocol, independent from document revision |
| `created_at` | Timestamp of creation/publication |

Use `(project_id, id, revision)` as the unique revision key if document IDs are project-scoped. The examples use short human-readable IDs; production IDs may use UUIDs or another collision-resistant scheme.

The original proposed `parent` field is represented by `history` in the latest design. It is not the parent task, nor the previous revision. `child_files` are file attachments, not downstream inference documents. Downstream documents are found by reverse dependency lookup.

`history` records direct dependencies, not a copied list of all ancestors. The full lineage can be reconstructed by traversal. References must resolve to published revisions and must not create cycles. Normally all documents in one requirement chain inherit the same trace ID; policy for cross-trace references remains open.

### 5.1 Manager raises a requirement — M1:R1

```markdown
---
schema_version: "1.0"
id: M1
revision: R1
trace_id: T1
project_id: PROJECT-001
from: manager
to:
  - planner
subject: Implement user authentication
history: []
child_files: []
---

# Requirement

Implement a user authentication service.

## Functional requirements

- User registration
- Username and password login
- JWT authentication
- Password reset

## Expected result

An implementation plan describing the architecture, components and development tasks.
```

### 5.2 Planner produces a new inference result — P1:R1

```markdown
---
schema_version: "1.0"
id: P1
revision: R1
trace_id: T1
project_id: PROJECT-001
from: planner
to:
  - architect
  - developer
subject: User authentication implementation plan
history:
  - id: M1
    revision: R1
child_files:
  - files/task-breakdown.json
---

# Implementation plan

Implement authentication as an independent Spring Boot service.

## Tasks

1. Design database schema.
2. Implement registration and authentication APIs.
3. Implement JWT token management.
4. Implement password reset.
5. Implement automated tests.

## Next steps

Define detailed API specifications and database schema.
```

The examples use role strings for readability. A production schema should also identify the actual author agent and unambiguously distinguish role targets from agent targets. The Markdown body is the content field; no duplicated YAML `content` entry is necessary.

### 5.3 Collaboration lineage

```mermaid
flowchart TD
    M[Manager M1:R1] --> P[Planner P1:R1]
    P --> A[Architect A1:R1]
    P --> DB[Database DB1:R1]
    A --> D[Developer D1:R1]
    DB --> D
    D --> V[Reviewer V1:R1]
```

All nodes in this example use trace T1.

| Result | Direct history |
|---|---|
| M1:R1 | None |
| P1:R1 | M1:R1 |
| A1:R1 | P1:R1 |
| DB1:R1 | P1:R1 |
| D1:R1 | A1:R1, DB1:R1 |
| V1:R1 | D1:R1 |

This is a directed acyclic graph of exact document revisions, supporting fan-out and fan-in. A task with multiple required inputs must wait until those inputs are available; the message bus alone does not enforce this dependency.

### 5.4 Requirement updates and revisions

If the manager adds OAuth2 to the requirement, publish M1:R2, retaining M1:R1. If the planner updates the same logical plan, publish P1:R2:

```yaml
id: P1
revision: R2
trace_id: T1
project_id: PROJECT-001
from: planner
to:
  - developer
subject: Updated authentication implementation plan
previous_revision: R1
history:
  - id: M1
    revision: R2
child_files: []
```

```mermaid
flowchart LR
    M1[M1:R1] --> P1[P1:R1] --> D1[D1:R1]
    M2[M1:R2] --> P2[P1:R2] --> D2[D1:R2]
    M1 -. revision .-> M2
    P1 -. revision .-> P2
    D1 -. revision .-> D2
```

New requirement family: new trace. Revision of an existing requirement: retain its trace in this baseline design. The exact semantics for reruns and cross-trace collaboration are open.

On publication of M1:R2, find all documents depending on M1:R1 directly or indirectly. Flag them as potentially stale and send `inference.dependency.changed` notifications. The responsible agent decides whether revision is necessary. Old revisions remain valid historical records. Never silently resolve a pinned historical reference to the latest revision.

## 6. NATS communication protocol

### 6.1 Subjects

```text
{project_id}.{module_id}.{role_id}
project.{project_id}.agent.{agent_id}.message
project.{project_id}.event.{event_type}
registry.agent.register
registry.agent.heartbeat
registry.agent.unregister
```

The durable role queue subject is exactly `{project_id}.{module_id}.{role_id}` (for example, `proj1.billing.planner`). The task and its ID are in the envelope; there is no worker token or request suffix in the subject. The Agent Bus client consumes the shared module-role queue and assigns each task to an eligible worker or starts one. The registry records and enforces the task-to-worker binding. Support direct messages, short request/reply, broadcast events and task delegation to a role. Broadcasting to multiple roles requires independent consumers or explicit routing; it is not the same as competing clients on one queue.

Use Core NATS for ephemeral heartbeats or quick queries when message loss is acceptable; JetStream for durable tasks, results and critical notifications.

### 6.2 Manager request

Subject: `PROJECT-001.billing.planner`

```json
{
  "message_id": "MSG-001",
  "type": "inference.request",
  "project_id": "PROJECT-001",
  "module_id": "billing",
  "task_id": "TASK-001",
  "trace_id": "T1",
  "from": "manager",
  "to": "planner",
  "document": {"id": "M1", "revision": "R1"}
}
```

The message references the Markdown document rather than embedding it. The planner resolves its storage location through the registry and downloads it from MinIO.

### 6.3 Planner completion

```json
{
  "message_id": "MSG-002",
  "type": "inference.completed",
  "project_id": "PROJECT-001",
  "task_id": "TASK-001",
  "trace_id": "T1",
  "from": "planner",
  "to": "manager",
  "document": {"id": "P1", "revision": "R1"},
  "in_reply_to": "MSG-001"
}
```

Completion is returned to the requester; downstream delegation to the architect/developer is a separate routing action. A document's intended recipients are metadata, not proof that a task was delivered to each recipient.

### 6.4 Message types

Initial candidates: `inference.request`, `inference.completed`, `inference.dependency.changed`, `result.published`, `task.accepted`, `task.progress`, `task.failed`, `task.cancel`, `agent.register`, `agent.heartbeat`. Final naming and schemas remain to be standardized.

The message envelope should support a unique message ID, project/trace/task identifiers, sender, target, exact document reference, reply correlation and protocol version. Consider deadlines, retry policy and delegation depth where appropriate.

## 7. MinIO object layout

Scope task-produced artifacts through the target hierarchy: project → module → role → worker → task. Name each immutable document object with an opaque storage ID, not its logical document ID or revision. The registry maps each document ID and revision to the storage ID and object keys.

```text
s3://projects/
└── proj1/
    └── module1/
        └── planner/
            └── worker-1/
                └── TASK-001/
                    └── documents/
                        ├── 9f86...d31c.md
                        └── 9f86...d31c.files/
                            └── task-breakdown.json
```

`proj1`, `module1`, `planner`, `worker-1`, and `TASK-001` are illustrative IDs; the storage ID is abbreviated. The corresponding key pattern is `s3://{bucket}/{project_id}/{module_id}/{role_id}/{worker_id}/{task_id}/documents/{storage_id}.md`, with attachments at `.../documents/{storage_id}.files/{relative_path}`. The registry generates a unique, opaque hash-shaped storage ID for each reserved document revision and records the mapping from document ID/revision to its object keys in the database. For protocol attachment paths beginning with `files/`, the registry removes that protocol prefix when constructing the object key. The storage ID is not a content checksum; checksums remain separate integrity metadata. The document front matter retains the schema-defined ID and revision. S3 directories are logical key prefixes, and the registry builds keys from validated IDs and the generated storage ID. A document revision stays under the task that produced it; referencing that document from another task does not copy it. Agents pull the Markdown entry document first and selectively download attachments. Store checksums, sizes and content types in registry metadata. Prevent accidental overwrite (e.g. conditional writes where supported) and restrict object access by project. Do not store native agent session data or private memory in MinIO; retain only an opaque session reference in the registry where needed. Do not treat object storage as a live POSIX workspace.

## 8. End-to-end execution lifecycle

```mermaid
sequenceDiagram
    participant M as Manager
    participant S as MinIO
    participant R as Registry
    participant N as NATS
    participant P as Planner
    M->>S: Upload M1:R1
    M->>R: Register requirement and request
    R->>N: Publish inference.request (outbox)
    N->>P: Deliver M1:R1 reference
    P->>R: Resolve exact revision
    P->>S: Pull requirement / attachments
    Note over P: Execute in private local workspace
    P->>S: Upload P1:R1 and attachments
    P->>R: Register result with history M1:R1
    R->>N: Publish inference.completed (outbox)
    P->>N: Acknowledge task after durable registration
    N->>M: Deliver completion
```

1. Register agents and discover their project/module roles.
2. Create requirement document and durable task request.
3. Deliver request through JetStream.
4. Pull required documents into the local workspace.
5. Execute the local task using independent tools and models.
6. Prepare and upload only the results intended for collaboration.
7. Validate and register the result metadata and dependencies.
8. Publish notifications through NATS; recipients resolve and pull the result on demand.

### Reliability

- Upload attachments and Markdown before making a revision visible as published. Validate that objects exist and match expected checksums.
- In a single database transaction, record the revision, dependency edges, applicable task state and outgoing event in an outbox. Relay the outbox to JetStream with publish acknowledgement.
- Acknowledge task messages after durable result registration; use progress acknowledgements for long-running operations where applicable.
- JetStream redelivery is possible. Use stable request IDs, idempotent registration and deduplication to prevent duplicate results or external side effects.
- S3 and PostgreSQL are not one atomic transaction. Reconcile orphan uploads and recover interrupted publication. Keep incomplete uploads invisible to consumers.
- Define timeouts, bounded retry, failed-task handling, cancellation and concurrency limits.
- Enforce authenticated agent identity, role/project permissions, NATS subject ACLs and scoped S3 access over TLS. Treat received document content as untrusted data, not as authorization to execute arbitrary actions.

## 9. Agent SDK proposal

A common SDK should handle identity, registry discovery, message subscription, local workspace management, result parsing, artifact push/pull, task lifecycle, acknowledgements and retries.

Illustrative Python API (not yet implemented):

```python
@agent.task("planner")
async def plan(task):
    requirement = await task.pull_document()
    plan_content = generate_plan(requirement)
    result = await task.publish_result(
        subject="Implementation plan",
        content=plan_content,
        history=[requirement.ref],
        recipients=["architect", "developer"],
    )
    await task.complete(result=result.ref)
```

Prefer standard S3 clients and a configurable endpoint rather than MinIO-specific coupling. The registry, SDK and message schema should remain independent of any LLM or agent framework.

### 9.1 Agent harness integration

Agent harnesses such as Copilot, Claude Code and Codex own their own model loop, so they cannot be called like a plain handler. An MCP server alone is not enough either: it is portable across harnesses, but it is passive and cannot start a turn or wake an idle session. The integration therefore has two parts.

- **Runner:** an SDK runtime process serving one worker. Its task handler launches the harness; the runner owns delivery, leases, retries and acknowledgement.
- **Task-scoped MCP server:** the tools the model uses inside one task (pull a document, publish a result, report progress, fail). It exposes nothing about the bus: no subjects, no acknowledgement, no task polling.

```text
JetStream -> SDK runtime (lease, retry, ack) -> harness adapter
                                                 |- launch the harness headless in the member's local directory
                                                 |    prompt = the task; tools = task-scoped MCP server
                                                 '- wait for exit, deadline or cancel
harness exits -> runner reads the task from the registry -> result published: complete and acknowledge
                                                          '-> no result: fail and retry within bounds
```

Rules:

- **One runner, one membership.** The runner is bound to one agent, project and role, and works in that membership's local directory.
- **Role skills and static environment.** Repository `templates/` provides module-role overrides, role-specific instructions, and a default workspace skill. MinIO skill provisioning and version pinning are deferred.
- **Task workspace.** Use `{local_directory}/{task_id}/doc/` as the working directory. The SDK places the exact referenced Markdown revisions in the sibling read-only `input/` directory and does not treat the MinIO prefix as a live workspace.
- The task prompt carries only the task, its input references and the definition of done.
- **Role is asserted, not chosen.** The runner rejects a request addressed to a different role. The MCP server stamps the author identity; the model never supplies agent, role, project or task identifiers.
- **One conversation per task.** Start a fresh conversation for each new task, never reuse it across tasks or traces. The [planned extension](#44-worker-sessions-and-rechecks-planned) provides the task's shared Markdown history to a replacement runner. Any native session continuation is the agent's responsibility, not a bus guarantee.
- **Completion is decided by the runner** from registry state, not by the model saying it is done.
- **Idempotency is per task and output**, never content-based, because model output is not repeatable.
- **Liveness is the harness process, bounded by a deadline.** A stuck model must not keep a lease alive indefinitely.
- **Received documents are untrusted input to a model that has tools.** Run the harness in a sandboxed working directory with a minimal tool allowlist and without the agent's registry credentials.

A harness SDK may keep a task's conversation across turns, but must not reuse it for another task. Letting the model poll for tasks itself is suitable only for an interactive demonstration with a human present.

## 10. MVP roadmap

### Phase 1 — Infrastructure
- [ ] Deploy NATS with JetStream.
- [ ] Deploy MinIO / S3-compatible storage and PostgreSQL.
- [ ] Define database migrations and local development configuration.

### Phase 2 — Registry
- [ ] Project and project directory management.
- [ ] Agent registration, heartbeat and role assignment.
- [ ] Project memberships, task state and permissions.
- [ ] Document/revision registration, dependency traversal and attachments.

### Phase 3 — Protocol and SDK
- [ ] Finalize versioned Markdown/YAML schema and JSON message envelope.
- [ ] Implement role-based and direct routing.
- [ ] Implement artifact pull/push and publication validation.
- [ ] Implement durable publication/outbox and idempotent processing.
- [ ] Implement the harness runner, the task-scoped MCP server and a first harness adapter.

### Phase 4 — Proof of concept
- [ ] Manager publishes M1:R1 with trace T1.
- [ ] Planner receives the request, pulls M1:R1 and publishes P1:R1 with history M1:R1 and trace T1.
- [ ] Reviewer/worker consumes the planner result.
- [ ] Publish M1:R2 and verify lineage, previous-revision lookup and change notifications.
- [ ] Test agent crash, duplicate delivery, offline worker and failed upload scenarios.
- [ ] Run the planner through the harness runner and verify one published result per task, including after a harness crash or hang.

## 11. Open decisions for next session

- Exact API and database schema; identifier allocation and revision concurrency control.
- Final recipient syntax (`role` versus `agent_id`) and distinction between informational messages and executable task requests.
- Whether all published results must belong to a task, and how human-authored root requirements are represented.
- Agent groups, role routing rules, capacity and task claiming.
- Trace lifecycle, branching, cross-trace references and lineage semantics.
- Revision ownership, approval, supersession and stale-result review policy.
- Who coordinates fan-in, task dependencies and downstream delegation.
- Storage retention, backup, orphan cleanup and access policy.
- Authentication, deployment model, observability and management UI.
- Which agent harness to support first, its stop/resume and session recovery capabilities, and the sandboxing policy for unattended harness runs.

## 12. Reference links

- NATS: https://docs.nats.io/
- PostgreSQL: https://www.postgresql.org/docs/
- S3 API: https://docs.aws.amazon.com/AmazonS3/latest/API/Welcome.html

**Resume point:** Start with the registry data model and formal versioned inference document protocol. The agreed use case is manager M1:R1 -> planner P1:R1, with shared trace T1 and exact source revision in history. NATS carries document references, MinIO holds published content, and agents work independently on local files.
