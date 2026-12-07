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
| Shared inference results | MinIO via standard S3 API (selected design; deployment edition to be verified) |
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
6. Every shareable inference result is a Markdown document with structured metadata.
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
| Project | Top-level collaboration scope (`id: project-<uuid>`, `name`, `creator`, `description`). A project contains one or more modules. |
| Module | A named area of work within one project (`id: module-<uuid>`, `name`, `creator`, `description`, `project_id`). |
| Role | A function definition (`id: role-<uuid>`, `name`, `description`), such as planner or reviewer. A role can have several workers. |
| Worker | A concrete instance of a role within a project module (`id: worker-<uuid>`, `name`, `role_id`, `module_id`, `project_id`, `workspace_path: <project_name>/<module_name>/<role_name>`). |
| Task | A unit of work (`id: task-<uuid>`, `name`, `labels`, `role_id`, `worker_id`, `workspace_path: <worker.workspace_path>/<task_id>`, `agent_session_id`). Task IDs are globally unique. |
| Agent session | The agent-owned execution context (`agent_session_id`) bound to one task. If recovery replaces that reference, the task ID stays the same and earlier history remains persisted. |

All core entities use globally unique prefixed UUIDs (`project-<uuid>`, `module-<uuid>`, `role-<uuid>`, `worker-<uuid>`, `task-<uuid>`).

#### Module-aware implementation

Each `worker` is an instance of a `role` carrying its `project_id`, `module_id`, `role_id`, and `workspace_path` (`<project_name>/<module_name>/<role_name>`). Each `task` references its `role_id` and `worker_id`, uses `workspace_path: <worker.workspace_path>/<task_id>`, and records its `agent_session_id`.

| Entity / table | Important fields and purpose |
|---|---|
| `projects` | `id` (`project-<uuid>`), `name`, `creator`, `description`, status, timestamps |
| `modules` | `id` (`module-<uuid>`), `project_id`, `name`, `creator`, `description`, timestamps |
| `roles` | `id` (`role-<uuid>`), `name`, `description`, instructions, permissions |
| `workers` | `id` (`worker-<uuid>`), `name`, `role_id`, `module_id`, `project_id`, `workspace_path` (`<project_name>/<module_name>/<role_name>`), status, max_concurrency, last_heartbeat |
| `tasks` | `id` (`task-<uuid>`), `name`, `labels`, `role_id`, `worker_id`, `workspace_path` (`<worker.workspace_path>/<task_id>`), `agent_session_id`, status, timestamps |
| `task_md_files` | `file_name` (`<task_id>_<seq_number>.md`), `parent_dir` (`<project_name>/<module_name>/<role_name>/<task_id>`), `storage` (`minio`, bucket `agent_bus`), `fields_in_md_file` (`trace_id`, `project_id`, `from`, `to`, `subject`, `history`, `content`) |
| `messages` | `agent_msg` records (`id`, `task_id`, `trace_id`, `reply_to`, `from`, `to`, `content`, optional `files`); persisted even after runtime task queues are destroyed |

#### Role skills and task workspace

A role may use multiple skill files. Initially, skill templates live in the repository `templates/` directory, with optional module-role overrides and role-specific defaults. Each skill describes how the role works and how to use the task workspace.

The task workspace is local to the agent host, not a live MinIO prefix (using entity names for readability):

```text
<project_name>/<module_name>/<role_name>/   # worker.workspace_path
└── <task_id>/                              # task.workspace_path
```

When an `agent_msg` includes `files`, the SDK fetches the referenced `task_md_file` objects (`<task_id>_<seq_number>.md`) from MinIO (`s3://agent_bus/<project_name>/<module_name>/<role_name>/<task_id>/`). MinIO stores persisted `task_md_file` documents, not the live local workspace.

### 4.2 Project directories

The logical project directory in S3 is different from the local workspace. Each agent may have a different local path; store that mapping per project membership rather than requiring a shared mount.

```yaml
project_id: project-11111111-1111-4111-8111-111111111111
project_name: billing-platform
shared:
  directory: s3://agent_bus/billing-platform/
local:
  directory: <workspace_root>/billing-platform/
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

## 5. Task Markdown document protocol (`task_md_file`)

Each persisted message document is a `task_md_file` named `<task_id>_<seq_number>.md` (sequence number allocated by a sequence service starting at `1000000`), stored in MinIO under `s3://agent_bus/<project_name>/<module_name>/<role_name>/<task_id>/`. There are no separate non-Markdown attachments.

| Field (`fields_in_md_file`) | Meaning |
|---|---|
| `trace_id` | End-to-end collaboration trace identifier |
| `project_id` | Globally unique project scope (`project-<uuid>`) |
| `from` | Sender endpoint object: `{"role_id": "role-<uuid>", "worker_id"?: "worker-<uuid>"}` |
| `to` | Recipient endpoint object: `{"role_id": "role-<uuid>", "worker_id"?: "worker-<uuid>"}` |
| `subject` | Human-readable document subject or task queue subject |
| `history` | Ordered array of prior `agent_msg` records for this task |
| `content` | Markdown body after the YAML front matter |

### 5.1 Example `task_md_file` — `task-55555555-5555-4555-8555-555555555555_1000000.md`

```markdown
---
trace_id: trace-001
project_id: project-11111111-1111-4111-8111-111111111111
from:
  worker_id: worker-44444444-4444-4444-8444-444444444444
  role_id: role-33333333-3333-4333-8333-333333333333
to:
  worker_id: worker-aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa
  role_id: role-bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb
subject: t-task-55555555-5555-4555-8555-555555555555
history:
  - id: 66666666-6666-4666-8666-666666666666
    task_id: task-55555555-5555-4555-8555-555555555555
    trace_id: trace-001
    reply_to: t-task-55555555-5555-4555-8555-555555555555
    from:
      worker_id: worker-aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa
      role_id: role-bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb
    to:
      role_id: role-33333333-3333-4333-8333-333333333333
    content: Create an implementation plan for invoice PDF export.
---

# Plan

1. Add PDF renderer.
2. Wire export endpoint.
```

## 6. NATS communication protocol

### 6.1 Subjects

```text
c-<project_id>.<module_id>.<role_id>   # role_message_queue (listening queue)
t-<task_id>                            # task_message_queue (per-task req/resp queue)
registry.agent.register
registry.agent.heartbeat
registry.agent.unregister
```

Messaging uses a **listening–dispatch pattern**:
- **`role_message_queue` (`c-<project_id>.<module_id>.<role_id>`):** Workers for a module-role listen on this subject for incoming `agent_msg` requests.
- **`task_message_queue` (`t-<task_id>`):** When a new task request arrives (no existing task matches), the handling agent/task creator creates a `task_message_queue` on `t-<task_id>` and handles subsequent request/response messages over `t-<task_id>`. Because `task_id` (`task-<uuid>`) is globally unique, no `project_id` is needed in the subject. When the task completes, the client sends an `agent_msg` with `"action": "close"` to release the runtime queue; messages and chat history remain persisted.

Use Core NATS for ephemeral heartbeats or quick queries when message loss is acceptable; JetStream for durable `role_message_queue` and `task_message_queue` delivery.

### 6.2 Initial request (`role_message_queue`)

Subject: `c-project-11111111-1111-4111-8111-111111111111.module-22222222-2222-4222-8222-222222222222.role-33333333-3333-4333-8333-333333333333`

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
  "content": "Create an implementation plan for invoice PDF export."
}
```

### 6.3 Task reply with Markdown document (`task_message_queue`)

Subject: `t-task-55555555-5555-4555-8555-555555555555`

```json
{
  "id": "77777777-7777-4777-8777-777777777777",
  "task_id": "task-55555555-5555-4555-8555-555555555555",
  "trace_id": "trace-001",
  "reply_to": "t-task-55555555-5555-4555-8555-555555555555",
  "from": {
    "worker_id": "worker-44444444-4444-4444-8444-444444444444",
    "role_id": "role-33333333-3333-4333-8333-333333333333"
  },
  "to": {
    "worker_id": "worker-aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa",
    "role_id": "role-bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"
  },
  "content": "Implementation plan is ready.",
  "files": [
    "task-55555555-5555-4555-8555-555555555555_1000000.md"
  ]
}
```

The message references `task_md_file` filenames (`<task_id>_<seq_number>.md`) in the optional `files` array rather than embedding large Markdown payloads. The recipient fetches those files from MinIO under `s3://agent_bus/<project_name>/<module_name>/<role_name>/<task_id>/`.

## 7. MinIO object layout

Persisted task Markdown documents (`task_md_file`) live in the `agent_bus` bucket under `<project_name>/<module_name>/<role_name>/<task_id>/<task_id>_<seq_number>.md` (no leading `/`, using entity names for readability), where `<seq_number>` is allocated by a sequence service starting at `1000000`:

```text
s3://agent_bus/
└── <project_name>/
    └── <module_name>/
        └── <role_name>/
            └── <task_id>/
                ├── <task_id>_1000000.md
                └── <task_id>_1000001.md
```

Each `task_md_file` contains `fields_in_md_file` (`trace_id`, `project_id`, `from`, `to`, `subject`, `history`, `content`). There are no separate non-Markdown attachments. Store checksums and sizes in registry metadata, prevent accidental overwrite (e.g. conditional writes where supported), and restrict object access by project. Do not store native agent session data or private memory in MinIO; keep `agent_session_id` in registry task metadata. Do not treat object storage as a live POSIX workspace.

## 8. End-to-end execution lifecycle

```mermaid
sequenceDiagram
    participant M as Manager
    participant S as MinIO (agent_bus)
    participant R as Registry / Seq Service
    participant N as NATS
    participant P as Planner
    M->>R: Allocate seq (1000000) & reserve task_md_file
    M->>S: Upload <task_id>_1000000.md
    M->>N: Publish agent_msg to c-<project_id>.<module_id>.<role_id>
    N->>P: Deliver agent_msg (reply_to: t-<task_id>)
    P->>N: Create/bind task_message_queue (t-<task_id>)
    P->>S: Pull <task_id>_1000000.md into local task workspace
    Note over P: Execute in <project_name>/<module_name>/<role_name>/<task_id>
    P->>R: Allocate seq (1000001) & reserve task_md_file
    P->>S: Upload <task_id>_1000001.md
    P->>N: Publish reply agent_msg (files: [<task_id>_1000001.md]) to t-<task_id>
    N->>M: Deliver reply on t-<task_id>
    M->>N: Publish agent_msg (action: "close") to t-<task_id>
    Note over N: Release runtime t-<task_id> queue; messages & files stay persisted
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

- Upload Markdown before making a revision visible as published. Validate that the object exists and matches the expected checksum.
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
- **Task workspace.** Use `<project_name>/<module_name>/<role_name>/<task_id>` (`task.workspace_path`) as the task workspace. The SDK fetches referenced `task_md_file` objects (`<task_id>_<seq_number>.md`) from MinIO and does not treat the MinIO prefix as a live workspace.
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
- [ ] Document/revision registration and dependency traversal.

### Phase 3 — Protocol and SDK
- [ ] Finalize versioned Markdown/YAML schema and JSON message envelope.
- [ ] Implement role-based and direct routing.
- [ ] Implement artifact pull/push and publication validation.
- [ ] Implement durable publication/outbox and idempotent processing.
- [ ] Implement the harness runner, the task-scoped MCP server and a first harness adapter.

### Phase 4 — Proof of concept
- [ ] Manager publishes initial `agent_msg` + `<task_id>_1000000.md` to `c-<project_id>.<module_id>.<role_id>`.
- [ ] Planner receives the request, creates `t-<task_id>`, pulls `<task_id>_1000000.md`, and replies on `t-<task_id>` with `<task_id>_1000001.md`.
- [ ] Manager sends `action: "close"` to release `t-<task_id>` while verifying persisted `messages` and `task_md_file` objects remain readable.
- [ ] Reviewer consumes the planner's `task_md_file` in a delegated task.
- [ ] Test agent crash, duplicate delivery, offline worker and failed upload scenarios.
- [ ] Run the planner through the harness runner and verify one published `task_md_file` per task, including after a harness crash or hang.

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

**Resume point:** Start with the canonical entity schema (`doc/schema/entities.schema.json`), prefixed-UUID identifiers, listening-dispatch NATS queues (`c-<project_id>.<module_id>.<role_id>` and `t-<task_id>` with `action: "close"`), `agent_msg`, and `task_md_file` storage in MinIO `agent_bus/<project_name>/<module_name>/<role_name>/<task_id>/`.
