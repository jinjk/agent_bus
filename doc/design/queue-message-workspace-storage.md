# Queue subjects, message format, task workspace, and artifact layout

These are historical working notes. For the implemented design, see the [v2 protocol](04-protocol-schemas.md), [routing rules](05-messaging-nats.md) and [verification record](../tasks/done/durable-conversations.md).

The notes cover four areas of the design.

1. [Queue subjects](#1-queue-subjects) for role and task delivery
2. [Queue message format](#2-queue-message-format)
3. [Local workspace](#3-local-workspace) for an agent, role, and task
4. [Remote layout](#4-remote-minio-layout) in MinIO

Each section describes what the code does today, where it differs from the design documents, and the open items to discuss. "Today" means the code at commit `6c68153`, read on 2026-12-01. Record outcomes in the [decision log](#decision-log); once a decision is made, update the [component designs](00-overview.md) and the [change plan](../tasks/changes/module-role-task-workspaces.md).

## One task through all four areas

The IDs below are illustrative. `manager-1` publishes requirement `M1:R1` and creates `TASK-2` for the `planner` role in module `default` of `PROJECT-001`.

| Area | What happens |
|---|---|
| Subject | The registry publishes to `PROJECT-001.default.planner` on stream `TASKS`. |
| Message | A JSON envelope of type `inference.request` naming `TASK-2` and `M1:R1`. It carries references only. |
| Workspace | The SDK creates `{workspace}/TASK-2/doc/` and `{workspace}/TASK-2/input/M1-R1.md`. |
| MinIO | The planner's result is stored at `projects/PROJECT-001/default/planner/{worker_id}/TASK-2/documents/{storage_id}.md`. |

## Discuss first

- **[Q1](#open-items-subjects):** `TASKS` captures every three-token subject, not only task subjects. Verified.
- **[Q2](#open-items-subjects):** after a task is bound, retries and resumes go to the agent's direct subject, not the role queue. Some documents still say otherwise.
- **[W1](#open-items-workspace):** the local workspace has no project, module, role, or worker level, unlike the MinIO path.
- **[W3](#open-items-workspace):** skills are layered (all files concatenated), while the design says "override".
- **[S3](#open-items-storage):** task communication history is stored in PostgreSQL, while the design says the artifact store.

## 1. Queue subjects

### How it works now

| Purpose | Subject | Stream | Durable consumer |
|---|---|---|---|
| Work for a module role | `{project_id}.{module_id}.{role_id}` | `TASKS` (work queue, 7 days) | `role-{n}-{project}-{n}-{module}-{n}-{role}-`, shared by every agent in that module role |
| Direct to one agent | `project.{project_id}.agent.{agent_id}.message` | `DIRECT` (limits, 7 days) | `agent-{n}-{project}-{n}-{agent}-`, one per agent |
| Broadcast events | `project.{project_id}.event.{type}` | `EVENTS` (limits, 30 days) | None provisioned |
| Legacy role queue | `project.{project_id}.role.{role_id}.request` | `TASKS` | `role-{n}-{project}-{n}-{role}-`, only for module `default` |

`{n}` is the length of the value that follows, which keeps names unambiguous (for example `role-11-PROJECT-001-7-default-7-planner-`). The demo project `PROJECT-001` keeps its older direct and legacy names (`agent-PROJECT-001-planner-1`, `role-PROJECT-001-planner`).

- **Worker and task are never in the subject.** The subject names a module role. The task ID is in the envelope, and the worker is chosen locally.
- **One rule picks the subject.** In `event()` in [tasks.go](../../registry/internal/api/tasks.go): a target with an `agent_id` goes to that agent's direct subject; otherwise an `inference.request` goes to the module-role subject; anything else goes to the event subject.
- **The registry is the only publisher.** Every message is written to `messages` and `outbox` in the same transaction as the state change. The relay publishes with `Nats-Msg-Id` set to the message ID and keeps order per subject.
- **Consumers are provisioned by the registry**, about once a second for new memberships, in `Provision()` in [nats.go](../../registry/internal/natsx/nats.go). Settings: explicit ack, `ack_wait` 60 s, `max_deliver` 5, `max_ack_pending` 64. Clients only bind; they cannot create or delete consumers.
- **Worker selection is local.** The SDK derives `max_concurrency` stable worker IDs, `worker-` plus 24 hex characters of `sha256("{project}/{agent}/{slot}")`. It picks a free one and sends it as `worker_id` when claiming (`POST …/tasks/{id}/attempts`). The registry records `bound_worker_id` and `bound_worker_agent_id` on the task. See `Worker.run()` and `_process()` in [worker.py](../../sdk/python/agentbus/worker.py).
- **A bound task stays with its agent.** Once claimed, every later `inference.request` for that task (retry after failure or lease expiry, resume after a recheck reply) is addressed to the bound agent and published on its direct subject.
- **The legacy subject is drain-only.** The registry no longer publishes to it.
- **Heartbeats use REST.** Nothing publishes or subscribes to `registry.agent.heartbeat`, although agent ACLs allow publishing it.

### Where code and design documents differ

| Topic | Design document | Code |
|---|---|---|
| Retry after a crash | [09 F1](09-poc-and-testing.md) and the [README](../../README.md) say another worker can claim a retry | Only the bound agent receives it |
| Resume delivery | [05 §4](05-messaging-nats.md) describes the shared module-role consumer delivering resumed work | Delivered on the bound agent's `DIRECT` consumer |
| Redelivery backoff | [05 §3](05-messaging-nats.md): `backoff=[5s,30s,2m,5m]` | No consumer backoff; the SDK naks with a 2 s delay and the registry delays the outbox row |
| Mis-addressed request | [05 §4](05-messaging-nats.md): terminate and send `task.failed` | Terminated only |
| Event consumers | [05 §3](05-messaging-nats.md): `evt-…` durables on request | Not implemented; the SDK reads only `TASKS` and `DIRECT` |
| Obsolete consumers | Deleted after drain | Never deleted |

### Open items: subjects

- **Q1. `TASKS` stores messages that are not tasks.** Its subject filter `*.*.*` matches any three-token subject in the account. I reproduced the stream and consumer settings on an embedded NATS 2.10.24 (the pinned version) with the registry's Go client:

  | Action | Extra messages stored in `TASKS` |
  |---|---|
  | Create 2 streams and 2 consumers | 6 JetStream API replies |
  | Publish 10 tasks | 10 publish acknowledgements (`_INBOX.{id}.{token}`) |
  | Publish 10 `DIRECT` messages | 10 publish acknowledgements |
  | Publish 1 `registry.agent.heartbeat` | 1 |
  | Bind, fetch, and acknowledge 10 tasks, waiting for each ack to be confirmed | 11 replies |

  Tasks were still delivered once and removed on ack. The extra messages have no consumer, so they stay until `max_age` (7 days) and count towards `max_bytes` (1 GiB). With `discard: new`, a full stream rejects new tasks. Not tested: the Python client, whose reply subjects may differ, and the running compose stack (list the subjects stored in `TASKS`, for example with `nats stream subjects TASKS`). Options: add a fixed first token such as `task.{project}.{module}.{role}`, which changes D17; or keep the three-token shape and accept a periodic purge.
- **Q2. Is "bound to an agent" the intended retry rule?** With direct delivery, a task whose agent never returns stays `pending` until its deadline, if it has one. Decide whether an unbound retry (back to the role queue) should exist, and after what condition.
- **Q3. A busy bound worker can exhaust `max_deliver`.** From reading the code, not tested: with `max_concurrency` above 1, a resume for a task whose bound worker is running another task is nak'd every 2 s. After 5 deliveries JetStream stops redelivering and the task stays `pending`.
- **Q4. Direct-addressed first delivery.** A task created with `assigned_agent` skips the role queue entirely. Confirm this is wanted for module roles, since it bypasses the shared queue's load sharing.

## 2. Queue message format

### How it works now

Every message is one JSON envelope, validated against the former `schemas/envelope.v1.json` when emitted and when received, and limited to 64 KiB. A first delivery of `TASK-2` looks like this:

```json
{
  "protocol_version": "1.0",
  "message_id": "0d4c1c5e-6f0b-4e0a-9a57-3b8f5d2a9c11",
  "type": "inference.request",
  "project_id": "PROJECT-001",
  "module_id": "default",
  "trace_id": "T1",
  "task_id": "TASK-2",
  "from": {"agent_id": "manager-1", "role": "manager"},
  "to": {"role": "planner"},
  "document": {"id": "M1", "revision": "R1"},
  "created_at": "2026-12-01T08:00:00.123456789Z",
  "deadline": null,
  "attempt": 0,
  "delegation_depth": 1,
  "max_attempts": 3,
  "payload": {
    "subject": "Plan the authentication service",
    "input_refs": [{"id": "M1", "revision": "R1"}]
  }
}
```

| Field | Meaning in the code |
|---|---|
| `message_id` | A new UUID per delivery. Also the outbox event ID and the JetStream deduplication key. |
| `module_id` | The task's module. A missing value is read as `default`. |
| `from` | For a request, the task creator's agent ID and role. For other events, the agent whose action caused them. Events from the timeout sweeper use `{"agent_id": "admin", "role": "manager"}`. |
| `to` | `{"role": …}` or `{"agent_id": …}`, never both. |
| `document` | For a request, the first input only. All inputs are in `payload.input_refs`. |
| `attempt` | The number of attempts started before this delivery: 0 for the first. The claim is rejected if this delivery is no longer the current one. |
| `in_reply_to` | Omitted on requests. Completions, failures, and recheck questions name the request delivery they answer; a recheck reply names the question. |
| `payload` | Type-specific, one schema per type in the former `schemas/events/`. |

The envelope is a notification, not the task record. The SDK uses `type`, `project_id`, `module_id`, `to`, `task_id`, and `message_id`, then reads the subject, description, inputs, and deadline from `GET …/tasks/{id}`. The task description is never on the wire. The only NATS header is `Nats-Msg-Id`.

| Type | `to` | Subject | Payload |
|---|---|---|---|
| `inference.request` (first delivery) | Assigned role, or assigned agent | Module-role queue, or direct | `subject`, `input_refs` |
| `inference.request` (retry or resume) | Bound agent | Direct | Same |
| `inference.completed` | Task creator | Direct | `result` |
| `task.failed` | Task creator | Direct | `attempt`, `error`, `retryable`, `final` |
| `task.recheck.requested` | Task creator | Direct | `category` (`unclear` or `risk`), `question` |
| `task.recheck.replied` | Bound agent | Direct | `answer` |
| `task.cancel` | Each agent with a running attempt | Direct | `reason` |
| `task.accepted`, `task.progress` | The sender's own role | Event | `attempt`, `agent_id`; `attempt`, `note`, `percent` |
| `result.published` | The sender's own role | Event | `document`, `recipients` |
| `inference.dependency.changed` | Stale document's owner, and the sender's own role | Direct and event | `stale`, `caused_by`, `path_length` |

The registry also stores each envelope in `messages` with a Markdown rendering. That is the task communication history returned by `GET …/tasks/{id}/history`.

### Where code and design documents differ

| Topic | Design document | Code |
|---|---|---|
| `attempt` on the first request | [04 §2](04-protocol-schemas.md) example shows `1` | `0` |
| `to` on broadcast events | Recipient | The sender's own role, because the schema requires `to` |
| `agent.register`, `agent.heartbeat` | Listed as message types | Not in the envelope schema; heartbeat is REST |
| Correlation headers | [08 §6](08-security-observability.md): `Trace-Id`, `Message-Id` | Only `Nats-Msg-Id` |
| Invalid or mis-addressed message | Terminate and send `task.failed` | Terminated only |

### Open items: messages

- **M1. Should `document` on a request mean "first input"?** It is ambiguous for fan-in tasks. Alternatives: omit it for requests and rely on `input_refs`, or define it as the triggering document.
- **M2. `attempt` numbering.** Decide between "previous attempts" (code) and "this attempt" (design example), then align the schema description and the fence check.
- **M3. `to` on broadcast events.** Decide whether to relax the schema so events can omit `to`, or to define a broadcast value.
- **M4. What belongs on the wire.** The module is in the envelope; worker ID and session reference are not. Confirm that worker and session stay registry-only.

## 3. Local workspace

### How it works now

```text
{workspace}/                # AGENTBUS_WORKSPACE, else the membership's local_directory, else "."
└── TASK-2/
    ├── doc/                # writable; the harness process starts here
    └── input/              # read-only directory (0555)
        └── M1-R1.md        # read-only file (0444): exact bytes of the published revision
```

- **One root per membership, then one directory per task.** An agent has one module role per project, so the root is in effect the role's directory. There is no project, module, role, or worker level in the path.
- **Inputs are written before the handler runs**, in `TaskContext.prepare()` in [worker.py](../../sdk/python/agentbus/worker.py). Each task input becomes `input/{document_id}-{revision}.md`, front matter included. An existing file with different bytes fails the attempt permanently.
- **Inputs are refreshed on every attempt.** An input added by a recheck reply appears when the task resumes.
- **Only the Markdown entry document is materialized.** Attachments are downloaded on request with `Document.fetch_file()`.
- **Nothing is uploaded automatically.** Only content passed to `publish_result` leaves the workspace.
- **Nothing is cleaned up.** Task directories remain after success and failure.
- **Skills are loaded once at worker start** and are not written into the workspace. The SDK reads every `*.md` in `templates/roles/default/`, then `templates/roles/{role}/`, then `templates/modules/{module}/roles/{role}/`, and concatenates them in that order. The harness receives them through the `get_task` tool and the generated OpenCode instructions.
- **Harness view.** The [runner](../../harness/agentbus_harness/runner.py) starts the harness in `doc/`. Its `pull_document` tool accepts only the task's inputs and returns `../input/{id}-{revision}.md`. Its `publish_result` tool reads one Markdown file from `doc/`, up to 1 MiB. OpenCode gets a temporary home directory outside the workspace.

### Where code and design documents differ

| Topic | Design document | Code |
|---|---|---|
| Skill resolution | "Module-role and role-specific files override the default skill" | All three levels are concatenated, default first. [templates/README.md](../../templates/README.md) lists the reverse order. No `templates/modules/` directory exists yet. |
| Clean-up | [07 §2.6](07-agent-sdk.md): keep on failure, delete on success, configurable | None |
| Publish journal | [07 §3.5](07-agent-sdk.md): `{task_id}/doc/published.json` | Not written; the registry's task result decides "first publish wins" |
| Harness `publish_result` | `files`, `history`, `output_key` parameters | `subject`, `content_path`, `recipients` only, so a harness cannot publish attachments |
| `agentbus init` | Renders the role environment into the local directory | Not implemented; only `agentbus-runner` exists |
| Download cache | Cache by checksum | None |

### Open items: workspace

- **W1. Should the local path mirror the remote hierarchy?** Today it is `{workspace}/{task_id}/`; MinIO uses project, module, role, worker, and task. Task IDs are unique per project only, so two memberships sharing one `AGENTBUS_WORKSPACE` would collide on `TASK-n`. Options: keep it flat and require one root per membership, or use `{root}/{project}/{module}/{role}/{task}/`, with or without a worker level.
- **W2. Is there an agent-level or role-level area?** The design mentions role instructions, tool configuration, and local memory living in the local directory. Today nothing is created outside task directories.
- **W3. Skill precedence.** Decide between layering (current) and override (design), and whether skills should also be written into the task workspace so a harness can read them as files.
- **W4. Attachments in `input/`.** Decide whether input attachments are materialized up front, on demand into `input/`, or left to the caller.
- **W5. Retention.** Decide when a task directory is removed, and whether a parked task's directory is protected.

## 4. Remote (MinIO) layout

### How it works now

```text
s3://projects/                                  # one bucket (S3_BUCKET)
└── PROJECT-001/                                # project_id
    └── default/                                # module_id of the task
        ├── manager/                            # role of the publishing agent
        │   └── manager-1/                      # no worker for a root requirement: the agent ID
        │       └── TASK-1/                     # the implicit root task
        │           └── documents/
        │               ├── 3f9a…e1.md          # M1:R1
        │               └── 77c2…0b.md          # M1:R2, revised under the same root task
        └── planner/
            └── worker-5d41…/                   # bound worker ID
                └── TASK-2/
                    └── documents/
                        ├── 9f86…1c.md          # P1:R1 (front matter + Markdown)
                        └── 9f86…1c.files/
                            └── task-breakdown.json   # declared as files/task-breakdown.json
```

Key patterns, built in `taskScopedKey()` in [documents.go](../../registry/internal/api/documents.go):

```text
{project_id}/{module_id}/{role_id}/{worker_id}/{task_id}/documents/{storage_id}.md
{project_id}/{module_id}/{role_id}/{worker_id}/{task_id}/documents/{storage_id}.files/{path without "files/"}
```

- **The registry builds every key** from validated IDs when a revision is reserved. Clients never supply a path.
- **`storage_id` is 16 random bytes as 32 hex characters**, new for every reserved revision. It is not a content hash and does not contain the document ID or revision.
- **The database is the index.** `document_revisions` holds `storage_id`, `storage_layout` (`task-scoped` or `legacy`), and `storage_uri` (`s3://{bucket}/{key}.md`). Attachment keys are derived from `storage_uri`. Reads always go from document ID and revision to the key, never by listing the bucket.
- **A revision lives under the task that published it.** Revisions of one logical document can sit under different task prefixes. Referencing a document from another task copies nothing.
- **Path segments.** Module comes from the task. Role is the publishing agent's role. Worker is the task's bound worker ID; for a root requirement, and for tasks bound before the module migration, it is the agent ID.
- **Agents hold no S3 credentials.** `POST …/uploads` signs one PUT per object with the exact key, length, SHA-256, and `If-None-Match: *`, valid 15 minutes. Downloads use signed GETs pinned to the object version, valid 10 minutes.
- **Publish verifies bytes.** The registry reads each uploaded object and checks size and SHA-256 before marking the revision published. Bucket versioning is on.
- **Older revisions stay readable** at `{project_id}/documents/{document_id}/{revision}/result.md` (`storage_layout = legacy`).
- **Not in MinIO:** the local workspace, skill templates, task communication history, and any agent session data.

### Where code and design documents differ

| Topic | Design document | Code |
|---|---|---|
| Communication history | [Design §4.4](agent-message-bus-design.md): Markdown in the shared artifact store | `messages.markdown` in PostgreSQL |
| Orphan objects | [03 §8](03-registry-service.md): reconciler deletes abandoned and orphan objects | Reservations are marked `abandoned`; objects are not deleted |
| Verification | [06 §4](06-artifact-storage.md): `HEAD` with stored checksum, streaming as fallback | Always streams the object |
| Large files | Multipart above 64 MiB | No multipart; 64 MiB per object, about 127 MiB per publish in the SDK |
| Staging prefix | [01 §3](01-infrastructure.md): delete only under a staging prefix | No staging prefix; uploads go straight to the final key |

### Open items: storage

- **S1. What is the worker segment for?** It is a hash-derived ID (`worker-…`) for tasks and an agent ID for root requirements, so one path level mixes two namespaces and neither is readable. Options: keep as is, use the agent ID everywhere, or drop the level.
- **S2. Is the path for people or only for policy?** Lookups never use it. If it is for browsing or per-prefix access policy, decide which levels matter; if not, a shorter key is possible.
- **S3. Where should communication history live?** Keep it in PostgreSQL (current) or publish it as Markdown objects (design). If MinIO, it needs a key pattern next to `documents/`.
- **S4. Abandoned and orphan objects.** A retried attempt abandons its earlier reservation and leaves any uploaded objects behind. Decide the clean-up rule and grace period.
- **S5. Retiring the legacy layout.** Decide whether old objects are copied to the new layout or left in place permanently.

## Decision log

| Date | Item | Decision | Follow-up |
|---|---|---|---|
| 2026-12-07 | W4 / attachments | Remove `document_attachments` / `child_files` from the design for now; add back later only if a concrete non-Markdown use case requires it. | Removed from design docs; code/schema cleanup to follow when migrating to `doc/schema/entities.schema.json`. |
| 2026-12-07 | Q1, M1–M4, W1, S1–S3 | Adopt the target data structure in `doc/schema/entities.schema.json`: prefixed-UUID IDs (`project-`, `module-`, `role-`, `worker-`, `task-`), listening-dispatch subjects (`c-<project_id>.<module_id>.<role_id>` and per-task `t-<task_id>` released via `action: "close"`), `agent_msg` replacing `envelope.v1`, `task_md_file` (`<task_id>_<seq_number>.md` starting at `1000000`) in MinIO `agent_bus/<project_name>/<module_name>/<role_name>/<task_id>/`, and local workspace `<project_name>/<module_name>/<role_name>/<task_id>` (using entity names for readability). | Design docs (`doc/design/*.md`) updated; runtime Go/Python/SQL migration to follow. |
