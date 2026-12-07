# 05 — NATS Messaging

Communication plane (design §6). Carries references and small payloads only. The registry outbox is the sole publisher of durable events, and agents publish only heartbeats and direct requests (see §5).

## 1. Subjects

```text
c-<project_id>.<module_id>.<role_id>            # role_message_queue: listening queue for a module role
t-<task_id>                                     # task_message_queue: per-task req/resp queue
registry.agent.register | heartbeat | unregister # Core NATS (ephemeral)
```

Messaging follows a **listening–dispatch pattern**:
- **`role_message_queue` (`c-<project_id>.<module_id>.<role_id>`):** Every worker for that module-role listens on this subject for incoming `agent_msg` requests. The `c-` prefix prevents collision with JetStream internal subjects (`_INBOX.>`, `$JS.>`, `registry.>`).
- **`task_message_queue` (`t-<task_id>`):** When a new task request arrives (no existing task matches), the handling agent/task creator creates a `task_message_queue` on `t-<task_id>` and handles subsequent request/response messages over `t-<task_id>` using `agent_msg.reply_to`. Because `task_id` is globally unique (`task-<uuid>`), no `project_id` is needed in the subject.
- **Lifecycle & cleanup:** When a task is complete, the client sends an `agent_msg` with `"action": "close"` so the runtime `task_message_queue` resource is released. All messages and chat history remain persisted; only the runtime queue is destroyed.

All variable tokens are validated against the prefixed-UUID patterns in 04 §3 before interpolation into a subject.

## 2. Streams

Defined in `deploy/nats/streams.json`, applied idempotently.

| Stream | Subjects | Retention | Storage | Limits | Notes |
|---|---|---|---|---|---|
| `ROLE_QUEUES` | `c-*.*.*` | WorkQueue | file | max_age 7d, max_msgs per subject 10k | Shared listening queue per (`project_id`, `module_id`, `role_id`); `c-` prefix isolates it from internal NATS subjects |
| `TASK_QUEUES` | `t-*` | Limits | file | max_age 7d | Per-task runtime queues (`t-<task_id>`), created on task start and released after task close while persisted history stays in storage |

- `duplicate_window`: 10 min on all streams. The publisher sets `Nats-Msg-Id = agent_msg.id`.
- Replicas: `${STREAM_REPLICAS}` (1 dev / 3 prod).
- `discard: new` with `max_bytes`, so a flood is rejected loudly instead of silently dropping work.

## 3. Consumers

| Consumer | Type | Config |
|---|---|---|
| `role-<project_id>-<module_id>-<role_id>` on `ROLE_QUEUES` | **Durable pull**, shared by workers serving the module role | `filter_subject=c-<project_id>.<module_id>.<role_id>`, `ack_policy=explicit`, `ack_wait=60s` (extended with `InProgress` while working), `max_deliver=5`, bounded `max_ack_pending`, `deliver_policy=all` |
| `task-<task_id>` on `TASK_QUEUES` | **Per-task pull**, created when a task begins | `filter_subject=t-<task_id>`, `ack_policy=explicit`, released upon receiving the client close message after task completion |

Rules:
- A `role_message_queue` addresses a project module-role, not a worker. Workers listen on `c-<project_id>.<module_id>.<role_id>`; upon receiving a new task, the worker creates/binds `t-<task_id>` and sets `reply_to` to `t-<task_id>` for ongoing task exchanges.
- A worker handles one active task at a time. Each task records its `worker_id` and `agent_session_id`.
- Destroying `t-<task_id>` releases only the runtime queue consumer/subject state; persisted `agent_msg` history and `task_md_file` objects remain durable.

## 4. Delivery semantics and ack protocol

1. A worker fetches an execution request when its execution slot is free. The current SDK processes one delivery at a time; the D14 design keeps one executing session per worker.
2. Validate the envelope and schema, and check that `to.role` (when present) equals the worker's bound role. A malformed or mis-addressed message is acked-and-terminated (`Term`) and a `task.failed` with an error is sent, so it is not redelivered forever.
3. `POST …/attempts` to the registry (idempotent on task + agent). Outcomes:
   - `201` / existing own attempt → proceed
   - `409` terminal or leased by another → `Ack` and drop (a duplicate delivery)
4. While working, the SDK sends `msg.InProgress()` and `…/progress` every `ack_wait/3`. A harness runner sends them only while the harness process is alive and the task deadline has not passed (07 §3.5).
5. After the registry confirms the result and `…/complete` returns `200`, `Ack` the request. **A crash before this point causes redelivery**, and idempotent registration (same `request_id` and attempt) absorbs it.
6. On a retryable failure: call `…/fail`, then `Nak(delay)`, or `Term` if the registry says retries are exhausted.
7. Cancel: a `task.cancel` on the agent subject sets a cancellation flag the task context exposes (`task.cancelled`). The handler decides when to stop.

Dedup: the SDK keeps a bounded in-memory LRU of recent `message_id`s as a fast path. The authoritative dedup is the registry's attempt logic and `request_id`.

### D14 (planned): delivery after a worker binds a task

The shared module-role consumer delivers work to the Agent Bus client, which dispatches it to a local worker context within `max_concurrency`. A resumed task must go to its already bound context; use the registry's dispatch and runner-generation checks to reject stale deliveries. Persist the pause and recheck outbox event before acknowledging the original dispatch; do not hold its JetStream message open while waiting for an answer. Persist rechecks in a durable mailbox so a sender can still answer if the source session closes. A queued resume waits for the bound context's execution slot.

## 5. Who may publish what

| Publisher | Subjects |
|---|---|
| Registry / task creator | `c-<project_id>.<module_id>.<role_id>` (initial task dispatch), `t-<task_id>` (task messages and close) |
| Worker / Agent | `registry.agent.heartbeat`, `registry.agent.register`, `t-<task_id>` (task req/resp and replies via `reply_to`) |
| Agent Bus client subscribe | Its `role_message_queue` durable consumer (`c-<project_id>.<module_id>.<role_id>`), its active `task_message_queue` consumers (`t-<task_id>`), plus `_INBOX.>` for request/reply |

The model inside an agent harness has no NATS access at all. Only the runner process holds the NATS credentials (07 §3).

## 6. Core NATS use

- Heartbeats (every 10 s) and quick liveness/capability queries. Loss is acceptable.
- Short request/reply between agents uses a timeout (default 5 s) and the SDK surfaces the timeout. It never falls back silently to a durable path.

## 7. Tasks (checklist)

- [ ] `streams.json` and apply logic with update-if-exists semantics (M1)
- [ ] `natsx.Provisioner`: create/delete consumers on membership change; reconcile command (M4)
- [ ] Outbox → `PublishMsg` with `Nats-Msg-Id` and ack check (03 §7)
- [ ] Subject builders and token validation shared with 04
- [ ] SDK consumer binding and fetch loop with concurrency cap and `InProgress` timer (07)
- [ ] Integration tests: single delivery to exactly one of N workers, broadcast to two roles, offline agent drains, redelivery after crash, `max_deliver` exhaustion, NATS restart while the outbox holds events
- [ ] Doc: `deploy/nats/README.md` with a subject / stream / consumer diagram

**Done when:** with 3 planner workers and 100 requests, each request is processed by exactly one worker, none is lost across a NATS restart, and no worker executes two tasks at once.
