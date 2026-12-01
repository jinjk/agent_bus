# 05 — NATS Messaging

Communication plane (design §6). Carries references and small payloads only. The registry outbox is the sole publisher of durable events, and agents publish only heartbeats and direct requests (see §5).

## 1. Subjects

```text
{project_id}.{module_id}.{role_id}              # work queue: tasks to a module role
project.{project_id}.agent.{agent_id}.message   # direct: completions, failures, cancels, stale notices
project.{project_id}.event.{event_type}         # broadcast: result.published, task.*, dependency.changed
registry.agent.register | heartbeat | unregister   # Core NATS (ephemeral)
```

The role work-queue subject is exactly `{project_id}.{module_id}.{role_id}` (for example, `proj1.billing.planner`): no `project` prefix, `request` suffix, worker token, or task token. Task type and identity are in the message envelope. `{event_type}` keeps dots (e.g. `result.published`), so subscribers can use `project.P.event.>`. All variable tokens are validated against the ID patterns in 04 §3 before they are interpolated into a subject, in both the registry and the SDKs. The stream retains the legacy `project.{project_id}.role.{role_id}.request` subject during rollout; SDKs bind the compatibility consumer only for the `default` module.

## 2. Streams

Defined in `deploy/nats/streams.json`, applied idempotently.

| Stream | Subjects | Retention | Storage | Limits | Notes |
|---|---|---|---|---|---|
| `TASKS` | `*.*.*` | WorkQueue | file | max_age 7d, max_msgs per subject 10k | One consumer per (project, module, role); consumers must have non-overlapping filters, which the WorkQueue policy requires |
| `DIRECT` | `project.*.agent.*.message` | Limits | file | max_age 7d | A durable consumer per agent; an offline agent drains the backlog on return |
| `EVENTS` | `project.*.event.>` | Limits | file | max_age 30d | Broadcast. Each interested role/agent has its own durable consumer (a filtered subset) |

- `duplicate_window`: 10 min on all streams. The publisher sets `Nats-Msg-Id = outbox.event_id`.
- Replicas: `${STREAM_REPLICAS}` (1 dev / 3 prod).
- `discard: new` with `max_bytes` on `TASKS`, so a flood is rejected loudly (the outbox then retries) instead of silently dropping work.
- Stream, consumer and subject naming has a version suffix policy: a breaking envelope change (new major) uses a `.v2` subject prefix and new streams, with a documented migration.

## 3. Consumers

| Consumer | Type | Config |
|---|---|---|
| `role-{project}-{module}-{role}` on `TASKS` | **Durable pull**, shared by Agent Bus clients serving the module role | `filter_subject={p}.{m}.{r}`, `ack_policy=explicit`, `ack_wait=60s` (extended with `InProgress` while working), `max_deliver=5`, bounded `max_ack_pending` across the consumer, `backoff=[5s,30s,2m,5m]`, `deliver_policy=all` |
| `agent-{project}-{agent}` on `DIRECT` | Durable pull, one per agent per project | `filter_subject=project.{p}.agent.{a}.message`, same ack settings |
| `evt-{project}-{agent}-{type}` on `EVENTS` | Durable pull, created by SDK subscription request | `filter_subject` for the types the agent asked for; allowed only for the member's project |

Provisioning: the registry periodically provisions a shared durable consumer for each module-role membership and a direct consumer for each agent. `busctl acl PROJECT MODULE ROLE AGENT` prints the required client permissions. The current implementation does not automatically delete obsolete consumers. Agent Bus clients never create or delete consumers; the client binds to its durable module-role consumer and dispatches deliveries to a suitable local worker context.

Rules:
- A work-queue subject addresses a project module role, not a worker. The Agent Bus client assigns each received task to an eligible existing worker or starts a worker according to its configured policy; worker identity is not part of the subject.
- A worker handles one active task at a time. A task's worker binding is recorded by the registry after claim; retries and resumes must honor that binding.
- Multiple roles receiving a broadcast: use `EVENTS` with one consumer per role (or per agent). Never share a consumer across roles.
- A direct-addressed task (`assigned_agent`) is published to the agent's `DIRECT` subject (type `inference.request`), not the role queue. If that agent is not a member, the registry rejects the task at creation.
- Agent-name or role changes: consumers are replaced, not renamed. The old consumer is deleted after its pending messages are drained or re-queued.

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
| Registry (outbox) | `*.*.*` (module-role tasks), `project.*.agent.*.message`, `project.*.event.>` |
| Agent | `registry.agent.heartbeat`, `registry.agent.register`; JetStream publish to `project.{p}.event.task.progress` (own project only); direct requests per policy |
| Agent Bus client subscribe | Its module-role durable consumer, its own `DIRECT` consumer inbox, permitted `EVENTS` consumers, plus `_INBOX.>` for request/reply |

The model inside an agent harness has no NATS access at all. Only the runner process holds the NATS credentials (07 §3).

Direct agent-to-agent messages and quick request/reply (Core) use the `project.{p}.agent.{id}.message` subject. They are for ephemeral queries only (loss acceptable). Anything durable goes through the registry so it gets an audit row and the outbox guarantees.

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
