# Worker sessions, task rechecks, and communication history

**Status:** Core change complete in the registry, Python SDK, and stub harness. Automatic wake-up of an idle native agent session remains a follow-up; an active session can check its targeted inbox, and the original sender can answer from its durable inbox.

See the [worker session design](../../design/agent-message-bus-design.md#44-worker-sessions-and-rechecks-planned) and the [component design documents](../../design/00-overview.md).

## Scope

- Bind each claimed task to a worker. A worker executes at most one task at a time, and each agent session is dedicated to one task. A paused task retains its binding without occupying the execution slot.
- Let a worker request a recheck when instructions are unclear or risky. Route the question to the original sender's session when available, otherwise to the sender's durable inbox. A reply queues the same task to continue without interrupting the worker's current task.
- Keep all task communication exchanged through Agent Bus as durable Markdown history, linked to the task and, where available, the relevant agent session references. Those references are for routing and provenance only. Agent memory, native transcripts, and native session restoration are out of scope.
- Expose read-only status by role, listing workers and their tasks with worker liveness, task lifecycle, and reported activity shown separately.

## Implementation steps

1. Persist worker bindings, opaque agent session references, and runner generations in the registry. Enforce one executing task per worker across initial dispatch, resume, and session wake-up.
2. Add authorization, durable recheck and reply routing, and Markdown history indexing. Reuse `task_id`, `in_reply_to`, and exact document revisions. Make retries idempotent and register communication durably before acknowledging delivery.
3. Update the runner and SDK to park and resume tasks. A replacement runner serving the same worker can load the shared history without restoring agent memory. Preserve historical session associations even when the agent supplies a different session reference.
4. Add the role-status API and read-only tool. Update the public contracts and operator documentation as the behavior is implemented.

## Acceptance criteria

- While task A waits for a recheck, the same worker can run task B in a separate session. A reply to A does not interrupt B. Duplicate or late replies do not run A twice or revive an ended task.
- Rechecks reach the original sender's session or its durable inbox. The ordered Markdown history remains retrievable by task and associated session references after task completion or runner replacement, subject to access and retention rules.
- Recovery rejects writes from a stale runner and requires no access to agent memory. Role status distinguishes idle workers, running tasks, and parked tasks without exposing communication bodies.
