# Changelog

## Unreleased

### Added

- Added `scripts/testenv.py` and Make targets for isolated reset, seed, cleanup and full integration runs. Each enabled integration pytest session starts with fresh data and shares one stack until teardown, including in CI.

- Migration 011 records a final Markdown file for recovery on retry. Use `publish_result(..., final=True)` to designate a final output. Intermediate files remain available during a wait.
- The MinIO client signs the checksum header so invalid PUT bodies are rejected before publication. The [verification record](doc/tasks/done/durable-conversations.md) includes live integration and outage results.

- Added correlated replies, worker inboxes and transactional waits with bound session recovery. Migration 010 adds dispatch references, inbox state and wait records.
- Updated the entity schema, SDK models, OpenAPI and shared protocol vectors. New Markdown publications include task identity and keep content in the body.
- Changed the JetStream transport filters and worker permissions. Coordinate upgrades using the [NATS rollout notes](deploy/nats/README.md).

- Bound claimed tasks to one worker and fenced active runs with runner leases. A recheck parks only the affected task; the original sender's reply queues it on the same worker without interrupting another task.
- Added durable recheck inboxes, task-linked Markdown communication history with optional opaque session references, and read-only worker status by role. No agent memory or native transcripts are stored.
- Added Python SDK and task-scoped MCP access to rechecks, communication history, and role status. Existing workers should be upgraded with the registry to recognize the new recheck event types.

### Documentation

- Defined **worker** as a stable project-scoped role instance and **runner** as the process serving it. Documented the planned one-running-task-per-worker rule, with one dedicated session per task and parked sessions freeing the worker to run another task.
- Documented the planned recheck flow: pause only the affected task, address the original sender's session or durable inbox, and use the existing `task_id` and `in_reply_to` to correlate and resume the same session.
- Described recovery by a replacement runner for the same worker, session cleanup when a task ends, and a read-only role status view that separates worker liveness, task lifecycle and reported activity.
- Clarified that Agent Bus maintains all task communication exchanged through the bus as durable, task-linked Markdown history. Agent session references support routing and provenance only; private memory and native session restoration are outside the system's scope.
- Updated the [design](doc/design/agent-message-bus-design.md#44-worker-sessions-and-rechecks-planned), [implementation plans](doc/design/00-overview.md), [implementation status](doc/design/status.md), and [harness documentation](harness/README.md) to separate planned behavior from the current retry flow and MCP stub.
- Added [doc/tasks/changes](doc/tasks/changes/README.md) for upcoming changes and [doc/tasks/done](doc/tasks/done/) for completed changes, including the [worker sessions and rechecks core implementation](doc/tasks/done/worker-sessions-and-rechecks.md).
- Moved the component documentation into [doc/design/](doc/design/00-overview.md) and updated internal links.
