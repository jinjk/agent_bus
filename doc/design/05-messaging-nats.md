# 05 — Durable messaging with NATS

## 1. Routing

Each project module and role has one logical listening address, `c-<project_id>.<module_id>.<role_id>`. A task has a globally unique conversation address, `t-<task_id>`. The registry translates these logical addresses at the JetStream boundary. A queue describes a destination. A `message_delivery` pairs a logical subject with one `agent_msg`.

| Stream | Wire filter | Retention | Consumer |
|---|---|---|---|
| ROLE_QUEUES | `c.*.*.*` | Work queue, seven days | Shared durable pull per module and role |
| TASK_QUEUES | `t.*` | Limits, seven days | Per-task durable created on claim |

For example, logical `t-task-<uuid>` becomes `t.task-<uuid>` on NATS. This keeps wildcard tokens separate and avoids capturing unrelated JetStream traffic. See [configuration and upgrades](../../deploy/nats/README.md).

The registry writes the envelope and outbox row in one database transaction. The relay publishes committed messages in subject order with the message ID as the deduplication key. JetStream uses its native reply channel for acknowledgments. The application keeps its explicit return address across retries, offline delivery and replay.

## 2. Dispatch and replies

1. A worker pulls a role dispatch when free, verifies its role, and claims the pending task. The registry checks project membership, module, role, worker binding and dispatch ID. The first successful claim binds the task.
2. A participant sends a message. The default return address is the task queue. The sender can also choose its own module-role address. A role-only recipient must identify a single task participant. Name a worker explicitly for other project members.
3. A reply references the parent message ID. The registry loads that message in the same project and task, verifies trace and reversed endpoints, and publishes to its stored return address. The new message's own return address controls the following hop. A role consumer acknowledges addressed replies without starting another task.
4. The SQL inbox supplies worker-specific messages and pending bound dispatches independently of shared-consumer delivery. This lets a restarted worker recover its work. The SDK calls the registered event handler and acknowledges successful processing. Handlers should use stable idempotency keys for side effects.
5. A terminal event with `action=close` releases the task consumer after publication. Cleanup is retried with the outbox. PostgreSQL history and MinIO files remain available.

The registry publishes application traffic. Worker NATS permissions cover their own role consumer and JetStream reply inboxes. The SDK sends heartbeats over HTTP. Core NATS request/reply remains available as a design option for short-lived RPC.

## 3. Waiting and recovery

A running worker can send 1–32 requests in a single wait action. The registry persists messages, outbox rows, expected endpoints and expiry, parks the attempt and changes the task to `waiting` in one transaction. Project mutation locks serialize replies, cancellation and expiry. A parked attempt has no running lease.

Each matching response resolves a single request. A second or expired response cannot resume the task. After the last match the registry sets the task to `pending` and persists a bound dispatch. The next claim creates a fresh running attempt and returns the response batch in request order. Timeout or an error reply fails the task. Terminal transitions cancel outstanding waits. The older recheck endpoint retains its separate `waiting_for_recheck` state.

## 4. Verification

The [demo](../../examples/poc/demo.py) exercises role dispatch, Markdown publication, review and bound resume. The [live tests](../../tests/integration/test_durable_waits.py) cover transaction rollback, independent waits, wrong-worker replies, restart, duplicate replies and terminal transitions. The [outage test](../../tests/integration/test_outage.py) verifies outbox delivery after NATS restarts. Run it with `make test-outage` on the [isolated stack](09-poc-and-testing.md#what-gets-reset). Sustained outages and replay under load remain open.
