# Implemented scope

See [Running tests](09-poc-and-testing.md#1-running-tests) for local and CI commands. Each enabled integration session gets one fresh stack. The [isolation record](../tasks/done/test-run-isolation.md) documents verification across runs.

| Milestone | Implemented | Remaining |
|---|---|---|
| M0 Contracts | Shared schemas, Go and Python vector tests, OpenAPI description | Generated clients/server types and exhaustive vectors |
| M1 Infrastructure | Compose, randomly generated local secrets, migrations, stream and versioned bucket bootstrap | Split migrator/service identities and bucket lifecycle rules |
| M2 Registry core | Projects, roles, membership, REST heartbeat, task leases, deadlines and bounded retries | Complete authorization matrix, richer project administration and telemetry |
| M3 Publication | Reserve → authorize exact upload → upload → publish; checksums, lineage, staleness, exact signed downloads | Multipart/resume, orphan object collection and second S3 backend |
| M4 Delivery | Module-role and direct routing, durable outbox, per-subject ordering, membership consumers and local ACLs | Dynamic NATS credential provisioning, full broadcast subscription API and outage stress testing |
| M5 Python SDK | Document client, locally bounded worker-context dispatch, task workspaces, lease renewal and delivery retry | Document caching and stronger shutdown controls |
| M5b Harness | Task-scoped MCP listener, deterministic stub, and standalone OpenCode adapter [verified on the local stack with DeepSeek](../tasks/changes/opencode-harness-adapter.md#live-verification) | Sandbox and broader tool surface |
| M6 PoC | Live planner review and resume, harness recovery, NATS outage and [isolated integration runs](09-poc-and-testing.md) | Remaining scenarios in the full failure-injection matrix |
| M7 Hardening | Local-only deployment, basic metrics and audit log | Production TLS and secret management, quotas, tracing, benchmarks, Go SDK and later Java SDK |
| Worker sessions and rechecks | Worker-context bindings, one active task per context, recheck inbox and replies, Markdown history, runner fencing, read-only role status. See the [completed core change](../tasks/done/worker-sessions-and-rechecks.md). | Automatic wake-up of an idle native agent session, deferred beyond the initial adapter. |
| [Entity schema and task queues](../tasks/done/entity-schema-and-task-queues.md) | Prefixed IDs, immutable Markdown in the `agent-bus` bucket, shared vectors, and live Compose verification. The [registry maps logical addresses to NATS subjects](05-messaging-nats.md#1-routing). | Backfilling legacy v1 data remains deferred. |
| [Durable conversations](../tasks/done/durable-conversations.md) | Schema v2, explicit `reply_to`, parent matching via `in_reply_to`, worker inboxes, batch waits, bound resumption and recovery of a final publication (migrations 010–011). | Stress testing under sustained replay and outages. |

File reservation and upload authorization are separate. The registry signs the exact object bytes once the file name is known. A retry has a new dispatch message ID, so a stale delivery cannot claim a later attempt.
