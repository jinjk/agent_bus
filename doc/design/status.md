# Implemented scope

| Milestone | Implemented | Remaining |
|---|---|---|
| M0 Contracts | Shared schemas, Go and Python vector tests, OpenAPI description | Generated clients/server types and exhaustive vectors |
| M1 Infrastructure | Compose, randomly generated local secrets, migrations, stream and versioned bucket bootstrap | Split migrator/service identities and bucket lifecycle rules |
| M2 Registry core | Projects, roles, membership, REST heartbeat, task leases, deadlines and bounded retries | Complete authorization matrix, richer project administration and telemetry |
| M3 Publication | Reserve → authorize exact upload → upload → publish; checksums, lineage, staleness, exact signed downloads | Multipart/resume, orphan object collection and second S3 backend |
| M4 Delivery | Module-role and direct routing, durable outbox, per-subject ordering, membership consumers and local ACLs | Dynamic NATS credential provisioning, full broadcast subscription API and outage stress testing |
| M5 Python SDK | Document client, locally bounded worker-context dispatch, task workspaces, lease renewal and delivery retry | Document caching and stronger shutdown controls |
| M5b Harness | Task-scoped MCP listener, deterministic stub, and standalone OpenCode adapter [verified on the local stack with DeepSeek](../tasks/changes/opencode-harness-adapter.md#live-verification) | Sandbox and broader tool surface |
| M6 PoC | Live manager/planner/reviewer flow and focused integration tests | Remaining scenarios in the full failure-injection matrix |
| M7 Hardening | Local-only deployment, basic metrics and audit log | Production TLS and secret management, quotas, tracing, benchmarks, Go SDK and later Java SDK |
| Worker sessions and rechecks | Worker-context bindings, one active task per context, recheck inbox and replies, Markdown history, runner fencing, read-only role status. See the [completed core change](../tasks/done/worker-sessions-and-rechecks.md). | Automatic wake-up of an idle native agent session, deferred beyond the initial adapter. |
| [Entity schema & task queues](../tasks/changes/entity-schema-and-task-queues.md) | Prefixed-UUID IDs, `entities.schema.json` codegen + shared Go/Python vectors, `agent_msg` (`action: "close"`), `task_md_file` (`<task_id>_<seq_number>.md` starting at `1000000` in MinIO `agent_bus/<project_name>/<module_name>/<role_name>/<task_id>/`), `ROLE_QUEUES` (`c-*.*.*`) & `TASK_QUEUES` (`t-*`), migration `008`, updated SDK/harness and unit tests. | Full Docker Compose integration and live PoC run against the migrated stack. |

Two interface details were made explicit during implementation. A separate `uploads` endpoint signs the exact object bytes once reservation IDs are known. Retries reuse the task request ID, but each JetStream delivery has a new message ID and stale deliveries cannot claim a later attempt.
