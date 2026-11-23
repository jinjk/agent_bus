# Implemented scope

| Milestone | Implemented | Remaining |
|---|---|---|
| M0 Contracts | Shared schemas, Go and Python vector tests, OpenAPI description | Generated clients/server types and exhaustive vectors |
| M1 Infrastructure | Compose, randomly generated local secrets, migrations, stream and versioned bucket bootstrap | Split migrator/service identities and bucket lifecycle rules |
| M2 Registry core | Projects, roles, membership, REST heartbeat, task leases, deadlines and bounded retries | Complete authorization matrix, richer project administration and telemetry |
| M3 Publication | Reserve → authorize exact upload → upload → publish; checksums, lineage, staleness, exact signed downloads | Multipart/resume, orphan object collection and second S3 backend |
| M4 Delivery | Role and direct routing, durable outbox, per-subject ordering, membership consumers and local ACLs | Dynamic NATS credential provisioning, full broadcast subscription API and outage stress testing |
| M5 Python SDK | Document client, single-delivery loop, lease renewal, delivery retry and result recovery | Attachment caching and stronger shutdown controls |
| M5b Harness | Task-scoped MCP listener, fixed subprocess stub and retry checks | Real model adapter, instruction renderer, sandbox and broader tool surface |
| M6 PoC | Live manager/planner/reviewer flow and focused integration tests | Remaining scenarios in the full failure-injection matrix |
| M7 Hardening | Local-only deployment, basic metrics and audit log | Production TLS and secret management, quotas, tracing, benchmarks, Go SDK and later Java SDK |
| Worker sessions and rechecks | Worker bindings, one active task per worker, recheck inbox and replies, Markdown history, runner fencing, read-only role status. See the [completed core change](../doc/done/worker-sessions-and-rechecks.md). | Real harness adapter and automatic wake-up of an idle agent session. |

Two interface details were made explicit during implementation. A separate `uploads` endpoint signs the exact object bytes once reservation IDs are known. Retries reuse the task request ID, but each JetStream delivery has a new message ID and stale deliveries cannot claim a later attempt.
