# Durable conversations and entity contracts

**Status** Implemented and verified on a clean development stack. See the [canonical schema](../../schema/entities.schema.json), [protocol](../../design/04-protocol-schemas.md), [NATS design](../../design/05-messaging-nats.md) and [worker sessions](../done/worker-sessions-and-rechecks.md).

## Scope and priorities

| Priority | Component | Change |
|---|---|---|
| P0 | Task | Allow unclaimed tasks. Include project, module, trace, status and description. |
| P0 | Markdown | Use a human-readable subject and one authoritative body. |
| P0 | Paths | Match registry and SDK segment validation. |
| P0 | Response routing | Keep explicit reply_to and honor authorized destinations. |
| P1 | Messages | Add in_reply_to, message_type and created_at. |
| P1 | Storage | Add task identity, checksum, size and publication time. |
| P1 | Document fields | Extract reusable fields. Bound ordered history by the header budget. |
| P1 | Queues | Separate queue identity from delivery records and route by recipient. |
| P1 | Correlation | Match replies to requests independently inside a task. |
| P1 | Execution | Persist waits, release leases and resume sessions after replies. |
| P2 | Contracts | Version the schema, reject empty roots and reuse definitions. |
| P2 | Tooling | Generate models from definitions and align OpenAPI. |
| P2 | Tests | Expand shared vectors, migration and integration coverage. |

Keep prefixed entity IDs, UUID message IDs, PostgreSQL history and transactional outbox, JetStream durable delivery, name-based MinIO paths and Markdown-only documents. Use trace_id across a workflow, task_id for the conversation, reply_to for the next destination and in_reply_to for the direct parent. No extra correlation ID. Reserve native Core NATS request/reply for short-lived RPC.

## Implementation and acceptance criteria

1. **Entity consistency** Update definitions, examples, diagram, readers and generator. Pending tasks validate without workers. Existing documents and messages remain readable. Reject inconsistent identities, unsafe paths and ambiguous new Markdown.
2. **Messaging** Validate sender, recipient and destination. Route replies via the stored parent. Test concurrent exchanges, unauthorized routes and historical messages. Keep JetStream acknowledgments separate.
3. **Durable execution** Register waits and outgoing messages atomically. Match each response once, handle expiry and cancellation, and make the original session runnable after a restart. Late replies cannot revive terminal tasks. Expose SDK request and reply methods.
4. **Integration** Align API and design docs. Regenerate artifacts, run shared Go and Python suites and test PostgreSQL, NATS and MinIO where available. Record verification and rollout constraints.

Deploy compatible readers before enabling new writers. Retain old stored envelopes and avoid rewriting immutable documents.

## Implementation record

| Phase | Result |
|---|---|
| 1 | Version 2 definitions, example, ER diagram, field-driven model generation, path checks and legacy readers implemented. |
| 2 | Parent-based routing, scope checks, endpoint validation and worker-addressed inbox implemented. |
| 3 | Migration 010, ordered batch waits, session re-entry, error, expiry and cancellation handling implemented. |
| 4 | API, demo, harness and tests aligned with the Markdown contract. Migration 011 records a final file for recovery after worker loss. |

The SDK returns wait records after parking. A new handler invocation receives the saved session reference and response batch. A role queue or the current task can receive replies. Arbitrary cross-task destinations are outside the implemented authorization model. Logical addresses are stable. The [transport upgrade guide](../../../deploy/nats/README.md) describes the new stream filters and worker permissions.

### Verification

- Run `go test ./...` and `go vet ./...` from `registry`.
- Run `python3 -m pytest sdk/python/tests -q` at the repository root. Run `node schemas/generate.mjs` twice and compare tracked artifacts.
- Run `python3 -m pytest harness/tests -q` and `python3 scripts/testenv.py test`. The latter creates and removes an isolated, seeded Compose stack and includes the NATS outage test.

### Results on 2026-12-20

- Go tests and vet passed, as did 37 Python SDK tests. Regeneration was byte-identical.
- All 14 integration cases and the harness launch test passed against a clean PostgreSQL, NATS and MinIO stack. The optional native OpenCode test was skipped because its executable was not configured.
- The outbox drained all 48 messages. The failure and cancellation cases produced the expected terminal tasks.
- Verified migrations 010 and 011 against a populated 009 schema in a rollback-only transaction. The test preserved the legacy envelope and task and exercised the waiting transition.
- Two subsequent isolated runs built the registry with the repository Dockerfile. Both passed all 14 integration tests. The cleanup check preserved a nonzero pytest exit code and removed the temporary stack while the development stack stayed healthy.
