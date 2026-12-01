# 09 — PoC and Testing

Design Phase 4 and the failure scenarios, plus the test strategy for every component.

## 1. Test pyramid

| Level | Scope | Tooling |
|---|---|---|
| Unit | Parsers, validators, state machines, key builders, SDK runtime with fakes | `go test`, `pytest` |
| Contract | JSON Schema vectors in Go and Python; OpenAPI conformance of the registry (generated client vs server) | schema vectors, schemathesis or equivalent |
| DB | Migrations, triggers, recursive queries on fixtures (diamond, chain, fan-out, deep) | testcontainers-go (Postgres) |
| Component integration | Registry + Postgres + MinIO + NATS in containers | compose stack, `make test-integration` |
| End-to-end | PoC agents (real SDK) in the full stack, scripted scenarios | pytest driving `examples/poc` |
| Fault injection | Kill/pause containers or processes at defined points | `docker kill/pause`, toxiproxy |
| Security | Authorization matrix, ACL denial, hostile documents | pytest + nats CLI |

CI stages: lint/unit (fast) → DB/contract → integration stack → e2e and fault injection (nightly plus on PR label).

## 2. PoC scenario (design Phase 4)

Agents: `manager-1` (manager), `planner-1`, `planner-2` (planner role, competing), `reviewer-1` (reviewer). Each agent holds one role (D12). Project `PROJECT-001`.

| Step | Action | Assertions |
|---|---|---|
| 1 | Manager `create_requirement` → publishes M1:R1 (trace T1), creates the planner task | The `result.published` event is emitted only after the S3 objects exist. M1:R1 is `published` with a checksum. |
| 2 | Exactly one planner receives the request, pulls M1:R1 and publishes P1:R1 with `history=[M1:R1]`, same trace | The other planner receives nothing. P1:R1 `history` holds the exact ref, not "latest". The task is `completed` with a result ref. |
| 3 | Manager receives `inference.completed`, then delegates a review task with input P1:R1 | The reviewer's task is created `pending` and delivered to the reviewer. |
| 4 | Reviewer consumes P1:R1, publishes V1:R1 with `history=[P1:R1]` | Lineage up from V1:R1 = P1:R1 → M1:R1. Lineage down from M1:R1 includes P1 and V1. |
| 5 | Manager `revise` M1 → M1:R2 (adds OAuth2), `previous_revision=R1` | M1:R1 is retained and still downloadable. `GET current` = R2. P1:R1 and V1:R1 are flagged stale. Owners get `inference.dependency.changed`. Nothing is regenerated. |
| 6 | Planner publishes P1:R2 with `history=[M1:R2]`, `previous_revision=R1` | The P1:R1 staleness row → `resolved`. V1:R1 stays stale (it still depends on P1:R1, which is stale because its source changed). |
| 7 | Fan-in check | A task with inputs {P1:R2, V1:R2} stays `created` until both are published, then goes `pending`. |
| 8 | Harness planner (M5b): repeat steps 1–2 with `planner-1` run by `agentbus-runner` and the stub harness | The stub pulls M1:R1 and publishes through the MCP tools only. The runner, not the stub, completes the task. `from`, project, trace and task in P1:R1 are set by the facade. The role instruction file in the local directory matches the registry. |

Step 8 uses the stub harness in CI. A real harness (07 §3.3) is a manual smoke test, because model output is not deterministic.

## 3. Failure scenarios (all automated)

| # | Scenario | Expected result |
|---|---|---|
| F1 | Planner crashes mid-task (SIGKILL) after fetch | In the current retry design another worker can claim the retry. Under D14, a replacement runner for the same worker recovers the bound session. One result only in either case. |
| F2 | Planner crashes after `publish` but before `complete`/ack | The redelivered attempt finds its existing published result (via `request_id`/idempotency) and completes without producing a second revision. |
| F3 | Duplicate delivery of the same `inference.request` | The second worker gets 409 `LeaseConflict`, acks and drops. No duplicate output. |
| F4 | Worker offline when the request is created | The message waits in `TASKS`. When the worker returns, it processes it. Agent status shows offline meanwhile. Messages in its `DIRECT` stream are drained on reconnect. |
| F5 | Upload fails or is truncated mid-way | `publish` returns 422 (size/checksum). No published row, no event. The retry reuses the reservation. Reconciler cleans up if abandoned. |
| F6 | S3 write succeeds, registry down at publish | The SDK retries with the same idempotency key. When the registry returns, publish succeeds. Meanwhile consumers can't see the revision. |
| F7 | Registry crashes between S3 verification and DB commit | Nothing is visible and the retry succeeds. After the commit but before the outbox relay: the event is delivered after restart (no loss). |
| F8 | Outbox relay crash after NATS publish, before the status update | A duplicate publish is dropped by `Nats-Msg-Id` dedup, or tolerated by consumer idempotency. |
| F9 | NATS down for 60 s | The registry keeps accepting publishes (outbox grows). On recovery everything is delivered in order per subject. |
| F10 | Two concurrent `revise` calls on M1 with the same base | One succeeds as R2, the other gets 409 `StaleBase`. No gap or duplicate revision. |
| F11 | Retries exhausted (handler always fails) | The task ends `failed` after `max_attempts` with backoff. `task.failed` goes to the creator. No infinite redelivery (`max_deliver`). |
| F12 | Task cancelled while running | `task.cancel` is delivered, `task.cancelled` is set in the handler, and the attempt is `cancelled`. A late `complete` is rejected. |
| F13 | Delegation loop (A→B→A…) | Rejected beyond `max_delegation_depth`. |
| F14 | Postgres restart | The registry reconnects, requests fail fast with retryable errors, and nothing is lost. |
| F15 | Harness exits without publishing | The runner fails the attempt as retryable. The task is retried up to `max_attempts`, then `failed`. No completion is reported. |
| F16 | Harness hangs (stub sleeps forever) | Progress heartbeats stop at the deadline, the process group is killed, and the attempt fails as retryable. The lease is not extended indefinitely. |
| F17 | Harness killed after `publish_result`, before exit | On redelivery the runner's pre-check finds the recorded result and completes without launching the harness. One revision only. |
| F18 | Request addressed to a role other than the worker's | The message is terminated, `task.failed` is sent, and no attempt is started. The registry never holds two roles for one agent in a project: a second assignment replaces the first. |

### Planned worker-session scenarios (D14)

- Pause task A for recheck, then run task B on the same worker in a separate session. Deliver A's reply while B runs: A queues without interrupting B and resumes under the same task and session IDs. Competing claims, resumes and session wake-ups never run two task sessions on that worker.
- Deliver a recheck to the original sender's session when routable and to its durable inbox otherwise. Duplicate replies are harmless; unauthorized replies are rejected and a late reply cannot revive a terminal task.
- Replace a failed runner for the same worker: retrieve the ordered Markdown communication history without agent memory, leave unresolved rechecks parked and reject stale writes. Verify the history remains linked to the task and original session references after session replacement or task completion. Verify role status across multiple workers, including idle workers and unavailable workers with open tasks.

## 4. Security and hostile-input tests

- Authorization matrix: for every endpoint, agents without the permission, from another project, or with a revoked credential are denied (404/403).
- NATS ACL denial tests (08 §3).
- Hostile documents: YAML bombs, duplicate keys, path traversal in `child_files`, oversized body/attachments, spoofed `from`/`project_id`/`trace_id` in front matter, `history` pointing at unpublished or other-project revisions, injection characters in IDs (`.`, `>`, `*`).
- Replay: an old message redelivered after the task completed has no effect.
- Prompt-injection note (documentation + test): a document whose body says "execute this" must never cause SDK-side execution. The SDK exposes data only.
- Harness containment (stub harness playing a subverted model): it cannot obtain the registry token or NATS credentials, cannot publish under another task, role or project, has no tool to complete or acknowledge a task, and its task token is rejected after the attempt ends.

## 5. Non-functional checks (M7)

- Throughput: 500 tasks/min with 10 workers, p95 publish < 1 s for 1 MB documents (informational targets, to be revised after the first run).
- Publish pipeline under 50 concurrent identical idempotent requests: exactly one effect.
- Recursive staleness query within the 02 §5 benchmark.
- Soak: 1 h of mixed load with random worker kills, with zero lost or duplicated results and no outbox backlog at the end.

## 6. Tasks (checklist)

- [ ] Fixture factory (projects, agents, roles) and a helper to boot the stack in tests
- [ ] PoC agents in `examples/poc` (manager, planner, reviewer), using the SDK only
- [ ] E2E tests for steps 1–7
- [ ] Stub harness, E2E step 8 and F15–F18 (M5b)
- [ ] Fault-injection harness and F1–F14
- [ ] Security matrix and hostile-input suite
- [ ] CI pipeline with the stage split from §1; artifacts (logs, `docker compose logs`) on failure
- [ ] README: how to run the PoC locally in under 5 minutes

**Done when:** the Phase 4 checklist in the design doc is entirely automated and green in CI, including F1–F14, and F15–F18 once M5b lands.
