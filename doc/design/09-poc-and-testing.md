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

Workers: `manager-1` (manager role), `planner-1`, `planner-2` (planner role, competing on `c-<project_id>.<module_id>.<planner_role_id>`), `reviewer-1` (reviewer role). Project `billing-platform` (`project-<uuid>`), module `invoicing` (`module-<uuid>`).

| Step | Action | Assertions |
|---|---|---|
| 1 | Manager creates task `task-<uuid>` and publishes an initial `agent_msg` (trace `trace-001`, `reply_to: t-<task_id>`) to `c-<project_id>.<module_id>.<planner_role_id>` with `task_md_file` `<task_id>_1000000.md` | `<task_id>_1000000.md` exists in MinIO under `s3://agent_bus/billing-platform/invoicing/manager/<task_id>/` with verified checksum before the `agent_msg` is published. |
| 2 | Exactly one planner worker receives the `agent_msg`, creates/binds `t-<task_id>`, fetches `<task_id>_1000000.md` into `billing-platform/invoicing/planner/<task_id>`, and replies on `t-<task_id>` with `<task_id>_1000001.md` | The other planner receives nothing. `<task_id>_1000001.md` contains `fields_in_md_file` (`trace_id`, `project_id`, `from`, `to`, `subject`, `history`, `content`) with the prior `agent_msg` in `history`. |
| 3 | Manager receives the reply on `t-<task_id>`, sends `agent_msg` with `action: "close"` to release `t-<task_id>`, then delegates a review task on `c-<project_id>.<module_id>.<reviewer_role_id>` | The runtime `t-<task_id>` queue is destroyed, while persisted `messages` and `task_md_file` objects remain readable. The reviewer's task is delivered to `reviewer-1`. |
| 4 | Reviewer consumes the planner's `task_md_file`, creates `t-<review_task_id>`, and replies with `<review_task_id>_1000000.md` | Full task communication history and `task_md_file` chain are retrievable by `trace_id` and `task_id`. |
| 5 | Sequence allocation check | Sequential uploads under the same task allocate `1000000`, `1000001`, `1000002`… with no gaps or overwrites. |
| 6 | Harness planner (M5b): repeat steps 1–2 with `planner-1` run by `agentbus-runner` and the stub harness | The stub pulls `<task_id>_1000000.md` and publishes `<task_id>_1000001.md` through the MCP tools only. The runner manages `t-<task_id>` and completion. `from`, `project_id`, `trace_id`, and `task_id` are stamped by the facade. |

Step 6 uses the stub harness in CI. A real harness (07 §3.3) is a manual smoke test, because model output is not deterministic.

## 3. Failure scenarios (all automated)

| # | Scenario | Expected result |
|---|---|---|
| F1 | Planner crashes mid-task (SIGKILL) after fetch | A replacement runner for the bound worker recovers the task's persisted `agent_msg` history and `task_md_file` objects under the same `task_id`. One final result only. |
| F2 | Planner crashes after `task_md_file` publish but before ack | Redelivered `agent_msg` finds its existing published file (via idempotency) and completes without creating a duplicate `<task_id>_<seq_number>.md`. |
| F3 | Duplicate delivery of the same `agent_msg` | Deduplicated by `agent_msg.id` / lease check (409 `LeaseConflict`), acked and dropped. No duplicate output. |
| F4 | Worker offline when the request is sent to `c-<project_id>.<module_id>.<role_id>` | The `agent_msg` waits in `ROLE_QUEUES`. When the worker returns, it processes it. Pending `t-<task_id>` messages drain on reconnect. |
| F5 | Upload fails or is truncated mid-way | Publish returns 422 (size/checksum). No published `task_md_file` row, no `agent_msg` emitted. Reconciler cleans up abandoned objects. |
| F6 | MinIO write succeeds, registry down at publish | The SDK retries with the same idempotency key. When the registry returns, publish succeeds. Meanwhile consumers cannot see the uncommitted file. |
| F7 | Registry crashes between MinIO verification and DB commit | Nothing is visible and the retry succeeds. After commit: the `agent_msg` is delivered after restart with no loss. |
| F8 | Outbox relay crash after NATS publish, before status update | Duplicate publish is dropped by `Nats-Msg-Id = agent_msg.id` dedup or consumer idempotency. |
| F9 | NATS down for 60 s | The registry keeps accepting publishes. On recovery everything is delivered in order per subject. |
| F10 | Concurrent sequence-number requests for the same `task_id` | The sequence service allocates strictly distinct monotonic numbers (`1000000`, `1000001`, …) with no collision. |
| F11 | Retries exhausted (handler always fails) | The task ends `failed` after `max_attempts` with backoff. Failure is reported on `reply_to` and `t-<task_id>` is closed via `action: "close"`. |
| F12 | Task closed/cancelled while running | `action: "close"` on `t-<task_id>` stops the active attempt, releases the runtime queue, and preserves persisted history. Late publishes are rejected. |
| F13 | Delegation loop (A→B→A…) | Rejected beyond `max_delegation_depth`. |
| F14 | Postgres restart | The registry reconnects, requests fail fast with retryable errors, and nothing is lost. |
| F15 | Harness exits without publishing | The runner fails the attempt as retryable. The task is retried up to `max_attempts`, then `failed`. No completion is reported. |
| F16 | Harness hangs (stub sleeps forever) | Progress heartbeats stop at the deadline, the process group is killed, and the attempt fails as retryable. The lease is not extended indefinitely. |
| F17 | Harness killed after publishing `task_md_file`, before exit | On redelivery the runner's pre-check finds the recorded file and completes without relaunching the harness. |
| F18 | `agent_msg` addressed to a `role_id` other than the worker's | The message is terminated and no attempt is started. |

### Planned worker-session scenarios (D14)

- Pause task A for recheck, then run task B on the same worker in a separate session. Deliver A's reply while B runs: A queues without interrupting B and resumes under the same task and session IDs. Competing claims, resumes and session wake-ups never run two task sessions on that worker.
- Deliver a recheck to the original sender's session when routable and to its durable inbox otherwise. Duplicate replies are harmless; unauthorized replies are rejected and a late reply cannot revive a terminal task.
- Replace a failed runner for the same worker: retrieve the ordered Markdown communication history without agent memory, leave unresolved rechecks parked and reject stale writes. Verify the history remains linked to the task and original session references after session replacement or task completion. Verify role status across multiple workers, including idle workers and unavailable workers with open tasks.

## 4. Security and hostile-input tests

- Authorization matrix: for every endpoint, agents without the permission, from another project, or with a revoked credential are denied (404/403).
- NATS ACL denial tests (08 §3).
- Hostile documents: YAML bombs, duplicate keys, oversized body, spoofed `from`/`project_id`/`trace_id` in front matter, `history` pointing at unpublished or other-project revisions, injection characters in IDs (`.`, `>`, `*`).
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
