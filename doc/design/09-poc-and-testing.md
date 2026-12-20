# 09 — PoC and testing

**Start each run with fresh data.** Unit tests use in-memory fixtures and temporary directories. Each integration pytest session gets one newly seeded stack. The tests in that session share it. No manual cleanup is needed before rerunning after a code change.

## 1. Running tests

Run from the repository root. Use Go 1.24 or a compatible newer toolchain for the registry and Python 3.10+ for the SDK. The integration runner also needs Linux or macOS, Node.js and Docker with Compose. Install the Python dependencies once.

```sh
python3 -m venv .venv
.venv/bin/python -m pip install -e './sdk/python[test]' -e ./harness
```

| Command | Coverage | Data used |
|---|---|---|
| `make test` | Go registry and Python SDK unit and contract tests | No running services. Go uses `-count=1` to execute tests again. |
| `make test-go` or `make test-python` | One side of the unit and shared vector suites | Same isolation as `make test` |
| `.venv/bin/python -m pytest -q harness/tests` | Harness launch and optional native adapter checks | Temporary workspaces. The native test uses `AGENTBUS_TEST_OPENCODE_BIN` and skips when it is unset. |
| `make test-integration` | Regular integration suite, including the PoC | One fresh stack |
| `make test-outage` | Stop and restart the test NATS service during publication | One fresh stack |
| `make test-fresh` or `python3 scripts/testenv.py test` | Regular integration and outage tests together | One fresh stack shared by both |

Two separate integration runs each create a stack. Use `make test-fresh` to pay the startup cost once for the full integration suite. The [CI workflow](../../.github/workflows/test.yml) runs unit and OpenAPI checks first, followed by harness tests and `make test-fresh`.

### Focused runs

Direct pytest runs use the same session fixture. Set `AGENTBUS_INTEGRATION=1` for regular integration tests and `AGENTBUS_OUTAGE_TEST=1` for the outage case. Without these flags, pytest skips the corresponding tests and a unit-only run does not start Docker.

```sh
AGENTBUS_INTEGRATION=1 .venv/bin/python -m pytest -q \
    tests/integration/test_durable_waits.py::test_concurrent_waits_and_recovery
```

### What gets reset

The [session fixture](../../tests/integration/conftest.py) uses [scripts/testenv.py](../../scripts/testenv.py) to manage the `agentbus-test` Compose project and `build/test-stack/`. The default development project, `deploy/.env`, development tokens and workspaces remain intact.

1. Before the first enabled integration test, acquire the checkout lock, discard old test credentials and workspaces, generate fresh credentials and loopback ports, and remove the previous test containers and volumes. This also handles state left by an interrupted run.
2. Build the registry from the checkout and start PostgreSQL, JetStream, MinIO and the registry. Registry startup applies migrations and provisions storage and streams.
3. Run `busctl seed-dev`. Check for four memberships, zero tasks, zero messages, zero Markdown records, three role consumers and empty JetStream streams. Save the worker tokens under `build/test-stack/`.
4. Run all selected cases against that stack. On normal session teardown, including after a failed assertion, remove the test containers, volumes and local test directory and release the lock.

**Within a run**, the seed checks apply only at session startup. Each case should create its own tasks, filter inbox and history assertions by task or message ID, and stop its workers. Avoid assertions about global counts or execution order. A test should pass both on its own and in the suite.

### Manual debugging and limits

- `make test-reset` creates a clean, seeded stack and leaves it running. Run `AGENTBUS_TEST_STACK=1 .venv/bin/python -m examples.poc.demo` to exercise it. Use `make test-clean` when finished. The next integration run discards that manual test data.
- **Keep `make reset` out of the test workflow.** It deletes development volumes. See the [deployment guide](../../deploy/README.md#isolated-test-environment) for script equivalents and credential locations.
- The lock prevents overlapping runs in one checkout. Separate checkouts on the same Docker daemon share the Compose project name. Run them sequentially and stop any manual test workers first.

## 2. What the live tests exercise

The [PoC](../../examples/poc/demo.py) runs four seeded workers. The [collaboration test](../../tests/integration/test_stack.py) drives the same code as the demo.

| Step | Action | Check |
|---|---|---|
| 1 | `manager-1` creates a task for the planner role. `planner-1` and `planner-2` compete for the dispatch. | One planner executes the initial planning step. |
| 2 | The planner publishes an intermediate Markdown plan, saves a session reference and requests review from `reviewer-1` with the planner role as `reply_to`. | The planner parks. The reviewer retrieves the referenced file and checks its task ID and body. |
| 3 | The reviewer replies with approval. | The registry matches `in_reply_to` to the review request. The planner resumes with the saved session reference and approval. |
| 4 | The planner completes the task. The manager reads its history. | The demo returns the task ID, files, execution count and request/response IDs. |

The [delivery design](05-messaging-nats.md) explains how an explicit reply address and a parent message ID let the registry resume the same conversation after a restart.

| Test module | Additional coverage |
|---|---|
| [test_stack.py](../../tests/integration/test_stack.py) | Upload verification and idempotency, worker ACLs, fan-in, retry ownership, recovery of a published final result after lease expiry, rechecks, runner replacement and MCP stub behavior |
| [test_durable_waits.py](../../tests/integration/test_durable_waits.py) | Atomic batch rejection, replies in reverse order, duplicate and unauthorized replies, bound recovery, cancellation and timeout |
| [test_outage.py](../../tests/integration/test_outage.py) | Task creation and Markdown publication while NATS is stopped, then outbox delivery and completion after restart |

See the [test isolation verification record](../tasks/done/test-run-isolation.md) for checks across successive runs.

## 3. Failure scenarios and coverage goals

This matrix describes target behavior. Section 2 lists the automated checks. For example, the outage test covers a stop and restart without enforcing the 60-second outage in F9.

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

### Worker-session coverage goals (D14)

- Exercise a recheck on task A while task B uses the same worker. A must queue without interrupting B and resume with its original binding.
- Check the sender inbox, duplicate and unauthorized replies, and late replies after terminal transitions.
- Exercise replacement runners, stale writes, ordered Markdown history and worker status with idle and unavailable workers. Native session wake-up remains separate from task recovery.

## 4. Security and hostile-input coverage goals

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

## 6. Remaining work

- Extend the failure matrix to cover process kills, database restarts and long outages under load.
- Expand the authorization matrix and hostile-input cases.
- Add migration tests against populated earlier schemas to CI. Starting with fresh volumes only verifies the empty-database path.
- Capture service logs on CI failure before teardown, with secrets excluded.
