# 07 — Agent SDK

Common SDK (design §9). Handles identity, registry discovery, subscription, local workspace, document parsing, artifact push/pull, task lifecycle, acks and retries. It is independent of any LLM or agent framework: the handler is plain user code. Agent harnesses are integrated on top of the SDK by a runner and a task-scoped MCP server (§3, design §9.1). OpenCode is the first planned real adapter.

Order: **Python (reference, M5)** → Go (M7) → Java (after). The Python SDK defines behaviour. The others pass the same conformance suite (04 vectors plus the scenario tests in 09).

## 1. Layered design (same layers in each language)

```text
┌─────────────────────────────────────────────┐
│ Agent / decorators  (@agent.task, @agent.on)│  public API
├─────────────────────────────────────────────┤
│ TaskContext · Document · PublishResult       │  task lifecycle, pull/publish
├─────────────────────────────────────────────┤
│ Runtime: queue dispatch, worker pool, leases,│
│          retry/backoff, dedup, cancellation  │
├──────────────┬──────────────┬───────────────┤
│ RegistryClient│ BusClient    │ ArtifactClient │  transport adapters
│ (REST)        │ (NATS/JS)    │ (presigned HTTP)│
├──────────────┴──────────────┴───────────────┤
│ Protocol: schemas, front-matter, IDs, subjects│  generated from /schemas
└─────────────────────────────────────────────┘
```

Each transport adapter has an interface and an in-memory fake, so handler code and the runtime are unit-testable without a stack.

## 2. Components

### 2.1 Identity and configuration
- Load `AGENTBUS_*` env / file config. Authenticate to the registry with a bearer token and to NATS with the issued credentials. Token refresh, if tokens expire.
- In the module hierarchy, the Agent Bus client serves a configured project/module/role queue. On startup it registers or verifies, begins heartbeats, and reads its authorized role configuration, skills and local directory. It dispatches each delivery to an eligible worker or starts a worker under configured limits; workers remain role-scoped.

### 2.2 Protocol layer
- Generated models for the envelope and events. Document model with front-matter parse/serialize that follows 04 §1.4 exactly.
- `DocRef(id, revision)` is an immutable value type. There is no constructor that omits the revision.
- Subject builders with token validation.

### 2.3 RegistryClient
- Typed methods per endpoint (generated from `openapi.yaml`). Automatic `Idempotency-Key` on mutations (stable across the SDK's own retries). Retry with jittered backoff on 5xx/429/network errors only. Maps problem+json to typed exceptions (`StaleBase`, `NotPublished`, `Forbidden`, `ChecksumMismatch`, `LeaseConflict`…).

### 2.4 BusClient

The worker pulls the shared role consumer, claims eligible work through the registry and polls its inbox for addressed messages and pending bound tasks. The registry manages the task consumer and publishes application traffic. See [routing](05-messaging-nats.md) and the [durable request API](#durable-request-and-reply-api-v2).

### 2.5 ArtifactClient
- Presigned PUT/GET over HTTPS for `task_md_file` objects in MinIO (`s3://agent-bus/<project_name>/<module_name>/<role_name>/<task_id>/<task_id>_<seq_number>.md`), sha256 verification on download, local cache keyed by sha256.

### 2.6 Workspace manager
- Worker workspace path: `worker.workspace_path = <project_name>/<module_name>/<role_name>` (uses entity names for readability).
- Task workspace path: `task.workspace_path = <worker.workspace_path>/<task_id>` (with `task.agent_session_id` recorded on the task).
- The SDK fetches referenced `task_md_file` documents (`<task_id>_<seq_number>.md`) listed in `agent_msg.files` into the task workspace and never automatically uploads workspace files unless explicitly published.
- Clean-up policy (keep on failure for debugging, delete on success, configurable).

### 2.7 Runtime / task lifecycle
Implements the ack protocol of 05 §4 exactly:

```text
fetch → validate (incl. module-role assertion) → select/start worker → registry.attempt(start) → [handler runs; auto progress/InProgress heartbeat]
      → handler returns / calls task.complete(result_ref) → registry.complete → ack
      → exception → classify → registry.fail(retryable) → nak(backoff) | term
```
- Execution: at most one running task per worker. In the planned session model, parked sessions do not use that slot; mailbox and lease housekeeping are not task execution.
- The Agent Bus client routes a retry or resumed task to its registry-bound worker; a new task may use an available worker or start a new one.
- Retry classes: transient infra errors (retry the SDK call), handler exceptions (retryable per user policy, default retryable up to `max_attempts`), `PermanentError` (not retryable), `Cancelled`.
- Graceful shutdown: stop fetching, let in-flight tasks finish (with a timeout), then nak the remainder.
- Dedup LRU on `message_id`, with `LeaseConflict` → ack-and-drop.

### 2.8 Public API (Python, matches design §9)

```python
agent = Agent(config)

@agent.task("planner")
async def plan(task: TaskContext):
    requirement = await task.pull_document()            # the exact revision in the request
    content = generate_plan(requirement.body)           # user's own code / LLM
    result = await task.publish_result(
        subject="Implementation plan",
        content=content,
        history=[requirement.ref],                      # explicit, exact refs
        recipients=["architect", "developer"],          # metadata only (D4)
    )
    await task.complete(result=result.ref)

@agent.on("inference.dependency.changed")
async def stale(event): ...

await agent.run()
```

The role argument of `@agent.task` is an assertion, not a subscription choice: `start()` fails if it differs from the role of the bound membership. A worker has one task handler.

Additional manager-side API: `agent.create_requirement(...)`, `agent.revise(doc_ref, new_content)` (sets `previous_revision`, retries once on `StaleBase` after re-reading, otherwise surfaces), `agent.delegate(task_spec)` (creates a task with inputs), `agent.lineage(ref, direction)`, `agent.get_document(ref)`.

`publish_result` performs reserve → upload → publish and returns only after the registry confirms (publish is durable before `complete`). `history` defaults to `[task.input_refs]` if omitted, which ensures the derivation chain is recorded. The SDK rejects an empty `history` for a non-root document unless `allow_empty_history=True`.

### 2.9 Safety defaults
- Document content is returned as inert data (`str`/bytes). There is no eval/exec and no following of URLs inside documents.
- Size limits on download and parse. Secrets are never logged (token redaction).
- `to` recipients are never treated as authorization.

## 3. Harness integration (runner + task-scoped MCP)

Design §9.1, decision D13. A harness owns its own model loop, so it cannot be registered as a plain handler. An MCP server is portable across harnesses but passive: it cannot start a turn, a blocking "wait for task" tool hits tool-call timeouts, and nothing wakes an idle session. So the SDK runtime keeps the loop and the harness becomes the body of the task handler.

### 3.1 Components (`harness/`, Python, on the SDK)

| Component | Responsibility |
|---|---|
| `agentbus-runner` | The SDK process serving one worker. Its single task handler is a harness adapter. The runner uses that worker's membership, local directory and harness configuration, and holds the registry and NATS credentials. |
| `agentbus-mcp` | Task-scoped tool facade over RegistryClient and ArtifactClient, served by the runner on a local endpoint. No BusClient access: no subjects, acks, leases or task polling. |
| Harness adapter | Per-harness glue: how to launch headless, how to pass the MCP endpoint, where static instructions live, how to read the outcome. Small by design. |
| `agentbus init --harness <x> --project <p>` | Renders the role environment into the local directory (§3.3). |
| Stub harness | A scripted executable that calls the MCP tools. Used in CI, where a real model cannot run deterministically (09). |

### 3.2 Task flow

```text
JetStream ─► BusClient ─► runtime (attempt, lease, retry, ack) ─► harness adapter
                                                                  ├─ pre-check: task already has a result? → complete, skip launch
                                                                  ├─ open MCP endpoint bound to (task_id, attempt), per-attempt token
                                                                  ├─ spawn harness headless, cwd = task doc/ workspace, fresh conversation
                                                                  │    prompt = task subject + description + input refs + definition of done
                                                                  └─ wait for exit | deadline | cancel, then close the endpoint
harness exit ─► runner reads the task from the registry ─► result recorded → registry.complete → Ack
                                                         └► none → registry.fail(retryable) → Nak | Term
```

### 3.3 Identity and role

- **Bound, not claimed.** Agent, project and role come from the runner's credentials and its membership. The facade fills `from`, `project_id`, `trace_id` and `task_id`; no tool accepts them as arguments.
- **Role skills and static environment.** `agentbus init` reads `GET members/me` and makes the role's configured skill files available to the harness, alongside role/project instructions, MCP configuration and tool allowlist. Skills explain role workflows, including how to use the task's `doc/` and `input/` directories. The runner refreshes the environment at start-up so configuration changes take effect.
- **Task prompt carries only the task.** Role text is not repeated per task. The role in the request is an assertion checked by the runtime (05 §4 step 2).
- **Fresh conversation per task.** The persistent environment provides focus; a conversation reused across tasks would leak context between traces and degrade under compaction.
- **Tool list follows permissions.** `delegate_task` is listed only with `task.create`. The registry still authorizes every call.

Indicative adapter settings. Only OpenCode is planned for the first adapter; confirm the details against the pinned release:

| Harness | Headless launch | Static instructions | MCP configuration |
|---|---|---|---|
| OpenCode | `opencode run "<prompt>"` in standalone mode | `AGENTS.md` | Runner-generated OpenCode config with the task-scoped MCP endpoint |
| Claude Code | `claude -p "<prompt>"` | `CLAUDE.md` | `.mcp.json` or `--mcp-config` |
| Codex CLI | `codex exec "<prompt>"` | `AGENTS.md` | `[mcp_servers.*]` in `config.toml` |
| Copilot CLI | `copilot -p "<prompt>"` | `AGENTS.md` / `.github/copilot-instructions.md` | `mcp-config.json` or `--additional-mcp-config` |

The adapter passes the MCP endpoint and the per-attempt token at launch through whichever mechanism the harness offers (per-invocation flag, generated config file, or environment).

For OpenCode, the runner selects the model and provider in its own config, sets the provider's `baseURL`, and supplies the model API key via the provider's configured environment variable. The inference credential is separate from the task-scoped MCP token. See the [OpenCode provider documentation](https://opencode.ai/docs/providers/) and the [adapter plan](../tasks/changes/opencode-harness-adapter.md).

### 3.4 MCP tool surface

Tools only. MCP prompts, resources and notifications are supported unevenly across harnesses and are not relied on.

| Tool | Behaviour |
|---|---|
| `get_task()` | Subject, description, input refs, deadline, definition of done |
| `pull_document(id, revision)` | Downloads the exact revision into `{task_id}/input/{id}-{revision}.md`, returns the path and front matter. |
| `publish_result(subject, content_path, recipients?, history?, output_key="result")` | Reserve → upload → publish. The selected Markdown file may come from the task's `doc/` workspace. `history` defaults to the task inputs. Returns the reference. |
| `report_progress(note)` | Emits `task.progress` |
| `fail_task(reason, retryable)` | Records a failure reason for the runner to report |
| `lineage(id, revision, direction)` | Read-only lineage query |
| `delegate_task(role, subject, description, inputs)` | Only with `task.create`; subject to delegation depth |

There is deliberately no `next_task`, `complete_task` or `ack`. Registry validation errors are returned as actionable tool errors so the model can correct and retry within the same run.

### 3.5 Completion, idempotency, liveness

- **Completion is the runner's decision.** After the harness exits, the runner completes the task if the registry has a result for it. Exit without a result, or a `fail_task` call, is a failure classified as in §2.7.
- **Redelivery pre-check.** Before launching, the runner reads the task. If a result is already recorded (crash after publish, F2), it completes without running the harness again.
- **Idempotent publish per task and output.** The key is `{request_id}:{output_key}`. Model output differs between runs, so a blind retry would hit the registry's request-hash conflict (03 §10). The facade therefore checks what the task has already published before reserving: the task's result reference in the registry, plus a per-task journal at `{task_id}/doc/published.json`. It returns the existing reference instead of publishing again. First publish wins; revising an output inside the same task is not supported in the MVP.
- **Liveness is the process, bounded by a deadline.** `InProgress` and `…/progress` are sent only while the harness process is alive. At `task_timeout_s` (or the task deadline) the runner kills the process group and fails the attempt as retryable.
- **Cancellation.** `task.cancel` terminates the harness process group; the attempt ends `cancelled`.
- **Concurrency.** A runner serves one worker and never executes two task sessions at once, including a recheck wake-up while another task is running.

### 3.6 Safety

Documents are untrusted, and here they are read by a model that can run tools, so prompt injection is the main risk.

- The harness process never receives the registry token or NATS credentials. Its only Agent Bus access is the local MCP endpoint and a token valid for one task attempt.
- Run the harness in a sandbox (container or OS-level) whose writable area is the local directory, with a minimal tool allowlist and a restricted network policy. Unattended runs with all tools auto-approved outside a sandbox are not supported.
- The prompt frames pulled documents as data. This is a mitigation, not a control; the controls are the sandbox, the allowlist and the task-scoped token.
- Everything the facade does is authorized by the registry against the runner's identity, so a subverted model can at worst publish a bad result for its own task.

### 3.7 Other modes

- **Task continuation (D14, planned).** Add task-scoped recheck tools and a read-only role status tool. A recheck parks the task's session and a reply queues another turn for the same task. A replacement runner can load the authorized Markdown communication history. The harness owns any native session continuation; the SDK does not manage agent memory. Never use one conversation for multiple tasks.
- **Model-driven polling** (a `next_task` tool in an interactive session): acceptable for a demonstration with a human present, not for unattended work. The model decides when to stop, and the remedies are harness-specific.

## 4. Packaging and tooling

- Harness tooling: `harness/` as a Python package depending on `sdk/python` and an MCP server library; entry points `agentbus-runner`, `agentbus-mcp`, `agentbus init`.
- Python: `sdk/python`, `pyproject.toml`, py3.10+, `httpx`, `nats-py`, `pydantic`, `PyYAML` (safe loader wrapped by the strict parser of 04 §1.4), `pytest` and `pytest-asyncio`, typed (`py.typed`), `ruff` and `mypy` in CI.
- Go: `sdk/go` module mirroring the layers, `nats.go` and the stdlib HTTP client.
- Java: `sdk/java`, Maven/Gradle, `jnats` and `java.net.http`, records for models. Only after the Go SDK stabilizes.
- Versioning: SDK semver, and a `protocol_version` compatibility table in `README`.

## 5. Tasks (checklist)

- [ ] Protocol models generated from `/schemas`, plus the parser (shares vectors with the registry)
- [ ] RegistryClient (generated + hand-written wrapper), error taxonomy
- [ ] ArtifactClient with checksum and containment checks
- [ ] BusClient: bind, fetch loop, ack helpers, heartbeat, reconnect
- [ ] Runtime: concurrency, lease/progress heartbeat, retry classes, shutdown, cancellation
- [ ] TaskContext/Document/Publish API; manager helpers (`create_requirement`, `revise`, `delegate`)
- [ ] In-memory fakes for all adapters and the unit-test suite
- [ ] Examples in `examples/poc/` (manager, planner, reviewer)
- [ ] SDK README with a quick-start and the failure-handling contract
- [ ] Go SDK (M7), Java SDK (later) passing the shared conformance and scenario suites
- [ ] `agentbus-runner` with the adapter interface, pre-check, deadline kill and cancellation (M5b)
- [ ] `agentbus-mcp` tool facade with per-attempt token and publish journal (M5b)
- [ ] `agentbus init` role-environment renderer (M5b)
- [ ] Stub harness for CI and OpenCode as the first real adapter; verify the launch and configuration details in §3.3 (M5b)
- [ ] Sandbox profile and tool allowlist for unattended runs (M7)

**Done when:** the design §9 snippet runs end to end against the local stack, and killing the worker at any line of the handler leads to a single correct published result after redelivery. For M5b: the same holds when the handler is the harness runner with the stub harness, including a harness that exits without publishing and one that hangs.

## Durable request and reply API (v2)

Use `TaskContext.request` for one request or `request_many` for a batch. Both park the attempt and return wait records. Return from the handler immediately afterward. The SDK invokes the handler again with a new attempt, the persisted session reference, and ordered `responses`. A Python stack or external harness process is never serialized.

```python
@planner.task(planner_role)
async def plan(ctx):
    if not ctx.responses:
        await ctx.set_session("review-" + ctx.task_id)
        await ctx.request("Approve?", to=reviewer_endpoint, timeout=600)
        return
    await ctx.publish_result(subject="Review", content=ctx.responses[0].content, final=True)

async def approve(message):
    await reviewer.reply(message, "Approved", key="review-" + message.id)

reviewer.events["request"] = approve
```

Use `final=True` when the file is the final result. After the handler returns, the SDK completes the active attempt. If the worker loses its lease after that publication, the next attempt can reuse the recorded result. Omit the flag for an intermediate plan that still needs review. See the [demo](../../examples/poc/demo.py).

The SDK uses `Agent.request` for HTTP operations. Use `Agent.reply` to answer an inbox message or `TaskContext.reply` to answer the current dispatch. A manual consumer can call `Agent.inbox()` and `Agent.acknowledge(message_id)`. The registry matches the stored request ID and endpoint even if a worker restarts.
