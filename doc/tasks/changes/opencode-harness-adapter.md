# OpenCode harness adapter

**Status:** PoC adapter implemented and verified against live DeepSeek on the local Agent Bus stack.

## Scope

Use the [OpenCode native CLI](https://opencode.ai/docs/) as the first real harness for the [SDK runner](../../design/07-agent-sdk.md#33-identity-and-role). It can run headlessly against a configurable model gateway without an IDE. Keep the stub for CI. Codex and Claude Code adapters, native session restoration, and automatic idle-session wake-up are out of scope for this change.

## Implementation steps

1. Use OpenCode 2.4.2. Launch it headlessly from the task's `doc/` workspace with a fresh conversation, without relying on a shared OpenCode service.
2. Provide runner-controlled configuration for the model, provider API format, and base URL. Inject the model API key through the child process environment, not command-line arguments or generated files. Render the role instructions and skills, and connect only the task-scoped MCP endpoint using its per-attempt credential. Apply the [harness isolation rules](../../design/07-agent-sdk.md#36-safety); OpenCode standalone mode is not a sandbox.
3. Keep deadlines, cancellation, retries, and completion in the runner. Use registry state, not OpenCode output or exit status alone, to confirm publication. Keep the [existing recheck contract](../done/worker-sessions-and-rechecks.md) unchanged.

## Acceptance criteria

- On the target gateway, a headless smoke test exercises streaming model tool calls: the agent reads an exact task input, writes Markdown in its task-local workspace, and publishes through MCP. The runner completes the task from the recorded registry result. Shell tools are disabled for the PoC; running tests inside the harness is deferred until sandboxing is in place.
- An exit without a result or a timeout follows the existing failure path. Redelivery after a recorded publication does not relaunch the harness or publish a duplicate.
- The OpenCode process receives no registry or NATS credentials, and the model API key is absent from command-line arguments and generated config files.

See the [runner setup and smoke-test instructions](../../../harness/README.md#standalone-opencode-poc).

## Live verification

On 2026-11-27, JetStream delivered `TASK-118` to the planner running OpenCode
2.4.2 with `deepseek-flash` over Chat Completions. The agent pulled the synthetic
input `M56:R1` through MCP and published `P44:R1` to MinIO. The registry marked
the task complete on attempt 1. Reading the published revision back returned
`# 42` and confirmed lineage to `M56:R1`.
