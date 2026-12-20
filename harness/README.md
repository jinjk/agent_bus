# Task-scoped harness runner

Install alongside the Python SDK (`pip install -e ./sdk/python -e ./harness`). Run `agentbus-runner` with the worker environment described in the [root README](../README.md). The runner is the SDK process serving that worker. It opens a loopback MCP endpoint with a random token for each attempt, starts the bundled stub in a separate process, and closes the endpoint when that attempt ends. The subprocess receives the task endpoint and token, with no inherited registry or NATS credentials.

The endpoint exposes task context, task file names, Markdown publication, progress, failure and the message history embedded in each file. It has no tools for polling, claiming, acknowledging, or completing work. The runner decides completion from the registry's recorded result. The stub can publish, exit without output, or hang to exercise retry and process cleanup behavior.

## Standalone OpenCode (PoC)

The stub is the default. To run against a model gateway, install the pinned
[OpenCode 2.4.2 native CLI](https://opencode.ai/docs/) and use the same worker
environment as for the stub:

```sh
# Supply AGENTBUS_MODEL_API_KEY through your environment or secret manager.
agentbus-runner --harness opencode --opencode-bin /path/to/opencode \
  --model your-model-id --base-url https://gateway.example/v1 --api-format chat
```

Use `--api-format responses` for a gateway implementing the OpenAI Responses API.
The runner generates the OpenCode configuration and renders the SDK's role skills
as instructions. It starts a fresh standalone process from the task workspace, gives it a temporary home, and connects it to the task-scoped MCP
endpoint. Model and MCP credentials are passed in the child environment, not on
the command line. The runner does not log the model transcript.

Use a trusted workspace for the PoC: OpenCode can discover configuration in
ancestor directories. The adapter allows task MCP tools and Markdown edits but
does not enable shell commands. Standalone mode and its tool permissions are
not filesystem or network isolation. Use an externally isolated environment
with a restricted writable workspace and network policy for unattended runs.

To check the pinned CLI against a local mock gateway:

```sh
AGENTBUS_TEST_OPENCODE_BIN=/path/to/opencode python -m pytest -q harness/tests
```

This checks that the native CLI can read a task through MCP, write a Markdown
file, and publish it through MCP without contacting a live model provider.
For a live smoke test, run the OpenCode worker against your gateway, dispatch a
planner task with a pinned input, then confirm the result was published and
the registry marked the task complete.

The MCP endpoint also exposes recheck, communication-history, and role-status tools. A committed recheck stops the stub's current turn and frees the worker to run another task. A harness adapter can bind an opaque session reference to read and reply to questions addressed to that session. An idle native session is not woken automatically; the original sender can answer from the durable SDK inbox. Agent Bus does not restore native conversations or manage agent memory.
