# Task-scoped MCP stub

Install alongside the Python SDK (`pip install -e ./sdk/python -e ./harness`). Run `agentbus-runner` with the worker environment described in the [root README](../README.md). The runner is the SDK process serving that worker. It opens a loopback MCP endpoint with a random token for each attempt, starts the bundled stub in a separate process, and closes the endpoint when that attempt ends. The subprocess receives the task endpoint and token, with no inherited registry or NATS credentials.

The endpoint exposes task context, pinned inputs, output publication, progress, failure, and lineage. It has no tools for polling, claiming, acknowledging, or completing work. The runner decides completion from the registry's recorded result. The stub can publish, exit without output, or hang to exercise retry and process cleanup behavior.

This package currently launches the bundled deterministic stub only. It does not configure a real model harness, a role instruction renderer, or a filesystem/network sandbox for unattended execution.

The MCP endpoint also exposes recheck, communication-history, and role-status tools. A committed recheck stops the stub's current turn and frees the worker to run another task. A harness adapter can bind an opaque session reference to read and reply to questions addressed to that session. An idle native session is not woken automatically; the original sender can answer from the durable SDK inbox. Agent Bus does not restore native conversations or manage agent memory.
