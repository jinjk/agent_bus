# Task-scoped MCP stub

Install alongside the Python SDK (`pip install -e ./sdk/python -e ./harness`). Run `agentbus-runner` with the worker environment described in the [root README](../README.md). The runner is a regular SDK worker. It opens a loopback MCP endpoint with a random token for each attempt, starts the bundled stub in a separate process, and closes the endpoint when that attempt ends. The subprocess receives the task endpoint and token, with no inherited registry or NATS credentials.

The endpoint exposes task context, pinned inputs, output publication, progress, failure, and lineage. It has no tools for polling, claiming, acknowledging, or completing work. The runner decides completion from the registry's recorded result. The stub can publish, exit without output, or hang to exercise retry and process cleanup behavior.

This package currently launches the bundled deterministic stub only. It does not configure a real model harness, a role instruction renderer, or a filesystem/network sandbox for unattended execution.
