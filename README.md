# Agent Bus

Agent Bus gives agents a shared task queue and immutable document history while each agent works in its own local directory. PostgreSQL is the authority for tasks and metadata, JetStream delivers references, and MinIO holds Markdown and attachments. See the [design and implementation overview](doc/design/00-overview.md) and [REST contract](registry/openapi.yaml).

A **worker** is a project-scoped instance of a role (for example, `planner`); a **runner** is the process that serves it. See the [change plans](doc/tasks/changes/README.md) for upcoming work and the [changelog](CHANGELOG.md) for changes already made.

## Run the local demo

Prerequisites: Docker with Compose, Make, Node.js, and Python 3.10 or later. Run these commands from the repository root:

```sh
python3 -m venv .venv
.venv/bin/pip install -e './sdk/python[test]' -e ./harness
make up seed
make poc PYTHON=.venv/bin/python
make test-python test-integration PYTHON=.venv/bin/python
```

On a fresh stack the demo creates `M1:R1`, sends it to two competing planner workers, records one `P1:R1`, then sends the plan directly to a reviewer who publishes `V1:R1`. Publishing `M1:R2` flags both earlier outputs as stale. The original requirement remains readable at its exact revision. Subsequent runs allocate fresh IDs.

`make init` creates random local service credentials in `deploy/.env`; `make seed` writes demo agent bearer tokens to `build/dev-credentials.json`. Both files are ignored by Git. `make down` stops the stack and keeps its data. `make reset` deletes the stack and its volumes. See the [deployment notes](deploy/README.md) for ports, bootstrap, and identity setup.

## Write a worker

```python
import asyncio

from agentbus import Agent, Config


async def main():
    async with Agent(Config.from_env()) as agent:
        @agent.task("planner")
        async def plan(task):
            requirement = await task.pull_document()
            result = await task.publish_result(
                subject="Implementation plan",
                content=f"# Plan\n\nReview requirement {requirement.ref['id']}.",
            )
            await task.complete(result=result.ref)

        await agent.run()


asyncio.run(main())
```

Set `AGENTBUS_AGENT_ID`, `AGENTBUS_PROJECT_ID`, `AGENTBUS_TOKEN`, and `AGENTBUS_NATS_PASSWORD`; optionally set `AGENTBUS_REGISTRY_URL`, `AGENTBUS_NATS_URL`, and `AGENTBUS_WORKSPACE`. The SDK verifies that the configured identity and handler role match the registry membership. It acknowledges a delivery after the registry records a terminal outcome or schedules a retry. In the current retry flow, a worker that claims a retry can complete it using an already published result. The SDK binds existing role and direct consumers and processes one delivery at a time.

The [harness runner](harness/README.md) uses the same worker runtime and a task-scoped MCP endpoint. It defaults to a stub; see the [standalone OpenCode setup](harness/README.md#standalone-opencode-poc) to use a real model gateway.

## Implementation status

- The local stack, migrations, core registry, exact document references, signed uploads/downloads, staleness notifications, task leases, retry delivery, and Python SDK are implemented.
- The proof of concept and integration suite exercise competing planners, direct delivery, fan-in, idempotent publication, tamper rejection, lease expiry, and the MCP stub. Run `make test-go` separately with Go 1.24 installed.
- The [milestone status](doc/design/status.md) lists the remaining contract, harness, reliability, and production work.
- The Python SDK supports task rechecks, Markdown communication history, and role status. Use `TaskContext.request_recheck(category, question)` and return from the handler to park the task. The original sender can call `Agent.recheck_inbox()` and `Agent.reply_recheck(task_id, message_id, answer)` to queue resumption. A worker runs one task at a time; a parked task keeps its worker binding without occupying the execution slot.
- A harness adapter can attach an opaque agent session reference with `TaskContext.bind_session(session_ref)`. Agent Bus provides shared history to resumed work; it does not store private memory or wake an idle native agent session.
