# Change plans

Discuss proposed changes in chat. Update the [component design documents](../../design/00-overview.md) when design decisions are made, and record each planned change here in its own Markdown file with a descriptive name.

Each change plan should state its status, scope, implementation steps, and acceptance criteria. Link to the relevant design and component plans rather than duplicating them. Move completed change plans to [../done/](../done/) and use the [changelog](../../../CHANGELOG.md) to record what actually changed.

## Planned changes

- Migrate entities, protocol schemas (`agent_msg`, `task_md_file`), listening–dispatch NATS queues (`c-`/`t-` with `action: "close"`), readable name-based workspaces, and MinIO `agent_bus` layout to the canonical schema. See the [entity schema and task queues plan](entity-schema-and-task-queues.md).
- Implement module-role queues, client-managed worker dispatch, role skills, task-local `doc/` and `input/` workspaces, and task-scoped MinIO artifact keys. See the [module-role and task workspace plan](module-role-task-workspaces.md).
- Add [OpenCode as the first real harness adapter](opencode-harness-adapter.md). Automatic wake-up of idle native sessions is deferred; see the [completed worker-session and recheck core](../done/worker-sessions-and-rechecks.md).
