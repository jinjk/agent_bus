# Change plans

Discuss proposed changes in chat. Update the [component design documents](../../design/00-overview.md) when design decisions are made, and record each planned change here in its own Markdown file with a descriptive name.

Each change plan should state its status, scope, implementation steps, and acceptance criteria. Link to the relevant design and component plans rather than duplicating them. Move completed change plans to [../done/](../done/) and use the [changelog](../../CHANGELOG.md) to record what actually changed.

## Planned changes

- Implement module-role queues, client-managed worker dispatch, role skills, task-local `doc/` and `input/` workspaces, and task-scoped MinIO artifact keys. See the [module-role and task workspace plan](module-role-task-workspaces.md).
- Follow-up: add a real harness adapter and automatic wake-up of idle agent sessions. See the [completed core change](../done/worker-sessions-and-rechecks.md) for context.
