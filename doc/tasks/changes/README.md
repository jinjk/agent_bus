# Change plans

Discuss proposed changes in chat. Update the [component design documents](../../design/00-overview.md) when design decisions are made, and record each planned change here in its own Markdown file with a descriptive name.

Each change plan should state its status, scope, implementation steps, and acceptance criteria. Link to the relevant design and component plans rather than duplicating them. Move completed change plans to [../done/](../done/) and use the [changelog](../../../CHANGELOG.md) to record what actually changed.

## Planned changes

- Implement module-role queues, client-managed worker dispatch, role skills, task-local `doc/` and `input/` workspaces, and task-scoped MinIO artifact keys. See the [module-role and task workspace plan](module-role-task-workspaces.md).
- Add [OpenCode as the first real harness adapter](opencode-harness-adapter.md). Automatic wake-up of idle native sessions is deferred; see the [completed worker-session and recheck core](../done/worker-sessions-and-rechecks.md).

## Completed changes

- [Fresh test data for every run](../done/test-run-isolation.md)
- [Durable conversations and entity contracts](../done/durable-conversations.md)
- [Entity schema and task queues](../done/entity-schema-and-task-queues.md)
