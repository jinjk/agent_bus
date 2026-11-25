# Module-role queues and task workspaces

**Status:** Implementation in progress

## Scope

Implement the target design for module-scoped roles and task execution:

- Route work on the durable NATS subject `{project_id}.{module_id}.{role_id}`. Do not put a worker or task token in the subject.
- Let the Agent Bus client consume the shared module-role queue, assign a task to an eligible worker, or start a worker within configured limits. The registry remains authoritative for task claims and task-to-worker bindings.
- Load role skill files from repository `templates/` initially, with module-specific overrides. Skills describe role workflow and task workspace use; MinIO provisioning and registry-managed versions are deferred.
- Create a local task workspace at `{local_directory}/{task_id}/` with a writable `doc/` working directory and a read-only `input/` directory containing the exact referenced Markdown document revisions.
- Store published artifacts under the project/module/role/worker/task MinIO prefix with a unique opaque storage ID. Keep the mapping from logical document ID and revision to object keys in the registry. The task workspace is local; it is not a live MinIO prefix.

The existing project-scoped membership and routing behavior is the implementation baseline. This change introduces the module hierarchy and its associated schema, API, routing, worker-dispatch and workspace behavior.

## Design references

- [Architecture and target terminology](../../design/agent-message-bus-design.md#target-terminology)
- [Role skills and task workspace](../../design/agent-message-bus-design.md#role-skills-and-task-workspace)
- [NATS queue design](../../design/05-messaging-nats.md)
- [Registry data model](../../design/02-registry-data-model.md)
- [Registry service](../../design/03-registry-service.md)
- [Protocol schemas](../../design/04-protocol-schemas.md)
- [Artifact storage](../../design/06-artifact-storage.md)
- [Agent SDK and harness](../../design/07-agent-sdk.md)
- [Implementation overview and D15–D17](../../design/00-overview.md)

## Implementation steps

1. **Persist hierarchy and routing.** Add a forward-only migration for modules, module-role associations, task modules, local worker-context bindings and opaque storage IDs. Keep legacy document URIs readable.
2. **Implement module-role messaging.** Publish to `{project_id}.{module_id}.{role_id}` and provision a shared durable consumer per module-role. Keep a compatibility consumer for legacy default-module subjects and the worker token out of the subject.
3. **Build local worker dispatch.** The authorized Agent Bus client creates stable local worker contexts, dispatches tasks within `max_concurrency`, and claims through the registry. Retries and rechecks retain the task's worker-context binding.
4. **Add skills and workspaces.** Resolve skills from `templates/` (module-role override, role-specific file, then default). Create `{workspace}/{task_id}/doc` and `input`; copy exact Markdown revisions to `input/{document_id}-{revision}.md` and keep inputs read-only.
5. **Align MinIO artifacts.** Build task-scoped keys under `{project}/{module}/{role}/{worker}/{task}/documents/`. Use an opaque storage ID for each Markdown object and attachment prefix; preserve immutable publication and exact-revision retrieval.
6. **Validate and document.** Add focused migration, registry, SDK, NATS and storage tests. Update the architecture, operations and implementation status documents.

## Acceptance criteria

- A task for a module role is published to exactly `{project_id}.{module_id}.{role_id}` and contains its task ID and input document references in the envelope.
- A worker-context ID is never required in the NATS subject. The Agent Bus client dispatches work to local contexts under the agent's configured `max_concurrency`; the registry records and enforces the binding.
- Retries and rechecks return to the same bound local context; the registry rejects claims above the configured agent concurrency and stale runners cannot write.
- Repository skill templates explain role responsibilities and the `doc/` and `input/` workspace rules. Module-role and role-specific files override the default skill.
- The SDK places exact requested Markdown revisions in `input/`, makes the directory and files read-only, and creates `doc/` as the writable working directory. Workspace files are not uploaded unless explicitly published.
- Each published revision maps in the registry to immutable task-scoped MinIO object keys. Fetching by document ID and revision returns the correct Markdown and attachments with verified checksums.
- ACLs prevent clients from consuming another module-role queue or creating/deleting consumers. Migration and recovery tests show no lost, duplicated or misrouted tasks.

## Deferred

- Provisioning and version-pinning role skills in MinIO or the registry.
- Starting separate operating-system processes for worker contexts; this implementation uses local task contexts inside the authorized Agent Bus client.
- Removing the legacy project-role subject and consumer after deployments have drained old messages.
