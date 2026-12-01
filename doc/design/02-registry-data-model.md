# 02 — Registry Data Model (PostgreSQL)

Implements design §4.1 with concrete keys, constraints and the key queries. Migrations are numbered SQL files, forward-only, each tested against an empty DB and against the previous schema with sample data. The current schema includes module-scoped role membership and local worker-context bindings; the initial project-role model is retained only for migration compatibility.

Modules belong to a project, and each project membership has one module-role. A role-addressed task can be unbound, but its eventual worker context is an authorized local context of the bound agent. The registry enforces `max_concurrency`; retries retain both the agent and local worker-context binding. An agent session reference belongs to the task attempt, not the worker context.

Role instructions remain in the registry. Initial skill files are repository templates under `templates/`; registry-managed skill references and MinIO provisioning are deferred.

## 1. Conventions

- Internal PK: `bigint generated always as identity` where a surrogate is needed. External identifiers are `text` columns with `CHECK` formats (see 04 §3).
- Every table has `created_at timestamptz default now()`. Mutable tables also have `updated_at` (trigger).
- Project-scoped human IDs are unique together with `project_id`: `(project_id, id)`.
- Status columns use `text` + `CHECK (... IN (...))`, not enum types, to allow additive migrations.
- Tenancy guard: every project-scoped table includes `project_id`, and every FK between project-scoped tables includes it too (composite FKs). Cross-project references are therefore impossible at the DB level.

## 2. Tables

### Identity and membership

```sql
projects(
  project_id text primary key,                 -- e.g. PROJECT-001
  name citext not null unique, description text,
  status text not null check (status in ('active','archived')) default 'active',
  created_at, updated_at)

project_details(
  project_id text primary key references projects,
  storage_prefix text not null,                -- logical s3 prefix, e.g. s3://projects/PROJECT-001/
  repository_url text null,
  instructions text, configuration jsonb not null default '{}')
  -- configuration keys: max_delegation_depth, max_attempts_default, task_timeout_s,
  --                     max_attachment_bytes, allow_cross_trace_refs (false)

agents(
  agent_id text primary key,                   -- stable, token-safe: ^[A-Za-z0-9_-]{1,64}$
  name text not null, description text,
  capabilities jsonb not null default '[]', metadata jsonb not null default '{}',
  status text not null check (status in ('online','offline','disabled')) default 'offline',
  max_concurrency int not null default 1 check (max_concurrency > 0),
  last_heartbeat timestamptz, created_at, updated_at)

roles(
  role_id text primary key,                    -- manager, planner, developer, reviewer...
  name, description, instructions text,
  permissions jsonb not null default '[]',     -- default permission set for the role
  input_schema jsonb null, output_schema jsonb null)

project_members(
  project_id text references projects, agent_id text references agents,
  module_id text not null, role_id text not null references roles,
  local_directory text null,                   -- path on the agent's host: the role-specific workspace; informational to the registry
  permissions jsonb not null default '[]',     -- additive overrides: task.create, doc.publish, ...
  primary key (project_id, agent_id),
  foreign key (project_id, module_id, role_id) references module_roles)

modules(project_id, module_id, name, primary key (project_id, module_id))
module_roles(project_id, module_id, role_id,
  primary key (project_id, module_id, role_id))
create index on project_members (project_id, module_id, role_id);

credentials(agent_id, key_id, secret_hash, expires_at, revoked_at, ...)  -- see 08
```

### Traces, documents, tasks

```sql
traces(
  project_id, trace_id text, root_document_id text, root_revision text,
  status text check (status in ('open','closed','cancelled')) default 'open',
  primary key (project_id, trace_id))

documents(
  project_id, document_id text, doc_type text,        -- 'M','P','D'... drives the ID prefix
  owner_agent_id text, current_revision text null,    -- last *published* revision
  next_revision_seq int not null default 1,           -- allocation under row lock
  primary key (project_id, document_id))

document_revisions(
  project_id, document_id, revision text, revision_seq int not null,
  trace_id text, task_id text null,
  author_agent_id text, author_role text,
  subject text not null, schema_version text not null,
  status text not null check (status in ('reserved','published','abandoned')),
  storage_id text not null, storage_layout text not null,
  storage_uri text not null,                          -- exact object key; legacy rows retain their prior URI
  checksum_sha256 text null, size_bytes bigint null,
  previous_revision text null,
  reserved_at timestamptz, reserved_until timestamptz, published_at timestamptz null,
  primary key (project_id, document_id, revision),
  unique (project_id, document_id, revision_seq),
  foreign key (project_id, trace_id) references traces,
  foreign key (project_id, document_id, previous_revision)
      references document_revisions (project_id, document_id, revision),
  check (status <> 'published' or (checksum_sha256 is not null and published_at is not null)))

document_dependencies(                                -- edges: dependent -> source (the "history")
  project_id, dependent_id, dependent_rev, source_id, source_rev,
  primary key (project_id, dependent_id, dependent_rev, source_id, source_rev),
  foreign key (project_id, dependent_id, dependent_rev) references document_revisions,
  foreign key (project_id, source_id, source_rev)       references document_revisions,
  check (not (dependent_id = source_id and dependent_rev = source_rev)))
create index on document_dependencies (project_id, source_id, source_rev);  -- reverse lookups

document_attachments(
  project_id, document_id, revision, rel_path text, content_type text,
  size_bytes bigint, checksum_sha256 text,
  primary key (project_id, document_id, revision, rel_path))

document_staleness(
  project_id, document_id, revision,                 -- the potentially stale revision
  caused_by_id, caused_by_rev,                        -- the newer source revision
  flagged_at, state text check (state in ('open','resolved','dismissed')),
  resolved_by_rev text null, note text,
  primary key (project_id, document_id, revision, caused_by_id, caused_by_rev))

tasks(
  project_id, task_id text, trace_id, parent_task_id text null,
  kind text check (kind in ('root','inference')),
  subject, description,   created_by_agent_id, module_id text not null,
  assigned_role text null, assigned_agent_id text null,   -- at least one non-null for kind=inference
  bound_worker_id text null, bound_worker_agent_id text null,
  status text check (status in ('created','pending','running','completed','failed','cancelled')),
  priority int default 0, deadline timestamptz null,
  attempt_count int default 0, max_attempts int not null,
  delegation_depth int not null, request_id text not null, -- stable ID for dedup
  result_document_id text null, result_revision text null,
  primary key (project_id, task_id), unique (project_id, request_id))

task_inputs(project_id, task_id, document_id, revision,     -- required inputs (fan-in)
  primary key (project_id, task_id, document_id, revision))

task_attempts(
  project_id, task_id, attempt int, agent_id, worker_id text, started_at, lease_expires_at,
  ended_at, outcome text check (outcome in ('running','succeeded','failed','timed_out','cancelled')),
  error text, primary key (project_id, task_id, attempt))
```

### Messaging and operations

```sql
messages(                                              -- audit trail only, never the delivery path
  message_id text primary key, project_id, trace_id, task_id,
  from_ref text, to_ref text, type text, document_id, document_rev,
  in_reply_to text, created_at, envelope jsonb)

outbox(
  event_id uuid primary key, project_id, subject text, msg_type text,
  payload jsonb not null, headers jsonb,
  status text check (status in ('pending','published','dead')) default 'pending',
  attempts int default 0, next_attempt_at timestamptz default now(),
  created_at, published_at)
create index on outbox (next_attempt_at) where status = 'pending';

idempotency_keys(key text, agent_id text, request_hash bytea, response jsonb, created_at,
  primary key (agent_id, key))                        -- TTL-pruned (24h)

audit_log(id, at, agent_id, action, project_id, target, detail jsonb)
```

### Planned worker-session extension (D14)

Use the project membership as the basis for worker identity. Persist the task-to-worker binding, current runner generation and opaque agent session references needed for routing. Atomically enforce one executing session per worker across claims, resumes and session wake-ups. Parked sessions have no execution lease. Add `waiting_for_recheck`, one outstanding recheck per task and durable reply routing. The `max_concurrency` field above is not a concurrency setting for this extension.

For each task communication, index its immutable Markdown revision by project, task, message ID, reply correlation, and applicable sender and recipient session references. Keep the original associations when a session reference changes. Use the existing exact input and output revision links where applicable; do not duplicate a published artifact to record a second relationship. Store no agent memory, memory pointer, or native transcript in the registry or artifact store.

## 3. Integrity rules implemented in the DB

1. **Immutability:** a `BEFORE UPDATE OR DELETE` trigger on `document_revisions` allows only `reserved→published` and `reserved→abandoned`, and sets `checksum_sha256`, `size_bytes` and `published_at` at publish. It rejects every change once published. `document_dependencies` and `document_attachments` are append-only once the revision is published.
2. **Dependency sources must be published:** a constraint trigger on `document_dependencies` insert checks that the source revision has `status='published'`.
3. **No cycles:** a new revision can only depend on already-published revisions, so cycles are structurally impossible. A defensive recursive-CTE check runs inside the publish transaction and is covered by a test.
4. **Same project and trace:** composite FKs enforce the same project. The publish service enforces the same trace unless `allow_cross_trace_refs` is set (D8).
5. **Revision chain:** `previous_revision` must be the document's current published revision (optimistic concurrency, D2). The first revision has null.
6. **Task state machine:** a trigger or service-layer guard allows only the transitions in 03 §4. Anything else is an error.
7. **Membership authorization:** the publisher's `author_role` must equal the agent's single role in the project (checked in the service via a FK-backed lookup). The `project_members` primary key guarantees there is only one.
8. **Addressing consistency:** if a task sets both `assigned_role` and `assigned_agent_id`, the agent's role in the project must equal `assigned_role` (service-layer check at creation).

## 4. Key queries

**Reverse dependency traversal (stale propagation, design §5.4):**

```sql
WITH RECURSIVE down AS (
  SELECT d.dependent_id, d.dependent_rev, 1 AS depth
  FROM document_dependencies d
  JOIN document_revisions r ON r.project_id=d.project_id
       AND r.document_id=d.source_id AND r.revision=d.source_rev
  WHERE d.project_id = $1 AND d.source_id = $2
    AND r.revision_seq < $3                     -- every older revision of the changed document
  UNION
  SELECT d.dependent_id, d.dependent_rev, down.depth+1
  FROM document_dependencies d
  JOIN down ON d.project_id=$1 AND d.source_id=down.dependent_id AND d.source_rev=down.dependent_rev
)
SELECT DISTINCT dependent_id, dependent_rev FROM down;
```

`UNION` (not `UNION ALL`) terminates on diamonds. Revision ordering uses `revision_seq`, never string comparison (`R10` vs `R2`).

Also implement: forward lineage (ancestors) by the same CTE reversed; revisions of document X; open stale items for agent A; tasks waiting on inputs.

**Task input readiness:** a task in `created` is ready when no `task_inputs` row joins to a `document_revisions` row whose status is not `published`.

## 5. Tasks (checklist)

- [ ] Migrations in dependency order: identity → traces/docs → tasks → outbox/ops
- [ ] `revision_seq` column and `next_revision_seq` allocation under row lock
- [ ] Immutability / published-reference / state-machine triggers, each with a SQL-level test
- [ ] Seed data (`busctl seed-dev`): roles (manager, planner, architect, developer, researcher, reviewer, tester, writer), a demo project and three agents, one role each
- [ ] sqlc (or equivalent) query layer under `internal/store` with transactional helpers (`WithTx`, serializable retry for the publish path)
- [ ] Query benchmark on 100k documents / 500k edges: recursive query under 50 ms for depth ≤ 10

**Done when:** every integrity rule fails loudly when violated by direct SQL, and traversal queries return correct results on diamond, chain and fan-out fixtures.
