# 02 — Registry Data Model (PostgreSQL)

Implements design §4.1 with concrete keys, constraints and the key queries. Migrations are numbered SQL files, forward-only, each tested against an empty DB and against the previous schema with sample data. The current schema includes module-scoped role membership and local worker-context bindings; the initial project-role model is retained only for migration compatibility.

Modules belong to a project, and each project membership has one module-role. A role-addressed task can be unbound, but its eventual worker context is an authorized local context of the bound agent. The registry enforces `max_concurrency`; retries retain both the agent and local worker-context binding. An agent session reference belongs to the task attempt, not the worker context.

Role instructions remain in the registry. Initial skill files are repository templates under `templates/`; registry-managed skill references and MinIO provisioning are deferred.

## Durable conversations (migration 010)

A task stores the current dispatch message ID and the latest opaque session reference. Each attempt retains its own session record. A wait batch belongs to a single attempt. Its rows store request order, expected sender, expiry and a unique response ID. The task transition trigger cancels unresolved waits on terminal transitions and marks expired waits. The running-attempt index releases the worker slot when the attempt parks.

Worker-addressed messages have an inbox worker and an optional acknowledgment time. Bound pending tasks can be rediscovered through the dispatch reference. All changes to messages, waits and outgoing deliveries use the project transaction lock. See [delivery and recovery](05-messaging-nats.md).

## Final publication (migration 011)

[`tasks.result_file_name`](../../registry/internal/migrations/011_final_task_file.sql) references a published task Markdown file. An active attempt may designate one file as final in the publication transaction. Earlier intermediate files remain available for review. If the worker loses its lease after publishing the final file, the replacement can complete the retry using that file without rerunning the handler.

## 1. Conventions

- Primary identifiers are globally unique prefixed UUIDs: `project-<uuid>`, `module-<uuid>`, `role-<uuid>`, `worker-<uuid>`, `task-<uuid>` (see 04 §3).
- Every table has `created_at timestamptz default now()`. Mutable tables also have `updated_at` (trigger).
- Status columns use `text` + `CHECK (... IN (...))`, not enum types, to allow additive migrations.
- Tenancy guard: project-scoped records retain `project_id` (and workers carry `project_id`, `module_id`, `role_id`) so cross-project references are rejected at the DB level.

## 2. Tables

### Identity and membership

```sql
projects(
  id text primary key,                         -- project-<uuid>
  name citext not null unique,
  creator text not null,
  description text,
  status text not null check (status in ('active','archived')) default 'active',
  created_at, updated_at)

project_details(
  project_id text primary key references projects(id),
  storage_prefix text not null,                -- logical s3 prefix, e.g. s3://agent-bus/<project>/
  repository_url text null,
  instructions text, configuration jsonb not null default '{}')
  -- configuration keys: max_delegation_depth, max_attempts_default, task_timeout_s,
  --                     max_document_bytes, allow_cross_trace_refs (false)

modules(
  id text primary key,                         -- module-<uuid>
  project_id text not null references projects(id),
  name text not null,
  creator text not null,
  description text,
  created_at, updated_at)

roles(
  id text primary key,                         -- role-<uuid>
  name text not null,
  description text,
  instructions text,
  permissions jsonb not null default '[]',     -- default permission set for the role
  input_schema jsonb null, output_schema jsonb null)

workers(
  id text primary key,                         -- worker-<uuid> (instance of a role)
  name text not null,
  role_id text not null references roles(id),
  module_id text not null references modules(id),
  project_id text not null references projects(id),
  workspace_path text not null,                -- <project_name>/<module_name>/<role_name>
  status text not null check (status in ('online','offline','disabled')) default 'offline',
  max_concurrency int not null default 1 check (max_concurrency > 0),
  last_heartbeat timestamptz, created_at, updated_at)

credentials(worker_id, key_id, secret_hash, expires_at, revoked_at, ...)  -- see 08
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

document_staleness(
  project_id, document_id, revision,                 -- the potentially stale revision
  caused_by_id, caused_by_rev,                        -- the newer source revision
  flagged_at, state text check (state in ('open','resolved','dismissed')),
  resolved_by_rev text null, note text,
  primary key (project_id, document_id, revision, caused_by_id, caused_by_rev))

tasks(
  id text primary key,                                   -- task-<uuid> (globally unique)
  name text not null,
  labels jsonb not null default '{}',
  role_id text not null references roles(id),
  worker_id text not null references workers(id),        -- carries role/module/project info
  workspace_path text not null,                          -- <worker.workspace_path>/<task_id>
  agent_session_id text null,
  status text check (status in ('created','pending','running','completed','failed','cancelled')),
  next_file_seq bigint not null default 1000000,         -- sequence service for <task_id>_<seq_number>.md
  created_at, updated_at)

task_md_files(
  file_name text primary key,                            -- <task_id>_<seq_number>.md (seq >= 1000000)
  task_id text not null references tasks(id),
  parent_dir text not null,                              -- <project_name>/<module_name>/<role_name>/<task_id>
  storage text not null default 'minio' check (storage = 'minio'),
  fields_in_md_file jsonb not null,                      -- trace_id, project_id, from, to, subject, history, content
  checksum_sha256 text null, size_bytes bigint null,
  created_at, published_at timestamptz null)
```

### Messaging and operations

```sql
messages(                                              -- persisted agent_msg history (kept after task queue close)
  id uuid primary key,
  task_id text not null references tasks(id),
  trace_id text not null,
  reply_to text not null,                              -- c-<project_id>.<module_id>.<role_id> or t-<task_id>
  from_endpoint jsonb not null,                        -- {"role_id": "...", "worker_id"?: "..."}
  to_endpoint jsonb not null,                          -- {"role_id": "...", "worker_id"?: "..."}
  content text not null,
  files jsonb null,                                    -- optional list of <task_id>_<seq_number>.md
  created_at timestamptz not null default now())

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

1. **Immutability:** a `BEFORE UPDATE OR DELETE` trigger on `document_revisions` allows only `reserved→published` and `reserved→abandoned`, and sets `checksum_sha256`, `size_bytes` and `published_at` at publish. It rejects every change once published. `document_dependencies` is append-only once the revision is published.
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
