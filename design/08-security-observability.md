# 08 — Security and Observability

Design §8 (Reliability: authentication, authorization, ACLs, TLS) and open decisions on authentication, deployment and observability.

## 1. Authentication

| Surface | Mechanism (MVP) | Later |
|---|---|---|
| Registry REST (agents) | Per-agent bearer token (random 256-bit secret; only the hash is stored in `credentials`, with a `key_id` prefix for lookup). Expiry and rotation supported. | mTLS or OIDC client-credentials |
| Registry REST (admin / humans) | Separate admin tokens with the `admin` scope | OIDC for humans, UI |
| NATS | One user per agent. Dev: user/password. Prod: NKey + JWT (decentralized) or auth callout against the registry | Account-per-tenant |
| S3 | No agent credentials. Registry presigned URLs only (06 §6) | — |
| Task-scoped MCP endpoint (harness agents) | Token minted by the runner per task attempt, accepted only on the runner's local endpoint and only until the attempt ends. The harness process never holds the registry token or NATS credentials (07 §3.6). | — |

- `busctl issue-creds --agent X` outputs the registry token and NATS creds **once**. Revocation (`revoke-creds`) takes effect on the next request for the registry, and kicks the NATS connection (via account JWT revocation or by removing the user).
- Agent identity in a document is **derived**, not claimed: the registry sets `author_agent_id` from the token and rejects front matter whose `from` role isn't the caller's role in that project. An agent has one role per project (D12), so there is nothing for the caller, or a model acting for it, to choose.

## 2. Authorization

Permission model: effective permissions = union of the default `permissions` of the agent's role in the project and the membership's `permissions`. Initial set:

| Permission | Allows |
|---|---|
| `doc.read` | Read published revisions and lineage in the project |
| `doc.publish` | Reserve and publish documents |
| `task.create` | Create/delegate tasks (subject to delegation depth) |
| `task.execute` | Claim attempts for tasks addressed to its role/agent |
| `task.cancel` | Cancel tasks it created (admin: any) |
| `project.admin` | Membership and configuration changes |

Rules (all tested):
- Every endpoint resolves `(token → agent) × (project_id) → permissions` before any other work. Cross-project access returns 404, not 403, to avoid leaking existence.
- `task.execute` is checked against the task's `assigned_role` / `assigned_agent`. An agent can't complete another agent's attempt.
- Planned worker sessions (D14): authorize execution writes against the bound worker, current runner generation and active session/attempt. Derive the recheck recipient from the authenticated source of the original request; authorize replies against that source. Apply project and recipient permissions to stored Markdown communication history. Status must not include message bodies or private agent memory.
- Authorization is based on the authenticated identity and registry state only, **never on document content or the `to` field**. Content is untrusted (design §8).

## 3. NATS ACLs (generated from memberships)

For each agent, `busctl`/registry renders (and re-renders on membership change):

- **subscribe:** `_INBOX.>`, the `$JS.API.CONSUMER.MSG.NEXT` / `$JS.ACK` subjects for its own pre-provisioned durables only, and `$JS.API.CONSUMER.INFO` for those consumers
- **publish:** `registry.agent.heartbeat`, `registry.agent.register`, `project.{p}.event.task.progress` for member projects, and optionally Core direct messages `project.{p}.agent.*.message` (policy flag)
- **deny:** all `$JS.API.STREAM.*`, consumer create/delete, `$SYS.>`, and any `project.{other}.>`

ACL tests are automated (09): an Agent Bus client cannot read another project's subjects or another module-role queue, cannot create/delete consumers, and can publish task progress only for its authorized module role.

## 4. Transport and data protection

- TLS for NATS, the registry and S3 in any non-dev environment (config surface from 01). Reject plaintext when `ENV=prod`.
- Secrets only via env/secret store. Never logged and never committed. `.env` is git-ignored. Token fields are redacted in logs and error bodies.
- Inputs: request body size caps, JSON depth limits, strict schema validation on every external input, parameterized SQL only, subject-token validation (04 §3).
- Rate limiting per agent on the registry (token bucket) and on publish size/count. Per-project quotas for storage and concurrent tasks.
- Hostile-content handling (04 §1.4, 07 §2.9): safe YAML, path containment, no execution.
- Harness agents (07 §3.6): document content is read by a model with tools, so "no execution" cannot be guaranteed by the SDK alone. Containment is the sandboxed working directory, the tool allowlist, the restricted network policy and the task-scoped token.
- Dependency hygiene: `govulncheck`, `pip-audit`, pinned image digests, and SBOM in CI (M7).

## 5. Audit

`audit_log` records: credential issue/revoke, membership changes, document reserve/publish, task create/cancel, staleness dismiss, admin actions. It includes the agent, project, action, target and request ID. It is append-only (no UPDATE/DELETE grant).

## 6. Observability

- **Logs:** structured JSON (slog / structlog). Standard fields: `request_id`, `project_id`, `trace_id`, `task_id`, `message_id`, `agent_id`, `document` (`id:rev`). The same correlation IDs are propagated into NATS headers (`Trace-Id`, `Message-Id`) and HTTP headers so one requirement can be followed end to end.
- **Metrics (Prometheus, `/metrics`):**
  - registry: request latency/error by route, publish duration by phase, verification failures, idempotent replays
  - tasks: counts by status, attempt timeouts, retries, queue age
  - outbox: pending count, oldest pending age, publish failures, dead rows
  - staleness: open items
  - agents: online count, heartbeat lag
  - NATS (via the exporter): consumer pending and ack-pending, redeliveries, stream bytes
  - S3: operation latency and errors
- **Tracing:** OpenTelemetry spans around registry handlers, the SDK task lifecycle and S3/NATS calls. The `trace_id` of the requirement is stored as an attribute (it is the business trace, distinct from the OTel trace ID).
- **Alerts (documented, not deployed in the MVP):** outbox oldest pending > 60 s, `dead` outbox rows > 0, any published revision failing storage verification, consumer redeliveries > threshold, reconciler orphan spike.
- **Health:** `/healthz`, `/readyz` (03 §2). SDK exposes `agent.health()` for embedding.

## 7. Tasks (checklist)

- [ ] Credential issue/verify/revoke and hash storage (M2)
- [ ] Permission resolver and per-endpoint authorization tests, including cross-project 404 (M2)
- [ ] NATS ACL generator and tests (M4)
- [ ] TLS configuration across services and a prod-mode plaintext guard (M7)
- [ ] Rate limits and quotas (M7)
- [ ] Audit log writes (M2 onwards)
- [ ] Metrics, structured logs, correlation-ID propagation (M2 onwards), OTel (M7)
- [ ] Security test suite in CI (09 §4)
- [ ] Threat-model note: malicious agent, compromised agent credential, malicious document content, replayed message, prompt injection of a harness agent
- [ ] Task-scoped MCP token and harness sandbox profile (M5b/M7)

**Done when:** the negative authorization matrix passes (agent × project × role × action), and every step in the PoC can be traced from logs by `trace_id` alone.
