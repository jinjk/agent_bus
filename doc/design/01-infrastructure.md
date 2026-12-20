# 01 — Infrastructure

Covers design Phase 1: NATS with JetStream, MinIO (S3), PostgreSQL, and local dev configuration.

## 1. Development and integration stacks

Both environments use [docker-compose.yml](../../deploy/docker-compose.yml). The registry applies migrations, provisions the versioned bucket and reconciles streams on startup. See [deployment](../../deploy/README.md) for service ports and bootstrap commands.

| Resource | Development | Integration tests |
|---|---|---|
| Compose project | `agentbus` by default | `agentbus-test` |
| Host ports | Configured loopback ports | Fresh loopback ports per run |
| Service configuration | `deploy/.env` | `build/test-stack/.env` |
| Worker tokens | `build/dev-credentials.json` | `build/test-stack/dev-credentials.json` |
| Worker directories | `build/<worker-name>/` | `build/test-stack/<worker-name>/` |
| PostgreSQL, JetStream and MinIO volumes | Persist across `make down`. `make reset` deletes them. | Recreated at session startup and removed at teardown |

For development, use `make up seed`. Integration runs set up their own services. Follow the [test guide](09-poc-and-testing.md#1-running-tests) for the lifecycle, focused runs and limits on concurrent checkouts. The remaining infrastructure sections include production design goals.

## 2. NATS / JetStream

Stream definitions live in [streams.json](../../deploy/nats/streams.json). The registry reconciles them on startup and provisions consumers for memberships and task claims. Details are in [05](05-messaging-nats.md). Infrastructure-level requirements:

- Server side: JetStream enabled, `max_payload` of 1 MB (messages carry references only), `max_file`/`max_mem` limits set.
- Accounts: one application account `BUS`, and a separate `SYS` account for monitoring. The registry user has broad publish rights. Agent users get generated, narrow ACLs (08).
- Dev config uses user/password. Prod uses NKey/JWT creds from `busctl issue-creds`.
- TLS is off in dev compose, but the config surface (cert/key/CA paths) exists from day one.
- Replication: single node in dev. Stream `replicas` is a config variable (3 in prod).

## 3. Object storage

- Single bucket `agent-bus` (override with `S3_BUCKET`). Persisted task Markdown documents (`task_md_file`) live under `<project_name>/<module_name>/<role_name>/<task_id>/<task_id>_<seq_number>.md` (no leading `/`, `<seq_number>` starting at `1000000`; see 06).
- Bucket versioning ON (protects against overwrite). A lifecycle rule aborts incomplete multipart uploads after 1 day.
- Bootstrap creates a **registry service identity** with get/put/list on the bucket and delete only under the staging prefix. Agents get **no** direct credentials.
- **MinIO edition check (blocking for prod, not for dev):** record which distribution is used (community server, vendor build, or another S3-compatible store). Record its maintenance and security-patch status and its licence in `deploy/README.md`. Add a CI job that runs the artifact integration tests against a second S3-compatible backend, to prove the endpoint stays swappable.
- Verify that the chosen backend supports: conditional writes (`If-None-Match: *`), `x-amz-checksum-sha256`, presigned PUT/GET, and `HeadObject` with checksum mode. If a feature is missing, log a startup warning and fall back to registry-side verification (06 §4).

## 4. PostgreSQL

- Version 16. A dedicated database `agentbus`. A migrator role has DDL rights; the service role has DML only.
- The [migration runner](../../registry/internal/migrations/migrate.go) embeds SQL files and applies them under an advisory lock on startup or through `busctl migrate`.
- Extensions: `pgcrypto` (UUIDs) and `citext`. The MVP needs nothing else, since a recursive CTE handles traversal.
- Backups: documented `pg_dump` procedure for dev. WAL archiving is deferred to M7.

## 5. Configuration management

- A single typed config struct in `registry/internal/config` loaded from env (12-factor). Validation fails fast on startup.
- SDK config comes from env/file (`AGENTBUS_REGISTRY_URL`, `AGENTBUS_NATS_URL`, `AGENTBUS_CREDENTIALS`, `AGENTBUS_AGENT_ID`, `AGENTBUS_PROJECT_ID`). A worker is bound to one project membership (D12), so the project is part of its configuration.

## 6. Tasks (checklist)

- [x] `deploy/docker-compose.yml` with healthchecks and volumes
- [x] `deploy/nats/nats.conf` and `streams.json`
- [ ] Production bucket lifecycle rules and separate service identity
- [x] `.env.example` and `Makefile`
- [x] Migration tool wired into `busctl migrate`
- [x] Isolated CI integration stack with PostgreSQL, JetStream and MinIO checks
- [x] `deploy/README.md` including the MinIO edition/licence note

**Startup goal.** A fresh test stack should become healthy in under two minutes and pass the seed checks.
