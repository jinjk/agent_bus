# 01 — Infrastructure

Covers design Phase 1: NATS with JetStream, MinIO (S3), PostgreSQL, and local dev configuration.

## 1. Local development stack (`deploy/docker-compose.yml`)

| Service | Image (pin version/digest) | Ports | Notes |
|---|---|---|---|
| `nats` | `nats:2.10+` with `-js -c /etc/nats/nats.conf` | 4222, 8222 (monitor) | Volume for JetStream store. Config file holds accounts and users (dev). |
| `minio` | MinIO or S3-compatible (see §3) | 9000, 9001 | Volume for data. Versioning enabled on the bucket. |
| `postgres` | `postgres:16` | 5432 | Volume. |
| `minio-init` | `minio/mc` one-shot | — | Creates the bucket, policies and service user. Idempotent. |
| `nats-init` | `natsio/nats-box` one-shot | — | Creates streams and base consumers (see 05). Idempotent (add, or update if it exists). |
| `registryd` | built from `registry/` | 8080 | Added from M2; depends on the other three being healthy. |

Requirements:
- Healthchecks on every service (`pg_isready`, `nats server check`, `mc ready`).
- `deploy/.env.example` holds all endpoints and secrets. The real `.env` is git-ignored. No secrets are committed.
- Root `Makefile` targets: `up`, `down`, `reset` (drop volumes), `migrate`, `bootstrap`, `logs`, `test-integration`.
- The same config keys feed prod: `S3_ENDPOINT`, `S3_REGION`, `S3_BUCKET`, `S3_FORCE_PATH_STYLE`, `NATS_URL`, `NATS_CREDS`, `DATABASE_URL`.

## 2. NATS / JetStream

Stream and consumer definitions live in **one declarative file** (`deploy/nats/streams.json`), applied by `busctl bootstrap` and by `nats-init`. Details are in [05](05-messaging-nats.md). Infrastructure-level requirements:

- Server side: JetStream enabled, `max_payload` of 1 MB (messages carry references only), `max_file`/`max_mem` limits set.
- Accounts: one application account `BUS`, and a separate `SYS` account for monitoring. The registry user has broad publish rights. Agent users get generated, narrow ACLs (08).
- Dev config uses user/password. Prod uses NKey/JWT creds from `busctl issue-creds`.
- TLS is off in dev compose, but the config surface (cert/key/CA paths) exists from day one.
- Replication: single node in dev. Stream `replicas` is a config variable (3 in prod).

## 3. Object storage

- Single bucket `agent_bus` (override with `S3_BUCKET`). Persisted task Markdown documents (`task_md_file`) live under `<project_name>/<module_name>/<role_name>/<task_id>/<task_id>_<seq_number>.md` (no leading `/`, `<seq_number>` starting at `1000000`; see 06).
- Bucket versioning ON (protects against overwrite). A lifecycle rule aborts incomplete multipart uploads after 1 day.
- Bootstrap creates a **registry service identity** with get/put/list on the bucket and delete only under the staging prefix. Agents get **no** direct credentials.
- **MinIO edition check (blocking for prod, not for dev):** record which distribution is used (community server, vendor build, or another S3-compatible store). Record its maintenance and security-patch status and its licence in `deploy/README.md`. Add a CI job that runs the artifact integration tests against a second S3-compatible backend, to prove the endpoint stays swappable.
- Verify that the chosen backend supports: conditional writes (`If-None-Match: *`), `x-amz-checksum-sha256`, presigned PUT/GET, and `HeadObject` with checksum mode. If a feature is missing, log a startup warning and fall back to registry-side verification (06 §4).

## 4. PostgreSQL

- Version 16. A dedicated database `agentbus`. A migrator role has DDL rights; the service role has DML only.
- Migration tool: **goose** or **golang-migrate** (pick one). SQL-file migrations in `registry/internal/migrations/`, embedded in the binary, applied by `busctl migrate` and optionally at startup under an advisory lock.
- Extensions: `pgcrypto` (UUIDs) and `citext`. The MVP needs nothing else, since a recursive CTE handles traversal.
- Backups: documented `pg_dump` procedure for dev. WAL archiving is deferred to M7.

## 5. Configuration management

- A single typed config struct in `registry/internal/config` loaded from env (12-factor). Validation fails fast on startup.
- SDK config comes from env/file (`AGENTBUS_REGISTRY_URL`, `AGENTBUS_NATS_URL`, `AGENTBUS_CREDENTIALS`, `AGENTBUS_AGENT_ID`, `AGENTBUS_PROJECT_ID`). A worker is bound to one project membership (D12), so the project is part of its configuration.

## 6. Tasks (checklist)

- [ ] `deploy/docker-compose.yml` with healthchecks and volumes
- [ ] `deploy/nats/nats.conf` and `streams.json`
- [ ] `minio-init` script (bucket, versioning, lifecycle, service user and policy)
- [ ] `.env.example` and `Makefile`
- [ ] Migration tool wired into `busctl migrate`
- [ ] CI job that brings the stack up and runs smoke checks (publish/consume a NATS message, put/get an S3 object, `SELECT 1`)
- [ ] `deploy/README.md` including the MinIO edition/licence note

**Done when:** `make reset up bootstrap` yields a healthy stack from scratch in under 2 minutes and the smoke test passes.
