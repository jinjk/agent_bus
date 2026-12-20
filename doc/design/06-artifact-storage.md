# 06 — Artifact Storage (S3 / MinIO)

Shared artifact plane (design §7). Standard S3 API only. No MinIO-specific calls, so the endpoint stays configurable.

## 1. Object layout

```text
s3://agent-bus/<project_name>/<module_name>/<role_name>/<task_id>/<task_id>_<seq_number>.md
```

- Persisted task Markdown documents (`task_md_file`) live in the `agent-bus` bucket (configurable via `S3_BUCKET`) under relative `parent_dir` `<project_name>/<module_name>/<role_name>/<task_id>` (no leading `/`; uses entity names for readability).
- Each document filename is `<task_id>_<seq_number>.md`, where `<seq_number>` is allocated by a sequence service starting at `1000000`.
- `task_md_file` carries `fields_in_md_file` (`trace_id`, `project_id`, `task_id`, `from`, `to`, `subject`, `history`, and the Markdown body as `content`). There are no separate non-Markdown attachments.
- Keys are built only from validated identifiers and the allocated sequence number, never from client-provided arbitrary paths.
- The bucket name and endpoint come from config. URIs stored in the DB use the logical form and are resolved against the configured endpoint, so migrating storage is a config change plus a copy.
- Store only bus-shared `task_md_file` documents in MinIO, not native agent session data or private memory. Keep `agent_session_id` in registry task metadata.

## 2. `s3x` abstraction (registry) and storage client (SDK)

The [registry storage client](../../registry/internal/s3x/s3.go) uses the AWS SDK for Go. The Python SDK receives short-lived signed URLs and headers. Only the registry needs storage credentials.

## 3. Upload flow (agent side, driven by the SDK)

1. Reserve a name under the current task. The registry allocates a sequence number and returns the file name and storage metadata.
2. Render the [Markdown document](04-protocol-schemas.md#1-persisted-task-markdown-document-task_md_file). Send its byte length and SHA-256 digest to the file's `uploads` endpoint. The registry returns a PUT URL valid for 15 minutes and signed headers.
3. PUT the exact bytes with the returned headers. The signature includes the checksum header and `If-None-Match: *` protects against overwrites. The document limit is 1 MiB.
4. Call `publish` with the size and digest. Use `final_attempt` only for a final result. Intermediate publications remain available for further exchanges.

## 4. Verification and integrity

The registry reads the object with a bounded GET and verifies the byte length and SHA-256 digest. It parses the Markdown and checks the task, project and author against the reservation and authenticated worker. A successful transaction stores the parsed fields, object version, checksum, size and publication time in `task_md_files`. A failed check leaves the file unpublished.

## 5. Download flow

The registry returns a signed GET for a published file, pinned to the stored version when available and valid for ten minutes. The SDK verifies downloaded bytes before use. See the [live tests](09-poc-and-testing.md#2-what-the-live-tests-exercise) for tamper rejection and recovery after publication.

## 6. Access control

- Agents have no S3 credentials. The registry mints presigned URLs only after checking project membership and permission: `doc.publish` for PUT on a reserved revision of that agent's reservation, and `doc.read` for GET on the project's published revisions.
- The registry's own S3 identity is limited by bucket policy to the one bucket. TLS is required for non-dev endpoints.
- Optionally (M7): per-project prefix policies so a compromised registry credential in one deployment can't reach other buckets.

## 7. Retention, backup, orphan cleanup

Placeholders to confirm (design §11):
- Published revisions: retained until the project is deleted (never auto-expire).
- Abandoned/orphan objects: deleted after a 24 h grace period by the reconciler (03 §8).
- Incomplete multipart uploads: aborted after 1 day by the lifecycle rule (01 §3).
- Backup: bucket replication or periodic `mc mirror` to a second target (documented in M7). The registry DB and the bucket must be restored to a consistent point. Provide a `busctl verify-storage` command that checks every published revision's objects and checksums against the DB.

## 8. Tasks (checklist)

- [ ] `s3x` interface, real implementation and in-memory fake
- [ ] Capability detection at startup and warning logs
- [ ] Key builder with ID validation (shared test vectors with 04)
- [ ] Presign for PUT (single and multipart) and GET
- [ ] Publish-time verification (head + checksum, streaming fallback)
- [ ] SDK uploader/downloader with retries, resume and checksum verification
- [ ] Reconciler (03 §8) and `busctl verify-storage`
- [ ] Integration tests against two S3-compatible backends (01 §3). Tests cover: overwrite refusal, wrong-checksum rejection, expired URL, multipart, interrupted upload then retry.

**Done when:** a published revision can't be changed by any agent action, a tampered or truncated upload is rejected at publish, and the same test suite passes on two S3 backends.
