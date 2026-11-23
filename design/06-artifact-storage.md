# 06 — Artifact Storage (S3 / MinIO)

Shared artifact plane (design §7). Standard S3 API only. No MinIO-specific calls, so the endpoint stays configurable.

## 1. Object layout

```text
s3://{bucket}/{project_id}/documents/{doc_id}/{revision}/result.md
s3://{bucket}/{project_id}/documents/{doc_id}/{revision}/files/{relative path}
```

- One self-contained prefix per immutable revision. `child_files` paths are relative to the revision prefix and sit under `files/`.
- The registry's `storage_uri` is the exact key of `result.md`. Keys are built **only** by the registry from validated IDs, never from client-provided paths. Attachment paths are normalized by the 04 §1.3 rules.
- The bucket name and endpoint come from config. URIs stored in the DB use the logical form and are resolved against the configured endpoint, so migrating storage is a config change plus a copy.

## 2. `s3x` abstraction (registry) and storage client (SDK)

Registry `s3x` interface (one real implementation, using the AWS SDK v2 for Go, and one in-memory fake for unit tests):

```text
PresignPut(key, expires, contentType, sha256, size, ifNoneMatch) -> url, requiredHeaders
PresignGet(key, expires) -> url
Head(key) -> {size, etag, sha256?, contentType}
Delete(key)
List(prefix) -> keys
Capabilities() -> {conditionalWrite, checksumSHA256, ...}   # detected at startup
```

The SDK only uses the presigned URLs returned by the registry with a plain HTTPS client. It has **no S3 SDK dependency and no S3 credentials**. This also keeps SDKs small in three languages.

## 3. Upload flow (agent side, driven by the SDK)

1. Compute the sha256 and size of `result.md` and each attachment locally.
2. `reserve` → presigned PUT URLs. Each is signed for that exact key, for `Content-Length`, for the `x-amz-checksum-sha256` header, and where supported `If-None-Match: *` (no overwrite). The TTL is short (15 min), within the 1-hour reservation.
3. PUT the attachments first, then `result.md` last. Large files use multipart (the registry returns multipart-part presigned URLs when size > 64 MiB), with retries and resume per part.
4. Call `publish` with the manifest (03 §3). The registry verifies before it commits.

Because visibility is decided by the registry row, upload order is a convenience. It also means a reader never sees a half-written revision.

## 4. Verification and integrity

- Registry-side verification on publish (03 §3 step 3): `Head` each key, check the size, and compare the checksum. If the backend returns the stored `x-amz-checksum-sha256`, trust it. Otherwise stream the object once and hash it (bounded by `max_attachment_bytes`). Record the capability used in the audit log.
- Checksums, sizes and content types are stored in `document_revisions` / `document_attachments`. Downloaders verify sha256 after download and fail on a mismatch (SDK default, not optional).
- Content type: the declared type is stored and served back; the SDK never auto-opens/executes. Add an allow/deny list per project config for dangerous types if needed.
- **No overwrite:** (a) conditional write where supported, (b) presigned URLs are issued only once per reservation and key, (c) bucket versioning ON as a safety net, (d) the registry credential has no overwrite path for published prefixes (there is no API that rewrites a published key), (e) the reconciler only deletes keys of `abandoned` or missing-row revisions.

## 5. Download flow

1. `GET …/revisions/{rev}` returns metadata plus a presigned GET for `result.md` and the attachment list (sizes and checksums). Presigned GETs are minted on demand with a short TTL (5–15 min).
2. The SDK pulls `result.md` first and attachments lazily/selectively (`doc.fetch_file(path)`), into the agent's own local workspace directory. The destination is always inside a SDK-chosen directory, so a malicious `child_files` path can't escape it (the path was already validated, and the SDK re-checks `realpath` is under the root).
3. Cache by `(project, id, revision, sha256)`. Immutability makes caching safe.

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
- [ ] Key builder with ID validation and attachment-path normalizer (shared test vectors with 04)
- [ ] Presign for PUT (single and multipart) and GET
- [ ] Publish-time verification (head + checksum, streaming fallback)
- [ ] SDK uploader/downloader with retries, resume, checksum verification and path-containment check
- [ ] Reconciler (03 §8) and `busctl verify-storage`
- [ ] Integration tests against two S3-compatible backends (01 §3). Tests cover: overwrite refusal, wrong-checksum rejection, expired URL, path traversal in `child_files`, multipart, interrupted upload then retry.

**Done when:** a published revision can't be changed by any agent action, a tampered or truncated upload is rejected at publish, and the same test suite passes on two S3 backends.
