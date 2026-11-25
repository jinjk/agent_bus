# Local deployment

Run `make up seed` from the repository root. Compose starts PostgreSQL, NATS with JetStream, MinIO, and the Go registry. Registry startup applies migrations under a PostgreSQL advisory lock, enables bucket versioning, and reconciles the stream definitions. The registry also provisions the role and direct consumers for registered memberships.

| Service | Host binding |
|---|---|
| Registry REST | `127.0.0.1:8080` |
| PostgreSQL | `127.0.0.1:5432` |
| NATS and monitoring | `127.0.0.1:4222`, `127.0.0.1:8222` |
| MinIO API and console | `127.0.0.1:19000`, `127.0.0.1:19001` |

Override host ports in `.env` if needed. If you change `MINIO_PORT`, change `S3_PUBLIC_ENDPOINT` to the corresponding URL agents can reach. The registry uses `S3_ENDPOINT` internally; clients use the signed URLs it returns. Use `make migrate`, `make bootstrap`, and `make logs` to operate the services.

`make test-outage` needs exclusive use of the local stack. It stops NATS while a new task is recorded, restarts it, and checks delivery and completion after recovery.

The pinned MinIO development image reports `RELEASE.2025-09-07T16-13-09Z` and GNU AGPLv3. This stack tests that image's signed PUT/GET, SHA-256 integrity, and overwrite rejection. Production maintenance, licensing review, and compatibility testing against a second backend remain open. The local stack uses database owner and MinIO bootstrap credentials inside the registry container. Agents receive neither and upload using signed URLs. The registry currently starts only in `ENV=dev`.

The four demo NATS accounts have separate passwords and explicit pull and acknowledgement permissions. For another development agent, create the agent, role, and membership through the [REST contract](../registry/openapi.yaml), then run these commands against the running registry container:

```sh
docker compose --env-file deploy/.env -f deploy/docker-compose.yml exec -T registryd /app/busctl issue-creds AGENT
docker compose --env-file deploy/.env -f deploy/docker-compose.yml exec -T registryd /app/busctl acl PROJECT MODULE ROLE AGENT
```

Store the returned registry token securely. Apply the rendered ACL to a separate NATS user in the server configuration and reload NATS. `busctl revoke-creds KEY` revokes the REST token; NATS access is controlled independently by the server configuration. Worker role changes likewise require applying the updated NATS ACL.

For a local metadata backup, use `pg_dump` from the PostgreSQL service, redirecting its output to a safe location. To restore a working stack, keep the corresponding MinIO objects and version IDs alongside the database snapshot.
