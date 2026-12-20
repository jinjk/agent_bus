# NATS delivery

| Stream | Stored address | Published subject | Stream filter |
|---|---|---|---|
| ROLE_QUEUES | `c-<project>.<module>.<role>` | `c.<project>.<module>.<role>` | `c.*.*.*` |
| TASK_QUEUES | `t-<task>` | `t.<task>` | `t.*` |

IDs include their entity prefixes. NATS wildcards match whole tokens. The registry translates the leading separator at the transport boundary and retains logical addresses in JSON, history and the outbox.

Only the registry publishes task traffic. Workers pull, inspect and acknowledge their shared role consumer using its exact name from membership. They subscribe to client inboxes for JetStream responses. The SDK retrieves addressed deliveries and bound resumes through the authenticated registry inbox. See the [delivery design](../../doc/design/05-messaging-nats.md).

Upgrade the registry, workers, NATS permissions and stream configuration together. Drain existing work first. Check existing durable consumer filters before switching. A deployment with old filters may require recreating the affected consumers after draining. Back up stream state and preserve the database and object store. Never reset volumes as part of this upgrade.
