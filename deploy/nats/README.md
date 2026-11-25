# NATS delivery

| Stream | Subject | Recipient |
|---|---|---|
| `TASKS` | `<project>.<module>.<role>` | One eligible local worker context on the shared module-role pull consumer |
| `DIRECT` | `project.<project>.agent.<agent>.message` | The agent's dedicated pull consumer |
| `EVENTS` | `project.<project>.event.>` | Independent observers |

The registry writes messages and outbox rows in the same transaction as the state change. The relay publishes a committed row, waits for a JetStream acknowledgement, and marks the row delivered. The message's ID is also the JetStream deduplication key. Task retries emit a new delivery while keeping the underlying task and request identifiers stable. Use the registry's task state to determine whether a delivery still applies. The legacy `project.<project>.role.<role>.request` subject remains in the stream during migration.

Agents receive permissions for specific consumer API subjects. Workers get the exact durable names from their membership response. Durable consumers are scoped by project, module, and role; workers sharing the same module-role queue use the same pull consumer. The bundled demo retains its existing direct-message durable. Heartbeat identity is verified through the REST endpoint in the current SDK. See [deployment notes](../README.md) for user provisioning.
