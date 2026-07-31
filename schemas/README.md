# Schema Registry

How this pipeline uses Avro schemas and the Redpanda Schema Registry to enforce contracts between producers and consumers.

## Why a schema registry matters

In a streaming pipeline, producers and consumers are decoupled -- they run independently, deploy independently, and often belong to different teams. Without a shared contract, a producer can change the shape of an event and silently break every downstream consumer.

A schema registry solves this by:

1. **Storing schemas centrally.** Every schema version is registered and immutable. Consumers can look up the exact schema that was used to write a message.
2. **Enforcing compatibility.** Before a new schema version is accepted, the registry checks it against compatibility rules (backward, forward, or full). Incompatible changes are rejected at registration time, not discovered at 2 AM in production.
3. **Enabling schema evolution.** Fields can be added (with defaults) or deprecated without breaking existing consumers. The registry tracks which version each message was written with.

## Schema evolution rules

This pipeline uses **BACKWARD** compatibility by default, which means:

| Change | Allowed? | Why |
|--------|----------|-----|
| Add a field with a default value | Yes | Old consumers ignore unknown fields; new consumers use the default for old messages |
| Remove a field that had a default | Yes | Old messages still have the field; new consumers don't need it |
| Add a field without a default | No | Old messages can't provide the value; new consumers would break |
| Change a field's type | No | Existing data can't be reinterpreted |
| Rename a field | No | Effectively a remove + add without default |

### Compatibility levels

| Level | Contract |
|-------|----------|
| BACKWARD | New schema can read data written by the previous schema |
| FORWARD | Previous schema can read data written by the new schema |
| FULL | Both directions (backward + forward) |
| BACKWARD_TRANSITIVE | New schema can read data written by all previous schemas |

For most event-driven pipelines, **BACKWARD** is the right default: consumers upgrade before (or simultaneously with) producers, and old data remains readable.

## How Redpanda's schema registry works

Redpanda includes a schema registry as a built-in feature -- no additional services to deploy. It implements the Confluent Schema Registry API, so any client library that works with Confluent's registry works with Redpanda.

### Endpoints

| Endpoint | Method | Description |
|----------|--------|-------------|
| `/subjects` | GET | List all registered subjects |
| `/subjects/{subject}/versions` | POST | Register a new schema version |
| `/subjects/{subject}/versions/latest` | GET | Get the latest schema |
| `/config/{subject}` | PUT | Set compatibility level |
| `/schemas/ids/{id}` | GET | Get a schema by its global ID |

### Subject naming

By convention, subjects follow the pattern `{topic-name}-value` (or `-key` for key schemas):

- `transactions-value` -- schema for transaction event values
- `scored_transactions-value` -- schema for scored output values  
- `alerts-value` -- schema for fraud alert values

### Port mapping

In the Docker Compose setup:

- **Internal** (container-to-container): `redpanda:8081`
- **External** (host machine): `localhost:18081`

## Schemas in this pipeline

### transaction.avsc

The transaction event envelope, matching the producer's output format. Includes the versioned envelope (`schema_version`, `event_type`, `event_time`) wrapping the transaction payload.

### scored_transaction.avsc

The enriched transaction after the fraud scoring job adds computed features (window counts, rolling statistics, geo-distance) and the composite fraud score.

### alert.avsc

The alert event raised when a transaction's fraud score exceeds the threshold. Includes the alert reason and timestamp.

## Registering schemas

```bash
# Ensure Redpanda is running
docker compose up -d redpanda

# Register all schemas (sets BACKWARD compatibility by default)
python schemas/register_schemas.py

# Register with a specific compatibility level
python schemas/register_schemas.py --compatibility FULL

# Validate schemas without registering (dry run)
python schemas/register_schemas.py --dry-run

# Point to a different registry
python schemas/register_schemas.py --registry http://my-registry:8081
```

## Verifying registration

```bash
# List registered subjects
curl http://localhost:18081/subjects

# Get the latest version of a schema
curl http://localhost:18081/subjects/transactions-value/versions/latest

# Check compatibility level
curl http://localhost:18081/config/transactions-value
```

## Evolution example

Adding a new optional field to the transaction event (backward-compatible):

```json
{
  "name": "device_fingerprint",
  "type": ["null", "string"],
  "doc": "Browser or device fingerprint for fraud detection.",
  "default": null
}
```

This change is safe because:
1. Old messages without `device_fingerprint` will use the default (`null`).
2. Old consumers that don't know about `device_fingerprint` will ignore it.
3. The schema registry will accept it under BACKWARD compatibility.
