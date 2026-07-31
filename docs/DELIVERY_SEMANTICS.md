# Delivery Semantics

How this pipeline handles message delivery guarantees, and why the design choices matter.

## The three delivery guarantees

| Guarantee | Description | Risk |
|-----------|-------------|------|
| **At-most-once** | Fire and forget. Messages may be lost, but never duplicated. | Data loss |
| **At-least-once** | Every message is delivered, but some may arrive more than once. | Duplicates |
| **Exactly-once** | Every message is delivered exactly one time. | Complexity and cost |

True exactly-once is expensive to implement end-to-end. Most production streaming systems achieve **effectively exactly-once** by combining at-least-once delivery with an idempotent sink.

## How this pipeline works

### Producer (at-least-once)

The producer uses `acks=all`, which means the broker acknowledges only after all in-sync replicas have written the message. If the producer does not receive an acknowledgement (network timeout, broker restart), it retries. This means a message might be written twice on the broker side.

Configuration:
- `acks = all` -- wait for all replicas
- `retries = 5` -- retry on transient failures
- `retry.backoff.ms = 200` -- back off between retries

This guarantees no message is lost, at the cost of possible duplicates.

### Stream processor (at-least-once)

Spark Structured Streaming checkpoints its progress (offsets and state) to durable storage. If the job crashes mid-batch, it replays from the last checkpoint. This means some messages may be processed twice.

Configuration:
- Checkpoint location: `/tmp/spark-checkpoints/fraud-scoring`
- Watermark: 30 seconds (bounds how long the job waits for late events)
- Trigger: every 10 seconds

### Warehouse sink (idempotent upsert)

The critical layer. Every scored transaction is written to Postgres using:

```sql
INSERT INTO scored_transactions (...)
VALUES (...)
ON CONFLICT (transaction_id) DO UPDATE SET
    fraud_score = EXCLUDED.fraud_score,
    ...
    scored_at = NOW()
```

Because `transaction_id` is a UUID generated at the producer and used as the primary key, replaying the same event overwrites the existing row rather than creating a duplicate. The net effect is **exactly-once semantics for the warehouse**, even though upstream delivery is at-least-once.

The same pattern applies to the alerts table via a unique constraint on `transaction_id`.

### End-to-end guarantee

```
Producer (at-least-once)
    --> Broker (durable, replicated)
        --> Stream processor (at-least-once with checkpoints)
            --> Postgres (idempotent upsert by transaction_id)
                = Effectively exactly-once in the warehouse
```

## Why not use Kafka transactions?

Kafka supports transactional producers and consumers for true exactly-once between topics. We do not use them here because:

1. The sink is Postgres, not another Kafka topic. Kafka transactions do not extend to external databases.
2. Idempotent upserts achieve the same outcome with less complexity.
3. The approach is portable -- it works with any database that supports upserts, not just Kafka-aware sinks.

## What could go wrong

| Scenario | Outcome |
|----------|---------|
| Producer crashes mid-send | Retries on restart; duplicate messages handled by upsert |
| Spark job crashes mid-batch | Replays from checkpoint; upsert prevents duplicates |
| Postgres is temporarily down | Spark batch fails and retries; upsert prevents duplicates on retry |
| Network partition between Spark and Postgres | Batch fails, retried on reconnect |
| Clock skew between producer instances | `event_time` is producer-generated; watermarks handle moderate skew |

## Verifying idempotency

To verify that replaying events does not create duplicates:

1. Run the producer and streaming job until some events land in Postgres.
2. Note the row count: `SELECT COUNT(*) FROM scored_transactions;`
3. Restart the streaming job with `startingOffsets = earliest` to replay all events.
4. After replay completes, check the row count again. It should not increase for events that were already in the table.

The `ON CONFLICT DO UPDATE` clause ensures replayed events update existing rows rather than inserting new ones.

---

## Schema evolution strategy

### The problem

When a producer changes the shape of an event -- adding a field, changing a type, removing a column -- every downstream consumer can break. In batch pipelines, you notice this when the next daily run fails. In streaming, you notice it when events start piling up in the dead letter queue at 3 AM.

### How this pipeline handles it

This pipeline uses the Redpanda Schema Registry (Confluent-compatible) with Avro schemas to enforce contracts at the broker level.

**Compatibility mode: BACKWARD** (the default for this project)

A new schema version is only accepted if it can read data written by the previous version. In practice this means:

- **Safe changes**: add a field with a default value, remove a field that had a default.
- **Unsafe changes**: add a required field, change a type, rename a field.

The registry rejects unsafe changes at registration time, before they reach production.

**Evolution workflow:**

1. Modify the `.avsc` file in the `schemas/` directory.
2. Run `python schemas/register_schemas.py --dry-run` to validate.
3. Run `python schemas/register_schemas.py` to register the new version.
4. Update consumers to handle the new field (if needed).
5. Deploy the updated producer.

Because BACKWARD compatibility guarantees that new consumers can read old data, consumers can be deployed before or simultaneously with producers.

**Version tracking:**

The event envelope includes a `schema_version` field. While the registry tracks versions automatically, having the version in the payload allows consumers to make explicit decisions about how to handle old vs. new events without a registry lookup on every message.

### When to change compatibility levels

| Situation | Recommended level |
|-----------|-------------------|
| Adding optional fields over time | BACKWARD (default) |
| Consumers cannot be updated before producers | FORWARD |
| Both directions must work (e.g., rolling deployment) | FULL |
| Breaking change needed (rare, planned migration) | NONE (temporary) |

---

## Dead letter queue patterns

### What is a DLQ?

A dead letter queue (DLQ) is a secondary topic where messages that cannot be processed are routed instead of being dropped or crashing the consumer. It separates the concerns of "keep the pipeline running" from "debug why this message failed."

### When messages go to the DLQ

In this pipeline, a message is routed to `transactions.dlq` when:

| Error type | Example | DLQ? |
|-----------|---------|------|
| Parse error | Malformed JSON, encoding issues | Yes |
| Validation error | Missing required field, type mismatch | Yes |
| Schema mismatch | Unknown schema version, incompatible structure | Yes |
| Processing error | Unexpected null in a computation | Yes |
| Infrastructure error | Postgres timeout, broker unreachable | No (retry) |

Infrastructure errors are retried, not DLQ'd, because the message itself is valid -- only the downstream system is temporarily unavailable.

### DLQ message format

Every DLQ entry wraps the original message with context:

```json
{
    "original_message": "<raw message string>",
    "error_reason": "Missing required field: amount",
    "error_type": "validation_error",
    "source_topic": "transactions",
    "partition": 3,
    "offset": 14582,
    "timestamp": "2026-07-31T14:22:01.123Z",
    "pipeline_component": "fraud_scoring_job"
}
```

This makes it possible to:
1. **Debug** the failure without losing the original data.
2. **Reprocess** corrected messages by replaying from the DLQ.
3. **Monitor** error rates and patterns from the dashboard.

### DLQ monitoring

DLQ events are tracked in three places:

1. **`transactions.dlq` topic**: raw DLQ messages in Redpanda, visible in the Console UI.
2. **`dead_letter_events` table**: persisted to Postgres for historical analysis.
3. **Dashboard**: the Streamlit dashboard shows DLQ count, error type breakdown, and recent entries.

### When to investigate

- **DLQ rate > 0.1%** of total throughput: something upstream changed.
- **Burst of DLQ events**: likely a producer deployment with a schema change.
- **Single error type dominating**: targeted fix possible (e.g., a new enum value the consumer doesn't know about).

### Reprocessing DLQ messages

After fixing the root cause:

```bash
# Monitor the DLQ
python streaming/dlq.py --monitor --broker localhost:19092

# Review recent entries in Postgres
SELECT error_type, error_reason, COUNT(*)
FROM dead_letter_events
WHERE created_at >= NOW() - INTERVAL '1 hour'
GROUP BY error_type, error_reason
ORDER BY count DESC;
```

---

## Data contract enforcement in streaming

### The problem with implicit contracts

In batch pipelines, data contracts are often implicit: "the CSV has these columns in this order." When something changes, you find out when `dbt run` fails. In streaming, the feedback loop is tighter but the blast radius is wider -- a bad event can poison a stateful window or trigger cascading failures across consumers.

### Event-level contracts

This pipeline defines explicit data contracts in `contracts/transaction_contract.yaml` using the Data Contract Specification (v0.9.3). The contract covers:

1. **Schema**: field names, types, required/optional, enums, format constraints.
2. **Quality**: freshness thresholds, completeness requirements, value ranges.
3. **SLAs**: latency, throughput, availability, error rate targets.
4. **Lineage**: upstream producers and downstream consumers.

### Enforcement points

| Point | What it checks | Consequence of failure |
|-------|---------------|----------------------|
| Producer (optional) | Validates before publish | Event is not sent |
| Schema registry | Validates schema compatibility on registration | New version rejected |
| Consumer (streaming job) | Validates structure at parse time | Event routed to DLQ |
| Contract validator | Validates against full contract spec | Report of violations |

The streaming job currently validates at the consumer level: if a message cannot be parsed or has an unexpected structure, it goes to the DLQ. The contract validator (`contracts/validate_contract.py`) provides a more thorough check that can be run as a CI step or on-demand audit.

### Relationship between schemas and contracts

| Concern | Schema (Avro) | Contract (YAML) |
|---------|---------------|-----------------|
| Field types and names | Yes | Yes |
| Required/optional | Yes (via defaults) | Yes |
| Value ranges | No | Yes (min/max) |
| Enum values | Yes (via Avro enum) | Yes |
| Freshness SLA | No | Yes |
| Throughput SLA | No | Yes |
| Data quality rules | No | Yes |
| Lineage | No | Yes |

Schemas enforce structure at the serialization level. Contracts add quality and SLA expectations on top.

---

## Backpressure handling

### What is backpressure?

Backpressure occurs when a downstream component cannot keep up with the rate of incoming data. In a streaming pipeline, this typically manifests as growing consumer lag -- the gap between the latest message produced and the latest message consumed.

### How Redpanda handles backpressure

Redpanda (and Kafka) act as a buffer between producers and consumers. When consumers fall behind:

1. **Messages accumulate on disk.** Redpanda stores messages in partitions on disk, bounded by retention policy (time or size). The broker does not slow down producers because of slow consumers.
2. **Consumer lag grows.** The metric `consumer_lag` (or `records-lag-max` on the client side) measures how many messages the consumer has not yet processed.
3. **Producers are unaffected** as long as disk space and partition limits are not exhausted.

This is the fundamental advantage of a log-based broker: it decouples producer throughput from consumer throughput.

**Relevant configuration:**
- `log.retention.hours`: how long messages are kept (default: 168 hours / 7 days).
- `log.retention.bytes`: maximum size per partition before old segments are deleted.
- Disk capacity on the broker node.

### How Spark Structured Streaming handles backpressure

Spark uses **micro-batching** with configurable trigger intervals. Backpressure management:

1. **`maxOffsetsPerTrigger`**: Limits how many records Spark reads from Kafka per trigger interval. If the consumer is slow, it reads fewer records per batch rather than falling further behind.
2. **Trigger interval**: Processing time trigger (10 seconds in this pipeline) controls how often Spark starts a new micro-batch. If a batch takes longer than the trigger interval, the next batch starts immediately after.
3. **Watermark delay**: The `withWatermark("event_time", "30 seconds")` setting tells Spark how long to wait for late events. Events arriving after the watermark are dropped (not DLQ'd, because the window has already been finalized).

**What happens under sustained load:**
- Spark processes each micro-batch as fast as it can.
- If batches take longer than the trigger interval, lag grows.
- The operator can observe lag on the dashboard and scale the streaming job (more Spark workers) or reduce the producer rate.

### Monitoring backpressure

| Metric | Source | Healthy | Warning |
|--------|--------|---------|---------|
| Consumer lag | Redpanda Console / rpk | < 1000 | > 10,000 |
| Batch processing time | Spark UI / logs | < trigger interval | > 2x trigger interval |
| DLQ rate | Dashboard | < 0.1% | > 1% |
| Events per minute | Dashboard throughput chart | Stable | Declining while producer rate is constant |

### Recovery from backpressure

1. **Transient spike**: Spark catches up automatically once the spike passes. No action needed.
2. **Sustained overload**: Increase Spark parallelism (more partitions, more workers) or reduce producer rate.
3. **Consumer crash**: Spark restarts from the last checkpoint and processes the backlog. Lag temporarily spikes, then recovers.
4. **Poison pill (bad message)**: The DLQ pattern prevents a single bad message from blocking the entire partition. The streaming job skips the bad message and continues processing.
