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
