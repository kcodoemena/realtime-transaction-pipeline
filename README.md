# Real-Time Transaction Pipeline

A streaming data pipeline that ingests synthetic financial transactions in real time, scores them for fraud in a windowed stream processor, and lands results in a warehouse for analysis, with a batch orchestration layer for reconciliation and metrics. Fully containerised and reproducible.

![Redpanda](https://img.shields.io/badge/Redpanda-Kafka%20API-red)
![Spark](https://img.shields.io/badge/Spark-Structured%20Streaming-orange)
![Airflow](https://img.shields.io/badge/Airflow-orchestration-blue)
![Docker](https://img.shields.io/badge/Docker-Compose-informational)
![Schema Registry](https://img.shields.io/badge/Schema%20Registry-Avro-blueviolet)
![License](https://img.shields.io/badge/License-MIT-lightgrey)

## Overview

Batch pipelines are well understood; streaming is where many analytics engineers have a gap. This project closes it. A producer emits a continuous stream of synthetic transactions (with realistic fraud patterns injected), a stream processor computes rolling features and flags anomalies within seconds, and an orchestrated batch layer reconciles the day and publishes metrics.

**What it does**

- Generates a live stream of synthetic transactions to a Kafka-compatible topic.
- Processes the stream with windowed aggregations and a fraud-scoring step.
- Writes scored events to a warehouse and raises alerts on suspicious activity.
- Enforces event schemas via the Redpanda Schema Registry with Avro schemas and backward compatibility.
- Routes unparseable or invalid events to a dead letter queue instead of crashing consumers.
- Validates events against explicit data contracts with quality and SLA definitions.
- Runs a scheduled batch layer (Airflow) for daily reconciliation, feature backfill, and metric refresh.
- Exposes a live monitoring view of throughput, lag, alerts, and DLQ health.

## Architecture

```mermaid
flowchart LR
    P[Producer\nsynthetic txns] -->|Kafka API| SR{{Schema Registry\nAvro validation}}
    SR --> T[(Redpanda\ntransactions topic)]
    T --> S[Spark Structured Streaming\nwindows + fraud score]
    S -->|valid events| W[(Warehouse\nscored events)]
    S -->|invalid events| DLQ[(DLQ\ntransactions.dlq)]
    DLQ --> DLQDB[(dead_letter_events\ntable)]
    S --> AL[Alerts]
    W --> DASH[Live dashboard]
    DASH -.-> DLQDB
    AF[Airflow DAG\ndaily reconcile + metrics] --> W
    AF --> DC[Data contract\nvalidation]
```

This is a lambda-style shape: a fast streaming path for low-latency scoring, and a batch path for correctness, reconciliation, and heavier metrics. The schema registry acts as a contract boundary between producers and consumers, and the dead letter queue isolates bad data without stopping the pipeline.

## Tech stack

| Concern | Tools |
|---------|-------|
| Event broker | Redpanda (Kafka API, single binary, Docker-friendly) |
| Schema registry | Redpanda built-in (Confluent Schema Registry API compatible) |
| Schema format | Apache Avro with backward compatibility |
| Producer | Python, confluent-kafka |
| Stream processing | Spark Structured Streaming (PySpark) |
| Dead letter queue | Custom DLQ handler routing to `transactions.dlq` topic |
| Data contracts | YAML-based contracts (Data Contract Specification v0.9.3) |
| Warehouse | Postgres |
| Orchestration | Apache Airflow |
| Monitoring | Streamlit dashboard, consumer-lag metrics, DLQ metrics |
| Packaging | Docker Compose for the whole stack |

## What this demonstrates

- **Streaming ingestion** end to end, the exact competency behind the DP-700 streaming topic.
- **Schema registry and Avro schemas**: enforcing contracts at the broker level with evolution rules.
- **Dead letter queue**: graceful handling of bad data without pipeline crashes.
- **Event-level data contracts**: explicit quality, SLA, and lineage definitions for streaming events.
- **Windowing and stateful processing**: tumbling and sliding windows, watermarks for late data.
- **Event-driven design**: topics, partitions, consumer groups, idempotency, and delivery semantics.
- **Orchestration**: an Airflow DAG with dependencies, retries, and sensors.
- **Operational awareness**: lag, throughput, backpressure, and DLQ health made visible.
- **Reproducibility**: `docker compose up` starts broker, processor, warehouse, orchestrator, and dashboard.

## Data (synthetic, no real financial data)

Transactions are generated in code, so nothing sensitive is involved. The generator injects labelled fraud patterns (velocity spikes, geographic impossibility, amount anomalies) so the fraud-scoring logic has something real to catch. Distributions can optionally be seeded from the public PaySim synthetic dataset for realism.

## Project structure

```
realtime-transaction-pipeline/
├── README.md
├── docs/
│   ├── ARCHITECTURE.md
│   └── DELIVERY_SEMANTICS.md        # delivery guarantees, backpressure, DLQ
├── schemas/
│   ├── transaction.avsc              # Avro schema for transaction events
│   ├── scored_transaction.avsc       # Avro schema for scored output
│   ├── alert.avsc                    # Avro schema for fraud alerts
│   ├── register_schemas.py           # register schemas with the registry
│   └── README.md                     # schema registry documentation
├── contracts/
│   ├── transaction_contract.yaml     # data contract (quality, SLAs, lineage)
│   └── validate_contract.py          # validate events against the contract
├── producer/
│   └── generate_transactions.py      # emits synthetic events to Redpanda
├── streaming/
│   ├── fraud_scoring_job.py          # Spark Structured Streaming job
│   └── dlq.py                        # dead letter queue handler + monitor
├── batch/
│   └── dags/
│       └── daily_reconcile.py        # Airflow DAG
├── warehouse/
│   └── schema.sql                    # Postgres DDL (includes DLQ table)
├── dashboard/
│   └── app.py                        # Streamlit live view (includes DLQ panel)
├── evaluation/
│   └── evaluate_scoring.py           # precision/recall evaluation
├── docker-compose.yml
├── .env.example
└── requirements.txt
```

## Getting started

```bash
git clone https://github.com/kcodoemena/realtime-transaction-pipeline.git
cd realtime-transaction-pipeline
cp .env.example .env

# Start broker, warehouse, Airflow, and dashboard
docker compose up -d

# Register Avro schemas with the schema registry
python schemas/register_schemas.py

# Start the transaction stream
python producer/generate_transactions.py --rate 20   # events/sec

# Submit the streaming fraud-scoring job
python streaming/fraud_scoring_job.py

# Open the dashboard
# http://localhost:8501
```

## Schema Registry

The pipeline uses Redpanda's built-in schema registry (Confluent-compatible) with Apache Avro schemas. Three schemas are registered:

| Subject | Schema file | Description |
|---------|-------------|-------------|
| `transactions-value` | `schemas/transaction.avsc` | Transaction event envelope and payload |
| `scored_transactions-value` | `schemas/scored_transaction.avsc` | Enriched transaction with fraud score |
| `alerts-value` | `schemas/alert.avsc` | Fraud alert events |

**Compatibility mode:** BACKWARD (default). New schema versions must be able to read data written by the previous version. This means adding optional fields (with defaults) is safe; adding required fields or changing types is rejected.

```bash
# Register all schemas
python schemas/register_schemas.py

# Validate without registering
python schemas/register_schemas.py --dry-run

# Verify registration
curl http://localhost:18081/subjects
```

See `schemas/README.md` for the full schema evolution strategy.

## Dead Letter Queue

When a message fails parsing or validation, it is routed to the `transactions.dlq` topic instead of crashing the streaming job. Each DLQ entry includes:

- The original raw message
- Error reason and type (parse_error, validation_error, processing_error)
- Source topic, partition, and offset
- Timestamp and pipeline component

DLQ events are persisted to the `dead_letter_events` table in Postgres and surfaced on the dashboard.

```bash
# Monitor the DLQ in real time
python streaming/dlq.py --monitor --broker localhost:19092

# Query DLQ events in Postgres
psql -h localhost -U pipeline -d warehouse -c \
  "SELECT error_type, COUNT(*) FROM dead_letter_events GROUP BY error_type;"
```

## Data Contracts

Event-level data contracts in `contracts/transaction_contract.yaml` define explicit expectations for the transaction event stream:

- **Schema**: field types, required/optional, enum values, format constraints (UUID, ISO-8601)
- **Quality**: freshness (30s), completeness (100% for key fields), uniqueness, value ranges
- **SLAs**: scoring latency (<5s), throughput (>100 evt/s), availability (99.9%), error rate (<0.1%)
- **Lineage**: upstream producers and downstream consumers

```bash
# Validate a single event
python contracts/validate_contract.py --event '{"schema_version": "1.0", ...}'

# Validate events from a JSONL file
python contracts/validate_contract.py --file events.jsonl --verbose
```

## Highlights

- Sub-second fraud flags on a live event stream.
- Schema registry enforces producer-consumer contracts with backward compatibility.
- Dead letter queue isolates bad data without stopping the pipeline.
- Explicit data contracts define quality and SLA expectations at the event boundary.
- One command (`docker compose up`) brings up the full stack.
- Airflow DAG reconciles the stream against a batch recompute, so correctness is checkable.

## Roadmap

- [x] Avro schema registry with backward compatibility enforcement.
- [x] Dead letter queue for graceful handling of bad data.
- [x] Event-level data contracts with quality and SLA definitions.
- [x] CI/CD pipeline with linting, contract validation, and tests.
- [ ] Swap rule-based scoring for a trained model served in-stream.
- [ ] Add exactly-once semantics with idempotent sinks and document the guarantees.
- [ ] Add Kafka Connect or dlt to sink into a cloud warehouse.
- [ ] Integrate contract validation as a pre-publish step in the producer.
- [ ] Add DLQ replay tooling for reprocessing corrected messages.
- [ ] Add performance benchmarks and load-testing harness.
- [ ] Terraform or Pulumi IaC for cloud deployment (AWS/GCP).

## Author

**Kelechi Odoemena**, Analytics Engineering Lead.
[LinkedIn](https://www.linkedin.com/in/kelechi-odoemena/)

## License

MIT
