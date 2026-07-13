# Real-Time Transaction Pipeline

A streaming data pipeline that ingests synthetic financial transactions in real time, scores them for fraud in a windowed stream processor, and lands results in a warehouse for analysis, with a batch orchestration layer for reconciliation and metrics. Fully containerised and reproducible.

![Redpanda](https://img.shields.io/badge/Redpanda-Kafka%20API-red)
![Spark](https://img.shields.io/badge/Spark-Structured%20Streaming-orange)
![Airflow](https://img.shields.io/badge/Airflow-orchestration-blue)
![Docker](https://img.shields.io/badge/Docker-Compose-informational)
![License](https://img.shields.io/badge/License-MIT-lightgrey)

## Overview

Batch pipelines are well understood; streaming is where many analytics engineers have a gap. This project closes it. A producer emits a continuous stream of synthetic transactions (with realistic fraud patterns injected), a stream processor computes rolling features and flags anomalies within seconds, and an orchestrated batch layer reconciles the day and publishes metrics.

**What it does**

- Generates a live stream of synthetic transactions to a Kafka-compatible topic.
- Processes the stream with windowed aggregations and a fraud-scoring step.
- Writes scored events to a warehouse and raises alerts on suspicious activity.
- Runs a scheduled batch layer (Airflow) for daily reconciliation, feature backfill, and metric refresh.
- Exposes a live monitoring view of throughput, lag, and alerts.

## Architecture

```mermaid
flowchart LR
    P[Producer\nsynthetic txns] -->|Kafka API| T[(Redpanda\ntopic)]
    T --> S[Spark Structured Streaming\nwindows + fraud score]
    S --> W[(Warehouse\nscored events)]
    S --> AL[Alerts]
    W --> DASH[Live dashboard]
    AF[Airflow DAG\ndaily reconcile + metrics] --> W
    AF --> DQ[Data quality checks]
```

This is a lambda-style shape: a fast streaming path for low-latency scoring, and a batch path for correctness, reconciliation, and heavier metrics.

## Tech stack

| Concern | Tools |
|---------|-------|
| Event broker | Redpanda (Kafka API, single binary, Docker-friendly) |
| Producer | Python, confluent-kafka |
| Stream processing | Spark Structured Streaming (PySpark). Lightweight Bytewax alternative documented |
| Warehouse | DuckDB or Postgres |
| Orchestration | Apache Airflow |
| Monitoring | Streamlit dashboard, consumer-lag metrics |
| Packaging | Docker Compose for the whole stack |

## What this demonstrates

- **Streaming ingestion** end to end, the exact competency behind the DP-700 streaming topic.
- **Windowing and stateful processing**: tumbling and sliding windows, watermarks for late data.
- **Event-driven design**: topics, partitions, consumer groups, idempotency, and delivery semantics.
- **Orchestration**: an Airflow DAG with dependencies, retries, and sensors.
- **Operational awareness**: lag, throughput, and backpressure made visible.
- **Reproducibility**: `docker compose up` starts broker, processor, warehouse, orchestrator, and dashboard.

## Data (synthetic, no real financial data)

Transactions are generated in code, so nothing sensitive is involved. The generator injects labelled fraud patterns (velocity spikes, geographic impossibility, amount anomalies) so the fraud-scoring logic has something real to catch. Distributions can optionally be seeded from the public PaySim synthetic dataset for realism.

## Project structure

```
realtime-transaction-pipeline/
├── README.md
├── docs/
│   └── ARCHITECTURE.md
├── producer/
│   └── generate_transactions.py    # emits synthetic events to Redpanda
├── streaming/
│   └── fraud_scoring_job.py         # Spark Structured Streaming job
├── batch/
│   └── dags/
│       └── daily_reconcile.py       # Airflow DAG
├── warehouse/
│   └── schema.sql
├── dashboard/
│   └── app.py                        # Streamlit live view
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

# Start the transaction stream
python producer/generate_transactions.py --rate 20   # events/sec

# Submit the streaming fraud-scoring job
python streaming/fraud_scoring_job.py

# Open the dashboard
# http://localhost:8501
```

## Highlights

- Sub-second fraud flags on a live event stream.
- One command (`docker compose up`) brings up the full stack.
- Airflow DAG reconciles the stream against a batch recompute, so correctness is checkable.

## Roadmap

- [ ] Swap rule-based scoring for a trained model served in-stream.
- [ ] Add exactly-once semantics with idempotent sinks and document the guarantees.
- [ ] Add Kafka Connect or dlt to sink into a cloud warehouse.

## Author

**Kelechi Odoemena**, Analytics Engineering Lead.
[LinkedIn](https://www.linkedin.com/in/kelechi-odoemena/)

## License

MIT
