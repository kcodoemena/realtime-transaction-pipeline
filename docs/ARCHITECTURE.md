# Architecture and Design: Real-Time Transaction Pipeline

Design and decisions for a streaming fraud-detection pipeline, documented at the level a lead would use to onboard a team.

## 1. Design goals

1. **Low latency on the hot path.** Suspicious transactions are flagged within seconds.
2. **Correctness on the cold path.** A batch layer reconciles and corrects, so the fast path can favour speed.
3. **Operability.** Lag, throughput, and alerts are observable, because a streaming system you cannot see is a streaming system you cannot run.
4. **Reproducibility.** The whole stack runs from Docker Compose with no cloud account.

## 2. Why a lambda-style shape

A single streaming path optimised for latency will occasionally be wrong (late events, reprocessing, logic changes). A batch path gives a correct recomputation to reconcile against.

| Path | Latency | Job | Tooling |
|------|---------|-----|---------|
| Speed (stream) | Seconds | Score transactions live, raise alerts | Spark Structured Streaming |
| Batch | Daily | Reconcile, backfill features, publish metrics, run DQ | Airflow |

This also demonstrates two competencies in one project: streaming and orchestration.

## 3. Event design

- **Topic**: `transactions`, keyed by `account_id` so all events for an account land in the same partition and preserve order per account.
- **Partitions**: multiple, to show parallel consumption and per-key ordering.
- **Consumer group**: the streaming job forms a group so scaling is a matter of adding consumers.
- **Schema**: JSON with a versioned envelope. A note documents the upgrade path to Avro plus a schema registry.

## 4. Stream processing logic

**Feature windows.** Per account:

- Sliding window (for example, 5 minutes) count and sum, to catch velocity spikes.
- Comparison of current transaction location against the previous, to catch geographic impossibility.
- Rolling mean and standard deviation of amount, to catch amount anomalies.

**Watermarks.** A watermark bounds how long the job waits for late events before finalising a window, the core mechanism for correct windowed aggregation on unordered streams.

**Scoring.** A transparent rule-based score to start (explainable, easy to validate), with a documented path to a trained model served in-stream. The rules map directly to the injected fraud patterns, so precision and recall are measurable against the labels.

## 5. Delivery semantics

- Producer: at-least-once by default.
- Sink: idempotent upserts keyed by `transaction_id`, which makes the effective end-to-end behaviour exactly-once for the warehouse.
- The trade-offs of at-least-once, at-most-once, and exactly-once are documented, along with which knobs (acks, idempotent producer, transactional sink) change them.

## 6. Batch orchestration (Airflow)

DAG `daily_reconcile` runs once per day:

1. Sensor waits for the day's stream partition to be complete.
2. Recompute daily aggregates from the raw event log.
3. Reconcile stream-scored results against the batch recompute; log any drift.
4. Refresh published metrics.
5. Run data quality checks; fail the DAG on violations.

This demonstrates DAG dependencies, retries, sensors, and idempotent tasks.

## 7. Monitoring

A Streamlit dashboard shows:

- Throughput (events per second) and a live feed of flagged transactions.
- Consumer lag per partition, the primary health signal for a streaming consumer.
- Alert volume over time.

## 8. Key decisions (ADR-style)

**Decision: Redpanda over Kafka for local dev.**
Context: Kafka plus Zookeeper is heavy for a portfolio.
Decision: Redpanda, which speaks the Kafka API in a single binary.
Consequence: identical client code, far lighter Compose stack. Swapping to managed Kafka later is a broker-address change.

**Decision: Spark Structured Streaming as the processor.**
Context: aligns with the Databricks and PySpark experience on the resume.
Decision: use Structured Streaming for windows and watermarks.
Consequence: shows a production-grade engine and transferable skill. A Bytewax alternative is documented for a lighter footprint.

**Decision: rule-based scoring first.**
Context: an unexplained model is hard to validate in a portfolio.
Decision: start with transparent rules mapped to injected patterns.
Consequence: measurable precision and recall, and an honest, evaluable baseline before any ML.

## 9. Trade-offs

- **Synthetic data** means fraud patterns are known, which is ideal for evaluation but not adversarial. Documented as such.
- **Single-node** everything, for reproducibility. Partitioning and consumer groups show the design scales horizontally.
- **Rule-based baseline** is deliberately simple; the value on display is the streaming architecture, not the model.

## 10. What a reviewer should look at first

1. `streaming/fraud_scoring_job.py` for windowing and watermarks.
2. `producer/generate_transactions.py` for event and fraud-pattern design.
3. `batch/dags/daily_reconcile.py` for orchestration.
4. `docker-compose.yml` for the system topology.
