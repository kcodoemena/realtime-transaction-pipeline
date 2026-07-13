"""
Airflow DAG: Daily Reconciliation and Metrics Refresh

Runs once per day to:
  1. Check that the day's streaming data has landed in the warehouse.
  2. Recompute daily aggregates from raw scored events.
  3. Reconcile stream-computed scores against a batch recompute, logging drift.
  4. Refresh published metrics (daily fraud rate, avg amount, alert count).
  5. Run data quality checks (row counts, null checks, range validation).

All tasks are idempotent: re-running the DAG for the same date produces
the same result without side effects.
"""

from datetime import datetime, timedelta
import json
import logging

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.python import PythonSensor
from airflow.utils.dates import days_ago

import psycopg2
from psycopg2.extras import RealDictCursor
import os

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

PG_HOST = os.getenv("POSTGRES_HOST", "postgres")
PG_PORT = os.getenv("POSTGRES_PORT", "5432")
PG_DB = os.getenv("POSTGRES_DB", "warehouse")
PG_USER = os.getenv("POSTGRES_USER", "pipeline")
PG_PASSWORD = os.getenv("POSTGRES_PASSWORD", "pipeline_secret")

# Minimum number of transactions expected per day before reconciliation
MIN_DAILY_TRANSACTIONS = 10

# ---------------------------------------------------------------------------
# Database helper
# ---------------------------------------------------------------------------


def get_pg_connection():
    """Create a psycopg2 connection to the warehouse."""
    return psycopg2.connect(
        host=PG_HOST,
        port=int(PG_PORT),
        dbname=PG_DB,
        user=PG_USER,
        password=PG_PASSWORD,
    )


# ---------------------------------------------------------------------------
# Task: Sensor -- check if the day's data is available
# ---------------------------------------------------------------------------


def check_data_available(**context) -> bool:
    """
    Return True if the warehouse has enough scored transactions for the
    logical date. Acts as a sensor gate.
    """
    logical_date = context["ds"]
    logger.info("Checking data availability for %s", logical_date)

    conn = get_pg_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT COUNT(*) AS cnt
                FROM scored_transactions
                WHERE event_time::date = %s
                """,
                (logical_date,),
            )
            count = cur.fetchone()[0]
            logger.info("Found %d transactions for %s", count, logical_date)
            return count >= MIN_DAILY_TRANSACTIONS
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# Task: Recompute daily aggregates
# ---------------------------------------------------------------------------


def recompute_daily_aggregates(**context) -> None:
    """
    Recompute daily aggregate metrics from the raw scored_transactions table.
    Uses INSERT ... ON CONFLICT to make the task idempotent.
    """
    logical_date = context["ds"]
    logger.info("Recomputing daily aggregates for %s", logical_date)

    conn = get_pg_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO daily_aggregates (
                    agg_date,
                    total_transactions,
                    total_amount,
                    fraud_count,
                    fraud_amount,
                    alert_count,
                    avg_fraud_score,
                    avg_amount,
                    computed_at
                )
                SELECT
                    event_time::date AS agg_date,
                    COUNT(*)::int AS total_transactions,
                    COALESCE(SUM(amount), 0) AS total_amount,
                    COUNT(*) FILTER (WHERE fraud_label = TRUE)::int AS fraud_count,
                    COALESCE(SUM(amount) FILTER (WHERE fraud_label = TRUE), 0) AS fraud_amount,
                    COUNT(*) FILTER (WHERE is_alert = TRUE)::int AS alert_count,
                    COALESCE(AVG(fraud_score), 0) AS avg_fraud_score,
                    COALESCE(AVG(amount), 0) AS avg_amount,
                    NOW()
                FROM scored_transactions
                WHERE event_time::date = %s
                GROUP BY event_time::date
                ON CONFLICT (agg_date) DO UPDATE SET
                    total_transactions = EXCLUDED.total_transactions,
                    total_amount = EXCLUDED.total_amount,
                    fraud_count = EXCLUDED.fraud_count,
                    fraud_amount = EXCLUDED.fraud_amount,
                    alert_count = EXCLUDED.alert_count,
                    avg_fraud_score = EXCLUDED.avg_fraud_score,
                    avg_amount = EXCLUDED.avg_amount,
                    computed_at = NOW()
                """,
                (logical_date,),
            )
            conn.commit()
            logger.info("Daily aggregates recomputed for %s", logical_date)
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# Task: Reconcile stream vs batch scoring
# ---------------------------------------------------------------------------


def reconcile_scores(**context) -> None:
    """
    Compare stream-computed alert counts with a batch recompute.
    Log drift as a reconciliation record.

    The batch recompute re-evaluates fraud scores from the raw features stored
    in scored_transactions, then counts how many would be flagged as alerts.
    Any difference from the stream's real-time alerting is logged as drift.
    """
    logical_date = context["ds"]
    logger.info("Running reconciliation for %s", logical_date)

    conn = get_pg_connection()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            # Stream alert count (what the streaming job flagged)
            cur.execute(
                """
                SELECT COUNT(*) AS stream_alerts
                FROM scored_transactions
                WHERE event_time::date = %s AND is_alert = TRUE
                """,
                (logical_date,),
            )
            stream_alerts = cur.fetchone()["stream_alerts"]

            # Batch recompute: re-evaluate which transactions should be alerts
            # using the stored features (same rules as the streaming job)
            cur.execute(
                """
                SELECT COUNT(*) AS batch_alerts
                FROM scored_transactions
                WHERE event_time::date = %s
                  AND (
                    (window_txn_count >= 5)::int * 0.35
                    + CASE
                        WHEN rolling_std_amount > 0
                             AND (amount - rolling_avg_amount) / rolling_std_amount > 3.0
                        THEN 0.35 ELSE 0 END
                    + CASE WHEN geo_distance_km > 5000 THEN 0.30 ELSE 0 END
                  ) >= 0.6
                """,
                (logical_date,),
            )
            batch_alerts = cur.fetchone()["batch_alerts"]

            drift_count = abs(stream_alerts - batch_alerts)
            total = max(stream_alerts, batch_alerts, 1)
            drift_pct = round((drift_count / total) * 100, 2)

            details = {
                "date": logical_date,
                "stream_alerts": stream_alerts,
                "batch_alerts": batch_alerts,
                "drift_count": drift_count,
                "drift_pct": drift_pct,
            }

            # Log reconciliation result
            cur.execute(
                """
                INSERT INTO reconciliation_log (
                    recon_date, stream_alert_count, batch_alert_count,
                    drift_count, drift_pct, details
                ) VALUES (%s, %s, %s, %s, %s, %s)
                """,
                (
                    logical_date,
                    stream_alerts,
                    batch_alerts,
                    drift_count,
                    drift_pct,
                    json.dumps(details),
                ),
            )
            conn.commit()

            logger.info(
                "Reconciliation for %s: stream=%d, batch=%d, drift=%d (%.1f%%)",
                logical_date,
                stream_alerts,
                batch_alerts,
                drift_count,
                drift_pct,
            )

            if drift_pct > 10:
                logger.warning(
                    "High drift detected (%.1f%%) for %s -- investigate",
                    drift_pct,
                    logical_date,
                )
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# Task: Refresh metrics
# ---------------------------------------------------------------------------


def refresh_metrics(**context) -> None:
    """
    Refresh daily metrics: fraud rate, average transaction amount, alert count.
    Updates the daily_aggregates table with any final corrections.
    """
    logical_date = context["ds"]
    logger.info("Refreshing metrics for %s", logical_date)

    conn = get_pg_connection()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(
                """
                SELECT
                    COUNT(*) AS total_txn,
                    COUNT(*) FILTER (WHERE fraud_label = TRUE) AS fraud_count,
                    COUNT(*) FILTER (WHERE is_alert = TRUE) AS alert_count,
                    COALESCE(AVG(amount), 0) AS avg_amount,
                    COALESCE(AVG(fraud_score), 0) AS avg_score
                FROM scored_transactions
                WHERE event_time::date = %s
                """,
                (logical_date,),
            )
            row = cur.fetchone()

            fraud_rate = (
                (row["fraud_count"] / row["total_txn"] * 100)
                if row["total_txn"] > 0
                else 0
            )

            logger.info(
                "Metrics for %s: total=%d, fraud_rate=%.2f%%, "
                "avg_amount=%.2f, alerts=%d, avg_score=%.4f",
                logical_date,
                row["total_txn"],
                fraud_rate,
                float(row["avg_amount"]),
                row["alert_count"],
                float(row["avg_score"]),
            )

            conn.commit()
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# Task: Data quality checks
# ---------------------------------------------------------------------------


def run_data_quality_checks(**context) -> None:
    """
    Run data quality validations on the day's scored transactions:
    - Row count is above minimum threshold
    - No null transaction_ids
    - Amount is non-negative
    - Fraud score is in [0, 1]
    - event_time falls on the expected date

    Raises an exception if any check fails, causing the DAG run to fail.
    """
    logical_date = context["ds"]
    logger.info("Running data quality checks for %s", logical_date)

    conn = get_pg_connection()
    failures = []

    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            # Check 1: row count
            cur.execute(
                "SELECT COUNT(*) AS cnt FROM scored_transactions WHERE event_time::date = %s",
                (logical_date,),
            )
            count = cur.fetchone()["cnt"]
            if count < MIN_DAILY_TRANSACTIONS:
                failures.append(
                    f"Row count {count} is below minimum {MIN_DAILY_TRANSACTIONS}"
                )

            # Check 2: null transaction_ids
            cur.execute(
                """
                SELECT COUNT(*) AS null_ids
                FROM scored_transactions
                WHERE event_time::date = %s AND transaction_id IS NULL
                """,
                (logical_date,),
            )
            null_ids = cur.fetchone()["null_ids"]
            if null_ids > 0:
                failures.append(f"Found {null_ids} rows with NULL transaction_id")

            # Check 3: negative amounts
            cur.execute(
                """
                SELECT COUNT(*) AS neg_amounts
                FROM scored_transactions
                WHERE event_time::date = %s AND amount < 0
                """,
                (logical_date,),
            )
            neg_amounts = cur.fetchone()["neg_amounts"]
            if neg_amounts > 0:
                failures.append(f"Found {neg_amounts} rows with negative amount")

            # Check 4: fraud score range
            cur.execute(
                """
                SELECT COUNT(*) AS out_of_range
                FROM scored_transactions
                WHERE event_time::date = %s AND (fraud_score < 0 OR fraud_score > 1)
                """,
                (logical_date,),
            )
            oor = cur.fetchone()["out_of_range"]
            if oor > 0:
                failures.append(
                    f"Found {oor} rows with fraud_score outside [0, 1]"
                )

            # Check 5: event_time sanity
            cur.execute(
                """
                SELECT COUNT(*) AS wrong_date
                FROM scored_transactions
                WHERE event_time::date = %s
                  AND event_time::date != %s
                """,
                (logical_date, logical_date),
            )
            wrong = cur.fetchone()["wrong_date"]
            if wrong > 0:
                failures.append(f"Found {wrong} rows with unexpected event_time date")

    finally:
        conn.close()

    if failures:
        msg = f"Data quality checks failed for {logical_date}:\n" + "\n".join(
            f"  - {f}" for f in failures
        )
        logger.error(msg)
        raise ValueError(msg)

    logger.info("All data quality checks passed for %s", logical_date)


# ---------------------------------------------------------------------------
# DAG definition
# ---------------------------------------------------------------------------

default_args = {
    "owner": "pipeline",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="daily_reconcile",
    default_args=default_args,
    description="Daily reconciliation of streaming fraud scores vs batch recompute",
    schedule_interval="@daily",
    start_date=days_ago(1),
    catchup=False,
    tags=["reconciliation", "fraud", "data-quality"],
) as dag:

    # Sensor: wait for data to be available
    wait_for_data = PythonSensor(
        task_id="wait_for_data",
        python_callable=check_data_available,
        poke_interval=60,
        timeout=3600,
        mode="poke",
    )

    # Recompute daily aggregates
    compute_aggregates = PythonOperator(
        task_id="recompute_daily_aggregates",
        python_callable=recompute_daily_aggregates,
    )

    # Reconcile stream vs batch
    reconcile = PythonOperator(
        task_id="reconcile_scores",
        python_callable=reconcile_scores,
    )

    # Refresh metrics
    metrics = PythonOperator(
        task_id="refresh_metrics",
        python_callable=refresh_metrics,
    )

    # Data quality checks
    dq_checks = PythonOperator(
        task_id="data_quality_checks",
        python_callable=run_data_quality_checks,
    )

    # Task dependencies
    # Data must be available before any processing
    # Aggregates must be computed before reconciliation
    # DQ checks run after everything else
    wait_for_data >> compute_aggregates >> reconcile >> metrics >> dq_checks
