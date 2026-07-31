#!/usr/bin/env python3
"""
Spark Structured Streaming job for real-time fraud scoring.

Reads transaction events from a Kafka-compatible topic (Redpanda), computes
per-account windowed features, applies rule-based fraud scoring, and writes
results to Postgres (scored_transactions and alerts tables) with idempotent
upserts.

Features computed:
  - Sliding window (5 min) transaction count and sum
  - Distance from previous transaction location (geographic impossibility)
  - Rolling mean and standard deviation of transaction amount
  - Composite fraud score based on weighted rules

Usage:
    spark-submit fraud_scoring_job.py
"""

import logging
import math
import os

import psycopg2
from psycopg2.extras import execute_values
from pyspark.sql import DataFrame, Row, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    StringType,
    StructField,
    StructType,
)
from pyspark.sql.window import Window

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

BROKER = os.getenv("REDPANDA_BROKER", "localhost:19092")
INPUT_TOPIC = os.getenv("KAFKA_TOPIC", "transactions")
SCORED_TOPIC = os.getenv("KAFKA_SCORED_TOPIC", "scored_transactions")
ALERTS_TOPIC = os.getenv("KAFKA_ALERTS_TOPIC", "alerts")

PG_HOST = os.getenv("POSTGRES_HOST", "localhost")
PG_PORT = os.getenv("POSTGRES_PORT", "5432")
PG_DB = os.getenv("POSTGRES_DB", "warehouse")
PG_USER = os.getenv("POSTGRES_USER", "pipeline")
PG_PASSWORD = os.getenv("POSTGRES_PASSWORD", "pipeline_secret")

PG_JDBC_URL = f"jdbc:postgresql://{PG_HOST}:{PG_PORT}/{PG_DB}"

# Fraud scoring thresholds
VELOCITY_THRESHOLD = 5  # transactions in window
AMOUNT_STD_THRESHOLD = 3.0  # standard deviations above mean
GEO_DISTANCE_THRESHOLD = 5000  # km in short time window
ALERT_SCORE_THRESHOLD = 0.6  # score above this triggers alert

# Watermark delay for late events
WATERMARK_DELAY = "30 seconds"
WINDOW_DURATION = "5 minutes"
SLIDE_INTERVAL = "1 minute"

# ---------------------------------------------------------------------------
# Schema for the transaction event payload
# ---------------------------------------------------------------------------

TRANSACTION_SCHEMA = StructType(
    [
        StructField("schema_version", StringType(), True),
        StructField("event_type", StringType(), True),
        StructField("event_time", StringType(), True),
        StructField(
            "payload",
            StructType(
                [
                    StructField("transaction_id", StringType(), False),
                    StructField("account_id", StringType(), False),
                    StructField("timestamp", StringType(), False),
                    StructField("amount", DoubleType(), False),
                    StructField("currency", StringType(), True),
                    StructField("merchant_category", StringType(), True),
                    StructField("merchant_name", StringType(), True),
                    StructField(
                        "location",
                        StructType(
                            [
                                StructField("lat", DoubleType(), True),
                                StructField("lng", DoubleType(), True),
                                StructField("country", StringType(), True),
                            ]
                        ),
                        True,
                    ),
                    StructField("card_type", StringType(), True),
                    StructField("is_online", BooleanType(), True),
                    StructField("fraud_label", BooleanType(), True),
                    StructField("fraud_type", StringType(), True),
                ]
            ),
            False,
        ),
    ]
)


# ---------------------------------------------------------------------------
# Haversine UDF
# ---------------------------------------------------------------------------


def haversine_km(lat1: float, lng1: float, lat2: float, lng2: float) -> float:
    """Great-circle distance between two points in kilometres."""
    if lat1 is None or lng1 is None or lat2 is None or lng2 is None:
        return 0.0
    R = 6371.0
    phi1, phi2 = math.radians(lat1), math.radians(lat2)
    dphi = math.radians(lat2 - lat1)
    dlambda = math.radians(lng2 - lng1)
    a = (
        math.sin(dphi / 2) ** 2
        + math.cos(phi1) * math.cos(phi2) * math.sin(dlambda / 2) ** 2
    )
    return R * 2 * math.atan2(math.sqrt(a), math.sqrt(1 - a))


# ---------------------------------------------------------------------------
# Spark session
# ---------------------------------------------------------------------------


def create_spark_session() -> SparkSession:
    """Create a SparkSession configured for Kafka and Postgres."""
    return (
        SparkSession.builder.appName("FraudScoringJob")
        .config("spark.sql.shuffle.partitions", "6")
        .config("spark.sql.streaming.checkpointLocation", "/tmp/spark-checkpoints")
        .config(
            "spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,"
            "org.postgresql:postgresql:42.7.2",
        )
        .getOrCreate()
    )


# ---------------------------------------------------------------------------
# Read stream
# ---------------------------------------------------------------------------


def read_transactions(spark: SparkSession) -> DataFrame:
    """Read the raw transaction stream from Kafka/Redpanda."""
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", BROKER)
        .option("subscribe", INPUT_TOPIC)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
    )

    # Parse JSON envelope and extract payload fields
    parsed = (
        raw.selectExpr("CAST(value AS STRING) as json_str")
        .select(F.from_json(F.col("json_str"), TRANSACTION_SCHEMA).alias("event"))
        .select(
            F.col("event.payload.transaction_id").alias("transaction_id"),
            F.col("event.payload.account_id").alias("account_id"),
            F.to_timestamp(F.col("event.payload.timestamp")).alias("event_time"),
            F.col("event.payload.amount").alias("amount"),
            F.col("event.payload.currency").alias("currency"),
            F.col("event.payload.merchant_category").alias("merchant_category"),
            F.col("event.payload.merchant_name").alias("merchant_name"),
            F.col("event.payload.location.lat").alias("location_lat"),
            F.col("event.payload.location.lng").alias("location_lng"),
            F.col("event.payload.location.country").alias("location_country"),
            F.col("event.payload.card_type").alias("card_type"),
            F.col("event.payload.is_online").alias("is_online"),
            F.col("event.payload.fraud_label").alias("fraud_label"),
            F.col("event.payload.fraud_type").alias("fraud_type"),
        )
        .withWatermark("event_time", WATERMARK_DELAY)
    )

    return parsed


# ---------------------------------------------------------------------------
# Feature computation and scoring (per micro-batch)
# ---------------------------------------------------------------------------


def compute_features_and_score(batch_df: DataFrame, batch_id: int) -> None:
    """
    For each micro-batch:
    1. Compute windowed features per account.
    2. Apply rule-based fraud scoring.
    3. Write scored transactions to Postgres (idempotent upsert).
    4. Write alerts for high-score transactions.
    """
    if batch_df.rdd.isEmpty():
        return

    logger.info("Processing micro-batch %d with %d rows", batch_id, batch_df.count())

    # ---- Windowed features ----
    # Per-account window for transaction counts and sums
    account_window = Window.partitionBy("account_id").orderBy("event_time")

    # Compute rolling statistics
    enriched = (
        batch_df
        # Lag location for geo-distance
        .withColumn("prev_lat", F.lag("location_lat").over(account_window))
        .withColumn("prev_lng", F.lag("location_lng").over(account_window))
        # Transaction count and sum within this micro-batch per account
        .withColumn(
            "window_txn_count",
            F.count("*").over(
                account_window.rangeBetween(
                    Window.unboundedPreceding, Window.currentRow
                )
            ),
        )
        .withColumn(
            "window_txn_sum",
            F.sum("amount").over(
                account_window.rangeBetween(
                    Window.unboundedPreceding, Window.currentRow
                )
            ),
        )
        # Rolling mean and std of amount
        .withColumn("rolling_avg_amount", F.avg("amount").over(account_window))
        .withColumn("rolling_std_amount", F.stddev("amount").over(account_window))
    )

    # Register haversine UDF
    haversine_udf = F.udf(haversine_km, DoubleType())

    enriched = enriched.withColumn(
        "geo_distance_km",
        haversine_udf(
            F.col("prev_lat"),
            F.col("prev_lng"),
            F.col("location_lat"),
            F.col("location_lng"),
        ),
    )

    # Fill nulls for first transaction per account
    enriched = (
        enriched.withColumn(
            "geo_distance_km", F.coalesce(F.col("geo_distance_km"), F.lit(0.0))
        )
        .withColumn(
            "rolling_std_amount", F.coalesce(F.col("rolling_std_amount"), F.lit(0.0))
        )
        .withColumn(
            "rolling_avg_amount",
            F.coalesce(F.col("rolling_avg_amount"), F.col("amount")),
        )
        .drop("prev_lat", "prev_lng")
    )

    # ---- Fraud scoring ----
    scored = enriched.withColumn(
        "fraud_score",
        # Velocity component: high count in window
        F.when(F.col("window_txn_count") >= VELOCITY_THRESHOLD, F.lit(0.35)).otherwise(
            F.lit(0.0)
        )
        +
        # Amount anomaly: deviation from rolling mean
        F.when(
            (F.col("rolling_std_amount") > 0)
            & (
                (F.col("amount") - F.col("rolling_avg_amount"))
                / F.col("rolling_std_amount")
                > AMOUNT_STD_THRESHOLD
            ),
            F.lit(0.35),
        ).otherwise(F.lit(0.0))
        +
        # Geographic impossibility: large distance from previous txn
        F.when(
            F.col("geo_distance_km") > GEO_DISTANCE_THRESHOLD, F.lit(0.30)
        ).otherwise(F.lit(0.0)),
    )

    # Clamp score to [0, 1]
    scored = scored.withColumn(
        "fraud_score",
        F.when(F.col("fraud_score") > 1.0, F.lit(1.0)).otherwise(F.col("fraud_score")),
    )

    # Flag alerts
    scored = scored.withColumn(
        "is_alert",
        F.col("fraud_score") >= ALERT_SCORE_THRESHOLD,
    )

    # ---- Write to Postgres ----
    _write_to_postgres(scored)

    logger.info("Micro-batch %d complete", batch_id)


# ---------------------------------------------------------------------------
# Postgres sink (idempotent upserts)
# ---------------------------------------------------------------------------


def _get_pg_connection():
    """Create a psycopg2 connection to the warehouse."""
    return psycopg2.connect(
        host=PG_HOST,
        port=int(PG_PORT),
        dbname=PG_DB,
        user=PG_USER,
        password=PG_PASSWORD,
    )


def _write_to_postgres(df: DataFrame) -> None:
    """
    Write scored transactions and alerts to Postgres using idempotent upserts.
    ON CONFLICT (transaction_id) DO UPDATE ensures replaying events does not
    create duplicate rows.
    """
    # Collect to driver -- acceptable for moderate throughput; for very high
    # throughput, use foreachPartition instead.
    rows = df.collect()
    if not rows:
        return

    conn = _get_pg_connection()
    try:
        with conn.cursor() as cur:
            # Upsert scored transactions
            scored_values = [
                (
                    row["transaction_id"],
                    row["account_id"],
                    row["event_time"],
                    float(row["amount"]),
                    row["currency"],
                    row["merchant_category"],
                    row["merchant_name"],
                    float(row["location_lat"]) if row["location_lat"] else None,
                    float(row["location_lng"]) if row["location_lng"] else None,
                    row["location_country"],
                    row["card_type"],
                    row["is_online"],
                    row["fraud_label"],
                    row["fraud_type"],
                    int(row["window_txn_count"]) if row["window_txn_count"] else None,
                    float(row["window_txn_sum"]) if row["window_txn_sum"] else None,
                    float(row["rolling_avg_amount"])
                    if row["rolling_avg_amount"]
                    else None,
                    float(row["rolling_std_amount"])
                    if row["rolling_std_amount"]
                    else None,
                    float(row["geo_distance_km"]) if row["geo_distance_km"] else None,
                    float(row["fraud_score"]),
                    row["is_alert"],
                )
                for row in rows
            ]

            upsert_sql = """
                INSERT INTO scored_transactions (
                    transaction_id, account_id, event_time, amount, currency,
                    merchant_category, merchant_name, location_lat, location_lng,
                    location_country, card_type, is_online,
                    fraud_label, fraud_type,
                    window_txn_count, window_txn_sum,
                    rolling_avg_amount, rolling_std_amount, geo_distance_km,
                    fraud_score, is_alert
                ) VALUES %s
                ON CONFLICT (transaction_id) DO UPDATE SET
                    fraud_score = EXCLUDED.fraud_score,
                    is_alert = EXCLUDED.is_alert,
                    window_txn_count = EXCLUDED.window_txn_count,
                    window_txn_sum = EXCLUDED.window_txn_sum,
                    rolling_avg_amount = EXCLUDED.rolling_avg_amount,
                    rolling_std_amount = EXCLUDED.rolling_std_amount,
                    geo_distance_km = EXCLUDED.geo_distance_km,
                    scored_at = NOW()
            """
            execute_values(cur, upsert_sql, scored_values, page_size=500)

            # Upsert alerts for high-score transactions
            alert_rows = [row for row in rows if row["is_alert"]]
            if alert_rows:
                alert_values = [
                    (
                        row["transaction_id"],
                        row["account_id"],
                        row["event_time"],
                        float(row["amount"]),
                        float(row["fraud_score"]),
                        row["fraud_type"],
                        _build_alert_reason(row),
                    )
                    for row in alert_rows
                ]

                alert_sql = """
                    INSERT INTO alerts (
                        transaction_id, account_id, event_time, amount,
                        fraud_score, fraud_type, alert_reason
                    ) VALUES %s
                    ON CONFLICT (transaction_id) DO UPDATE SET
                        fraud_score = EXCLUDED.fraud_score,
                        alert_reason = EXCLUDED.alert_reason
                """
                execute_values(cur, alert_sql, alert_values, page_size=500)

            conn.commit()
            logger.info(
                "Wrote %d scored transactions (%d alerts) to Postgres",
                len(scored_values),
                len(alert_rows),
            )
    except Exception:
        conn.rollback()
        logger.exception("Failed to write to Postgres")
        raise
    finally:
        conn.close()


def _build_alert_reason(row: Row) -> str:
    """Build a human-readable alert reason from scored features."""
    reasons = []
    if row["window_txn_count"] and row["window_txn_count"] >= VELOCITY_THRESHOLD:
        reasons.append(
            f"Velocity spike: {row['window_txn_count']} transactions in window"
        )
    if (
        row["rolling_std_amount"]
        and row["rolling_std_amount"] > 0
        and row["rolling_avg_amount"]
    ):
        z_score = (row["amount"] - row["rolling_avg_amount"]) / row[
            "rolling_std_amount"
        ]
        if z_score > AMOUNT_STD_THRESHOLD:
            reasons.append(f"Amount anomaly: {z_score:.1f} std devs above mean")
    if row["geo_distance_km"] and row["geo_distance_km"] > GEO_DISTANCE_THRESHOLD:
        reasons.append(
            f"Geographic impossibility: {row['geo_distance_km']:.0f} km from previous"
        )
    return "; ".join(reasons) if reasons else "High composite score"


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------


def main() -> None:
    """Entry point: start the streaming fraud scoring job."""
    logger.info("Starting Fraud Scoring Streaming Job")
    logger.info("Broker: %s, Topic: %s", BROKER, INPUT_TOPIC)

    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    transactions = read_transactions(spark)

    # Write stream using foreachBatch for custom Postgres sink
    query = (
        transactions.writeStream.foreachBatch(compute_features_and_score)
        .outputMode("append")
        .option("checkpointLocation", "/tmp/spark-checkpoints/fraud-scoring")
        .trigger(processingTime="10 seconds")
        .start()
    )

    logger.info("Streaming query started, awaiting termination...")
    query.awaitTermination()


if __name__ == "__main__":
    main()
