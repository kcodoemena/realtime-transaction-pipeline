#!/usr/bin/env python3
"""
Dead Letter Queue (DLQ) handler for the Real-Time Transaction Pipeline.

Provides utilities to route unparseable or invalid messages to a DLQ topic
instead of crashing the streaming job. Each DLQ entry wraps the original
message with error context for debugging.

DLQ message format:
    {
        "original_message": <raw string>,
        "error_reason": "description of what went wrong",
        "error_type": "parse_error | validation_error | processing_error",
        "source_topic": "transactions",
        "timestamp": "ISO-8601",
        "pipeline_component": "fraud_scoring_job"
    }

Usage:
    # In the streaming job
    from dlq import DLQHandler

    dlq = DLQHandler(broker="redpanda:9092")
    dlq.send(original_message=raw, error_reason="Missing required field: amount",
             error_type="validation_error", source_topic="transactions")

    # Monitor the DLQ
    python streaming/dlq.py --monitor --broker localhost:19092
"""

import argparse
import json
import logging
import os
import signal
from datetime import datetime, timezone
from typing import Any

from confluent_kafka import Consumer, KafkaError, Producer

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

DLQ_TOPIC = os.getenv("DLQ_TOPIC", "transactions.dlq")
BROKER = os.getenv("REDPANDA_BROKER", "localhost:19092")


# ---------------------------------------------------------------------------
# DLQ message builder
# ---------------------------------------------------------------------------


def build_dlq_message(
    original_message: str,
    error_reason: str,
    error_type: str,
    source_topic: str,
    partition: int | None = None,
    offset: int | None = None,
    pipeline_component: str = "fraud_scoring_job",
) -> dict[str, Any]:
    """
    Build a structured DLQ message wrapping the original failed message.

    Args:
        original_message: The raw message string that failed processing.
        error_reason: Human-readable description of the failure.
        error_type: Category of failure (parse_error, validation_error, processing_error).
        source_topic: The Kafka topic the original message came from.
        partition: Source partition number, if available.
        offset: Source offset, if available.
        pipeline_component: Name of the component that encountered the error.

    Returns:
        A dictionary ready to be serialized and sent to the DLQ topic.
    """
    return {
        "original_message": original_message,
        "error_reason": error_reason,
        "error_type": error_type,
        "source_topic": source_topic,
        "partition": partition,
        "offset": offset,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "pipeline_component": pipeline_component,
    }


# ---------------------------------------------------------------------------
# DLQ Handler (producer-side)
# ---------------------------------------------------------------------------


class DLQHandler:
    """
    Handles routing failed messages to the dead letter queue topic.

    Thread-safe: uses a single confluent-kafka Producer internally.
    """

    def __init__(
        self,
        broker: str = BROKER,
        dlq_topic: str = DLQ_TOPIC,
        pipeline_component: str = "fraud_scoring_job",
    ):
        self.dlq_topic = dlq_topic
        self.pipeline_component = pipeline_component
        self._producer = Producer(
            {
                "bootstrap.servers": broker,
                "client.id": f"dlq-producer-{pipeline_component}",
                "acks": "all",
                "retries": 3,
                "retry.backoff.ms": 100,
            }
        )
        self._dlq_count = 0
        logger.info(
            "DLQ handler initialized: topic=%s, component=%s",
            dlq_topic,
            pipeline_component,
        )

    def send(
        self,
        original_message: str,
        error_reason: str,
        error_type: str = "processing_error",
        source_topic: str = "transactions",
        partition: int | None = None,
        offset: int | None = None,
    ) -> None:
        """
        Send a failed message to the DLQ topic.

        This method is designed to never raise -- DLQ failures are logged
        but do not crash the streaming job.
        """
        try:
            dlq_msg = build_dlq_message(
                original_message=original_message,
                error_reason=error_reason,
                error_type=error_type,
                source_topic=source_topic,
                partition=partition,
                offset=offset,
                pipeline_component=self.pipeline_component,
            )

            value = json.dumps(dlq_msg, default=str).encode("utf-8")

            self._producer.produce(
                topic=self.dlq_topic,
                value=value,
                callback=self._delivery_callback,
            )
            self._producer.poll(0)
            self._dlq_count += 1

        except Exception as e:
            # DLQ should never crash the main pipeline
            logger.error("Failed to send message to DLQ (swallowed): %s", e)

    def _delivery_callback(self, err: KafkaError | None, msg: Any) -> None:
        """Log DLQ delivery result."""
        if err is not None:
            logger.error("DLQ delivery failed: %s", err)
        else:
            logger.debug(
                "DLQ message delivered to %s [%d] @ %d",
                msg.topic(),
                msg.partition(),
                msg.offset(),
            )

    def flush(self, timeout: float = 5.0) -> int:
        """Flush pending DLQ messages. Returns count of unflushed messages."""
        return self._producer.flush(timeout=timeout)

    @property
    def dlq_count(self) -> int:
        """Number of messages sent to the DLQ since initialization."""
        return self._dlq_count


# ---------------------------------------------------------------------------
# DLQ Monitor (consumer-side)
# ---------------------------------------------------------------------------


class DLQMonitor:
    """
    Consumes and logs messages from the DLQ topic for monitoring.

    Useful for debugging failed messages and tracking error patterns.
    """

    def __init__(
        self,
        broker: str = BROKER,
        dlq_topic: str = DLQ_TOPIC,
        group_id: str = "dlq-monitor",
    ):
        self.dlq_topic = dlq_topic
        self._consumer = Consumer(
            {
                "bootstrap.servers": broker,
                "group.id": group_id,
                "auto.offset.reset": "earliest",
                "enable.auto.commit": True,
            }
        )
        self._shutdown = False

    def run(self, max_messages: int | None = None) -> list[dict]:
        """
        Consume and display DLQ messages.

        Args:
            max_messages: Stop after consuming this many messages. None = run forever.

        Returns:
            List of consumed DLQ messages (useful for testing).
        """
        self._consumer.subscribe([self.dlq_topic])
        messages = []
        count = 0

        signal.signal(signal.SIGINT, lambda *_: setattr(self, "_shutdown", True))
        signal.signal(signal.SIGTERM, lambda *_: setattr(self, "_shutdown", True))

        logger.info("DLQ Monitor started, consuming from %s", self.dlq_topic)

        try:
            while not self._shutdown:
                msg = self._consumer.poll(timeout=1.0)
                if msg is None:
                    continue
                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        continue
                    logger.error("Consumer error: %s", msg.error())
                    continue

                try:
                    dlq_entry = json.loads(msg.value().decode("utf-8"))
                except (json.JSONDecodeError, UnicodeDecodeError):
                    dlq_entry = {"raw": msg.value().decode("utf-8", errors="replace")}

                messages.append(dlq_entry)
                count += 1

                # Pretty-print the DLQ entry
                print()
                print("-" * 70)
                print(f"  DLQ Entry #{count}")
                print(f"  Timestamp:  {dlq_entry.get('timestamp', 'unknown')}")
                print(f"  Error Type: {dlq_entry.get('error_type', 'unknown')}")
                print(f"  Reason:     {dlq_entry.get('error_reason', 'unknown')}")
                print(f"  Source:     {dlq_entry.get('source_topic', 'unknown')}")
                print(f"  Partition:  {dlq_entry.get('partition', 'N/A')}")
                print(f"  Offset:     {dlq_entry.get('offset', 'N/A')}")
                print(f"  Component:  {dlq_entry.get('pipeline_component', 'unknown')}")
                print(
                    f"  Original:   {_truncate(dlq_entry.get('original_message', ''), 200)}"
                )
                print("-" * 70)

                if max_messages is not None and count >= max_messages:
                    break

        finally:
            self._consumer.close()
            logger.info("DLQ Monitor stopped after %d messages", count)

        return messages


def _truncate(s: str, max_len: int) -> str:
    """Truncate a string for display."""
    if len(s) <= max_len:
        return s
    return s[:max_len] + "..."


# ---------------------------------------------------------------------------
# Postgres DLQ sink
# ---------------------------------------------------------------------------


def write_dlq_to_postgres(
    dlq_messages: list[dict],
    pg_host: str = "localhost",
    pg_port: int = 5432,
    pg_db: str = "warehouse",
    pg_user: str = "pipeline",
    pg_password: str = "pipeline_secret",
) -> int:
    """
    Write DLQ messages to the dead_letter_events table in Postgres.

    Returns the number of rows inserted.
    """
    import psycopg2
    from psycopg2.extras import execute_values

    if not dlq_messages:
        return 0

    conn = psycopg2.connect(
        host=pg_host,
        port=pg_port,
        dbname=pg_db,
        user=pg_user,
        password=pg_password,
    )

    try:
        with conn.cursor() as cur:
            values = [
                (
                    msg.get("source_topic"),
                    msg.get("partition"),
                    msg.get("offset"),
                    msg.get("original_message", ""),
                    msg.get("error_type", "unknown"),
                    msg.get("error_reason", ""),
                    msg.get("pipeline_component", "unknown"),
                    msg.get("timestamp"),
                )
                for msg in dlq_messages
            ]

            sql = """
                INSERT INTO dead_letter_events (
                    source_topic, source_partition, source_offset,
                    original_message, error_type, error_reason,
                    pipeline_component, event_timestamp
                ) VALUES %s
            """
            execute_values(cur, sql, values, page_size=100)
            conn.commit()
            logger.info("Wrote %d DLQ entries to Postgres", len(values))
            return len(values)
    except Exception:
        conn.rollback()
        logger.exception("Failed to write DLQ entries to Postgres")
        return 0
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------


def main():
    parser = argparse.ArgumentParser(
        description="Dead Letter Queue monitor and utilities"
    )
    parser.add_argument(
        "--monitor",
        action="store_true",
        help="Start the DLQ monitor (consumes and displays DLQ messages)",
    )
    parser.add_argument(
        "--broker",
        default=os.getenv("REDPANDA_BROKER", "localhost:19092"),
        help="Kafka/Redpanda bootstrap server",
    )
    parser.add_argument(
        "--topic",
        default=DLQ_TOPIC,
        help=f"DLQ topic name (default: {DLQ_TOPIC})",
    )
    parser.add_argument(
        "--max-messages",
        type=int,
        default=None,
        help="Stop after consuming N messages (default: run until interrupted)",
    )
    args = parser.parse_args()

    if args.monitor:
        monitor = DLQMonitor(
            broker=args.broker,
            dlq_topic=args.topic,
        )
        monitor.run(max_messages=args.max_messages)
    else:
        parser.print_help()
        print("\nUse --monitor to start the DLQ consumer.")


if __name__ == "__main__":
    main()
