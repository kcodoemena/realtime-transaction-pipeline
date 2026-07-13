#!/usr/bin/env python3
"""
Evaluate the fraud scoring pipeline against injected ground-truth labels.

Connects to the Postgres warehouse and computes precision, recall, F1 score,
and a confusion matrix for the rule-based fraud scoring model.

Ground truth: `fraud_label` (injected by the producer)
Prediction:   `is_alert` (flagged by the streaming fraud scoring job)

Usage:
    python evaluation/evaluate_scoring.py
    python evaluation/evaluate_scoring.py --threshold 0.5
"""

import argparse
import os
import sys

import psycopg2
from psycopg2.extras import RealDictCursor

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

PG_HOST = os.getenv("POSTGRES_HOST", "localhost")
PG_PORT = os.getenv("POSTGRES_PORT", "5432")
PG_DB = os.getenv("POSTGRES_DB", "warehouse")
PG_USER = os.getenv("POSTGRES_USER", "pipeline")
PG_PASSWORD = os.getenv("POSTGRES_PASSWORD", "pipeline_secret")


def get_connection():
    """Create a psycopg2 connection to the warehouse."""
    return psycopg2.connect(
        host=PG_HOST,
        port=int(PG_PORT),
        dbname=PG_DB,
        user=PG_USER,
        password=PG_PASSWORD,
    )


def evaluate(threshold: float = 0.6) -> dict:
    """
    Compute evaluation metrics.

    Args:
        threshold: fraud_score threshold to use for prediction.
                   Transactions with score >= threshold are predicted as fraud.

    Returns:
        Dictionary with precision, recall, f1, and confusion matrix counts.
    """
    conn = get_connection()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            # Confusion matrix counts
            cur.execute(
                """
                SELECT
                    COUNT(*) FILTER (
                        WHERE fraud_label = TRUE AND fraud_score >= %s
                    ) AS true_positives,
                    COUNT(*) FILTER (
                        WHERE fraud_label = FALSE AND fraud_score >= %s
                    ) AS false_positives,
                    COUNT(*) FILTER (
                        WHERE fraud_label = TRUE AND fraud_score < %s
                    ) AS false_negatives,
                    COUNT(*) FILTER (
                        WHERE fraud_label = FALSE AND fraud_score < %s
                    ) AS true_negatives,
                    COUNT(*) AS total
                FROM scored_transactions
                """,
                (threshold, threshold, threshold, threshold),
            )
            row = cur.fetchone()

            tp = row["true_positives"]
            fp = row["false_positives"]
            fn = row["false_negatives"]
            tn = row["true_negatives"]
            total = row["total"]

            precision = tp / (tp + fp) if (tp + fp) > 0 else 0.0
            recall = tp / (tp + fn) if (tp + fn) > 0 else 0.0
            f1 = (
                2 * precision * recall / (precision + recall)
                if (precision + recall) > 0
                else 0.0
            )

            # Per fraud-type breakdown
            cur.execute(
                """
                SELECT
                    fraud_type,
                    COUNT(*) AS total,
                    COUNT(*) FILTER (WHERE fraud_score >= %s) AS detected,
                    COUNT(*) FILTER (WHERE fraud_score < %s) AS missed
                FROM scored_transactions
                WHERE fraud_label = TRUE AND fraud_type IS NOT NULL
                GROUP BY fraud_type
                ORDER BY fraud_type
                """,
                (threshold, threshold),
            )
            per_type = cur.fetchall()

            return {
                "threshold": threshold,
                "total_transactions": total,
                "true_positives": tp,
                "false_positives": fp,
                "false_negatives": fn,
                "true_negatives": tn,
                "precision": precision,
                "recall": recall,
                "f1_score": f1,
                "per_type": per_type,
            }
    finally:
        conn.close()


def print_report(metrics: dict) -> None:
    """Print a formatted evaluation report."""
    print("=" * 60)
    print("  FRAUD SCORING EVALUATION REPORT")
    print("=" * 60)
    print()
    print(f"  Score threshold:       {metrics['threshold']:.2f}")
    print(f"  Total transactions:    {metrics['total_transactions']:,}")
    print()
    print("  Confusion Matrix:")
    print(f"    True Positives:      {metrics['true_positives']:,}")
    print(f"    False Positives:     {metrics['false_positives']:,}")
    print(f"    False Negatives:     {metrics['false_negatives']:,}")
    print(f"    True Negatives:      {metrics['true_negatives']:,}")
    print()
    print(f"  Precision:             {metrics['precision']:.4f}")
    print(f"  Recall:                {metrics['recall']:.4f}")
    print(f"  F1 Score:              {metrics['f1_score']:.4f}")
    print()

    if metrics["per_type"]:
        print("  Detection by Fraud Type:")
        print(f"    {'Type':<25} {'Total':>7} {'Detected':>10} {'Missed':>8} {'Rate':>8}")
        print("    " + "-" * 58)
        for row in metrics["per_type"]:
            rate = (
                row["detected"] / row["total"] * 100 if row["total"] > 0 else 0
            )
            print(
                f"    {row['fraud_type']:<25} {row['total']:>7,} "
                f"{row['detected']:>10,} {row['missed']:>8,} {rate:>7.1f}%"
            )
        print()

    print("=" * 60)


def main():
    parser = argparse.ArgumentParser(
        description="Evaluate fraud scoring against ground-truth labels"
    )
    parser.add_argument(
        "--threshold",
        type=float,
        default=0.6,
        help="Fraud score threshold for alert classification (default: 0.6)",
    )
    args = parser.parse_args()

    try:
        metrics = evaluate(threshold=args.threshold)
    except psycopg2.OperationalError as e:
        print(f"Could not connect to Postgres: {e}", file=sys.stderr)
        print(
            "Ensure the pipeline is running and Postgres is accessible.",
            file=sys.stderr,
        )
        sys.exit(1)

    if metrics["total_transactions"] == 0:
        print("No scored transactions found in the warehouse.")
        print("Run the pipeline first to generate and score transactions.")
        sys.exit(0)

    print_report(metrics)


if __name__ == "__main__":
    main()
