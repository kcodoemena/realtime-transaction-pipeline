#!/usr/bin/env python3
"""
Register Avro schemas with the Redpanda Schema Registry.

Uses the Confluent Schema Registry REST API (compatible with Redpanda's
built-in registry) to register schemas for the three pipeline topics:
  - transactions-value
  - scored_transactions-value
  - alerts-value

The script is idempotent: re-running it will either register a new version
(if the schema changed in a compatible way) or return the existing version.

Usage:
    python schemas/register_schemas.py
    python schemas/register_schemas.py --registry http://localhost:18081
    python schemas/register_schemas.py --compatibility BACKWARD
"""

import argparse
import json
import logging
import os
import sys
from pathlib import Path

import requests

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

REGISTRY_URL = os.getenv("SCHEMA_REGISTRY_URL", "http://localhost:18081")

# Map of subject name -> Avro schema file
SCHEMAS_DIR = Path(__file__).parent

SUBJECT_SCHEMA_MAP = {
    "transactions-value": SCHEMAS_DIR / "transaction.avsc",
    "scored_transactions-value": SCHEMAS_DIR / "scored_transaction.avsc",
    "alerts-value": SCHEMAS_DIR / "alert.avsc",
}


# ---------------------------------------------------------------------------
# Schema Registry API helpers
# ---------------------------------------------------------------------------


def check_registry_health(registry_url: str) -> bool:
    """Verify the schema registry is reachable."""
    try:
        resp = requests.get(f"{registry_url}/subjects", timeout=5)
        resp.raise_for_status()
        return True
    except requests.exceptions.RequestException as e:
        logger.error("Schema registry not reachable at %s: %s", registry_url, e)
        return False


def set_compatibility(registry_url: str, subject: str, level: str) -> bool:
    """
    Set the compatibility level for a subject.

    Levels: BACKWARD, BACKWARD_TRANSITIVE, FORWARD, FORWARD_TRANSITIVE,
            FULL, FULL_TRANSITIVE, NONE
    """
    url = f"{registry_url}/config/{subject}"
    payload = {"compatibility": level}
    try:
        resp = requests.put(url, json=payload, timeout=5)
        if resp.status_code in (200, 204):
            logger.info("Compatibility for %s set to %s", subject, level)
            return True
        else:
            logger.warning(
                "Failed to set compatibility for %s: %d %s",
                subject,
                resp.status_code,
                resp.text,
            )
            return False
    except requests.exceptions.RequestException as e:
        logger.error("Error setting compatibility for %s: %s", subject, e)
        return False


def register_schema(registry_url: str, subject: str, schema_path: Path) -> int | None:
    """
    Register an Avro schema with the registry.

    Returns the schema ID on success, or None on failure.
    """
    schema_str = schema_path.read_text()

    # Validate it's valid JSON
    try:
        json.loads(schema_str)
    except json.JSONDecodeError as e:
        logger.error("Invalid JSON in %s: %s", schema_path, e)
        return None

    url = f"{registry_url}/subjects/{subject}/versions"
    payload = {
        "schemaType": "AVRO",
        "schema": schema_str,
    }

    try:
        resp = requests.post(
            url,
            json=payload,
            headers={"Content-Type": "application/vnd.schemaregistry.v1+json"},
            timeout=10,
        )

        if resp.status_code == 200:
            schema_id = resp.json().get("id")
            logger.info("Registered %s -> schema ID %d", subject, schema_id)
            return schema_id
        elif resp.status_code == 409:
            logger.warning(
                "Schema for %s is incompatible with the current version: %s",
                subject,
                resp.text,
            )
            return None
        else:
            logger.error(
                "Failed to register %s: %d %s",
                subject,
                resp.status_code,
                resp.text,
            )
            return None

    except requests.exceptions.RequestException as e:
        logger.error("Error registering schema for %s: %s", subject, e)
        return None


def list_subjects(registry_url: str) -> list[str]:
    """List all registered subjects."""
    try:
        resp = requests.get(f"{registry_url}/subjects", timeout=5)
        resp.raise_for_status()
        return resp.json()
    except requests.exceptions.RequestException as e:
        logger.error("Error listing subjects: %s", e)
        return []


def get_latest_schema(registry_url: str, subject: str) -> dict | None:
    """Retrieve the latest schema version for a subject."""
    try:
        resp = requests.get(
            f"{registry_url}/subjects/{subject}/versions/latest", timeout=5
        )
        if resp.status_code == 200:
            return resp.json()
        return None
    except requests.exceptions.RequestException as e:
        logger.error("Error fetching schema for %s: %s", subject, e)
        return None


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------


def main():
    parser = argparse.ArgumentParser(
        description="Register Avro schemas with the Redpanda Schema Registry"
    )
    parser.add_argument(
        "--registry",
        default=REGISTRY_URL,
        help=f"Schema Registry URL (default: {REGISTRY_URL})",
    )
    parser.add_argument(
        "--compatibility",
        default="BACKWARD",
        choices=[
            "BACKWARD",
            "BACKWARD_TRANSITIVE",
            "FORWARD",
            "FORWARD_TRANSITIVE",
            "FULL",
            "FULL_TRANSITIVE",
            "NONE",
        ],
        help="Compatibility level to set for each subject (default: BACKWARD)",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Validate schemas without registering them",
    )
    args = parser.parse_args()

    registry_url = args.registry.rstrip("/")

    # Health check
    if not args.dry_run:
        if not check_registry_health(registry_url):
            logger.error(
                "Cannot reach schema registry. Is Redpanda running?\n"
                "  docker compose up -d redpanda\n"
                "  Registry endpoint: %s",
                registry_url,
            )
            sys.exit(1)

    # Register each schema
    results = {}
    for subject, schema_path in SUBJECT_SCHEMA_MAP.items():
        if not schema_path.exists():
            logger.error("Schema file not found: %s", schema_path)
            results[subject] = None
            continue

        # Validate JSON
        try:
            schema_content = json.loads(schema_path.read_text())
            logger.info(
                "Validated %s: %s (namespace: %s)",
                schema_path.name,
                schema_content.get("name", "unknown"),
                schema_content.get("namespace", "unknown"),
            )
        except json.JSONDecodeError as e:
            logger.error("Invalid JSON in %s: %s", schema_path, e)
            results[subject] = None
            continue

        if args.dry_run:
            logger.info("[DRY RUN] Would register %s from %s", subject, schema_path)
            results[subject] = "dry-run"
            continue

        # Set compatibility level before registering
        set_compatibility(registry_url, subject, args.compatibility)

        # Register the schema
        schema_id = register_schema(registry_url, subject, schema_path)
        results[subject] = schema_id

    # Summary
    print()
    print("=" * 60)
    print("  SCHEMA REGISTRATION SUMMARY")
    print("=" * 60)
    for subject, result in results.items():
        status = (
            f"ID {result}"
            if isinstance(result, int)
            else "dry-run"
            if result == "dry-run"
            else "FAILED"
        )
        print(f"  {subject:<35} {status}")
    print("=" * 60)

    if not args.dry_run:
        print()
        subjects = list_subjects(registry_url)
        print(f"  Registered subjects: {subjects}")

    # Exit with error if any registration failed
    if any(v is None for v in results.values()):
        sys.exit(1)


if __name__ == "__main__":
    main()
