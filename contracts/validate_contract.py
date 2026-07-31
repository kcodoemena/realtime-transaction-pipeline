#!/usr/bin/env python3
"""
Validate incoming transaction events against the data contract YAML definition.

Reads the contract from contracts/transaction_contract.yaml and validates
event payloads against the schema, type constraints, enum values, and range
boundaries defined in the contract.

This module can be used as:
  1. A library: import ContractValidator and call validate() on events.
  2. A CLI tool: pipe JSON events from stdin or pass a file for validation.

Usage:
    # Validate a single event from a file
    python contracts/validate_contract.py --event '{"schema_version": "1.0", ...}'

    # Validate events from a JSON file (one event per line)
    python contracts/validate_contract.py --file events.jsonl

    # Validate with verbose output
    python contracts/validate_contract.py --event '...' --verbose
"""

import argparse
import json
import logging
import re
import sys
from pathlib import Path
from typing import Any

import yaml

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

CONTRACT_PATH = Path(__file__).parent / "transaction_contract.yaml"


# ---------------------------------------------------------------------------
# Validation result
# ---------------------------------------------------------------------------


class ValidationResult:
    """Holds the outcome of validating a single event against the contract."""

    def __init__(self):
        self.errors: list[str] = []
        self.warnings: list[str] = []

    @property
    def is_valid(self) -> bool:
        return len(self.errors) == 0

    def add_error(self, message: str) -> None:
        self.errors.append(message)

    def add_warning(self, message: str) -> None:
        self.warnings.append(message)

    def __repr__(self) -> str:
        status = "VALID" if self.is_valid else "INVALID"
        return (
            f"ValidationResult({status}, "
            f"errors={len(self.errors)}, warnings={len(self.warnings)})"
        )

    def to_dict(self) -> dict:
        return {
            "valid": self.is_valid,
            "error_count": len(self.errors),
            "warning_count": len(self.warnings),
            "errors": self.errors,
            "warnings": self.warnings,
        }


# ---------------------------------------------------------------------------
# Contract validator
# ---------------------------------------------------------------------------


class ContractValidator:
    """
    Validates event payloads against a data contract YAML definition.

    Performs structural validation (required fields, types, enums, ranges)
    but not semantic validation (freshness, uniqueness) which requires
    stateful checks across multiple events.
    """

    # Map contract types to Python types
    TYPE_MAP = {
        "string": str,
        "number": (int, float),
        "integer": int,
        "boolean": bool,
        "object": dict,
        "array": list,
    }

    def __init__(self, contract_path: Path = CONTRACT_PATH):
        self.contract_path = contract_path
        self.contract = self._load_contract()
        self.schema = self.contract.get("schema", {})
        logger.info(
            "Loaded contract: %s v%s",
            self.contract.get("info", {}).get("title", "unknown"),
            self.contract.get("info", {}).get("version", "unknown"),
        )

    def _load_contract(self) -> dict:
        """Load and parse the contract YAML file."""
        if not self.contract_path.exists():
            raise FileNotFoundError(
                f"Contract file not found: {self.contract_path}"
            )
        with open(self.contract_path) as f:
            return yaml.safe_load(f)

    def validate(self, event: dict[str, Any]) -> ValidationResult:
        """
        Validate a single event against the contract schema.

        Args:
            event: The event dictionary to validate.

        Returns:
            A ValidationResult with any errors or warnings.
        """
        result = ValidationResult()

        if not isinstance(event, dict):
            result.add_error("Event must be a JSON object (dict)")
            return result

        # Validate against the schema
        self._validate_object(
            data=event,
            schema=self.schema,
            path="",
            result=result,
        )

        return result

    def _validate_object(
        self,
        data: dict,
        schema: dict,
        path: str,
        result: ValidationResult,
    ) -> None:
        """Recursively validate an object against its schema definition."""
        properties = schema.get("properties", {})

        for field_name, field_schema in properties.items():
            field_path = f"{path}.{field_name}" if path else field_name
            is_required = field_schema.get("required", False)
            is_nullable = field_schema.get("nullable", False)

            # Check presence
            if field_name not in data:
                if is_required:
                    result.add_error(f"Missing required field: {field_path}")
                continue

            value = data[field_name]

            # Handle nullable fields
            if value is None:
                if is_nullable:
                    continue
                elif is_required:
                    result.add_error(
                        f"Field {field_path} is required and cannot be null"
                    )
                continue

            # Check type
            expected_type = field_schema.get("type")
            if expected_type:
                self._validate_type(value, expected_type, field_path, result)

            # Recurse into nested objects
            if expected_type == "object" and isinstance(value, dict):
                self._validate_object(value, field_schema, field_path, result)

            # Check enum values
            if "enum" in field_schema and value is not None:
                if value not in field_schema["enum"]:
                    result.add_error(
                        f"Invalid value for {field_path}: '{value}' "
                        f"(expected one of: {field_schema['enum']})"
                    )

            # Check minimum/maximum
            if "minimum" in field_schema and isinstance(value, (int, float)):
                if value < field_schema["minimum"]:
                    result.add_error(
                        f"Value for {field_path} is {value}, "
                        f"below minimum {field_schema['minimum']}"
                    )
            if "maximum" in field_schema and isinstance(value, (int, float)):
                if value > field_schema["maximum"]:
                    result.add_error(
                        f"Value for {field_path} is {value}, "
                        f"above maximum {field_schema['maximum']}"
                    )

            # Check pattern
            if "pattern" in field_schema and isinstance(value, str):
                if not re.match(field_schema["pattern"], value):
                    result.add_warning(
                        f"Value for {field_path} does not match pattern "
                        f"'{field_schema['pattern']}': '{value}'"
                    )

            # Check format
            if "format" in field_schema and isinstance(value, str):
                self._validate_format(
                    value, field_schema["format"], field_path, result
                )

    def _validate_type(
        self,
        value: Any,
        expected_type: str,
        field_path: str,
        result: ValidationResult,
    ) -> None:
        """Validate a value's type against the expected contract type."""
        python_type = self.TYPE_MAP.get(expected_type)
        if python_type is None:
            return  # Unknown type, skip

        if not isinstance(value, python_type):
            # Allow int where number is expected
            if expected_type == "number" and isinstance(value, (int, float)):
                return
            result.add_error(
                f"Type mismatch for {field_path}: expected {expected_type}, "
                f"got {type(value).__name__}"
            )

    def _validate_format(
        self,
        value: str,
        fmt: str,
        field_path: str,
        result: ValidationResult,
    ) -> None:
        """Validate string format constraints."""
        if fmt == "uuid":
            uuid_pattern = (
                r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-"
                r"[0-9a-f]{4}-[0-9a-f]{12}$"
            )
            if not re.match(uuid_pattern, value, re.IGNORECASE):
                result.add_error(
                    f"Invalid UUID format for {field_path}: '{value}'"
                )

        elif fmt == "iso8601":
            # Basic ISO 8601 check (not exhaustive, but catches common issues)
            iso_pattern = r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}"
            if not re.match(iso_pattern, value):
                result.add_error(
                    f"Invalid ISO-8601 format for {field_path}: '{value}'"
                )

    def get_quality_rules(self) -> list[dict]:
        """Return the quality rules defined in the contract."""
        return self.contract.get("quality", [])

    def get_sla_rules(self) -> list[dict]:
        """Return the SLA rules defined in the contract."""
        return self.contract.get("sla", [])

    def get_contract_info(self) -> dict:
        """Return contract metadata."""
        return self.contract.get("info", {})


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------


def main():
    parser = argparse.ArgumentParser(
        description="Validate transaction events against the data contract"
    )
    parser.add_argument(
        "--event",
        type=str,
        help="JSON string of a single event to validate",
    )
    parser.add_argument(
        "--file",
        type=str,
        help="Path to a JSONL file (one JSON event per line)",
    )
    parser.add_argument(
        "--contract",
        type=str,
        default=str(CONTRACT_PATH),
        help=f"Path to the contract YAML file (default: {CONTRACT_PATH})",
    )
    parser.add_argument(
        "--verbose",
        action="store_true",
        help="Print detailed validation results",
    )
    args = parser.parse_args()

    if not args.event and not args.file:
        parser.print_help()
        print("\nProvide --event or --file to validate.")
        sys.exit(1)

    validator = ContractValidator(contract_path=Path(args.contract))

    events = []
    if args.event:
        try:
            events.append(json.loads(args.event))
        except json.JSONDecodeError as e:
            print(f"Invalid JSON: {e}", file=sys.stderr)
            sys.exit(1)

    if args.file:
        file_path = Path(args.file)
        if not file_path.exists():
            print(f"File not found: {file_path}", file=sys.stderr)
            sys.exit(1)
        with open(file_path) as f:
            for line_num, line in enumerate(f, 1):
                line = line.strip()
                if not line:
                    continue
                try:
                    events.append(json.loads(line))
                except json.JSONDecodeError as e:
                    print(
                        f"Invalid JSON on line {line_num}: {e}",
                        file=sys.stderr,
                    )

    # Validate all events
    total = len(events)
    valid_count = 0
    invalid_count = 0

    for i, event in enumerate(events, 1):
        result = validator.validate(event)
        if result.is_valid:
            valid_count += 1
        else:
            invalid_count += 1

        if args.verbose or not result.is_valid:
            txn_id = (
                event.get("payload", {}).get("transaction_id", "unknown")
                if isinstance(event, dict) else "unknown"
            )
            status = "VALID" if result.is_valid else "INVALID"
            print(f"\n[{i}/{total}] {status} -- transaction_id: {txn_id}")
            for err in result.errors:
                print(f"  ERROR:   {err}")
            for warn in result.warnings:
                print(f"  WARNING: {warn}")

    # Summary
    print()
    print("=" * 50)
    print("  VALIDATION SUMMARY")
    print("=" * 50)
    print(f"  Total events:   {total}")
    print(f"  Valid:           {valid_count}")
    print(f"  Invalid:         {invalid_count}")
    print(f"  Pass rate:       {valid_count / total * 100:.1f}%" if total > 0 else "  Pass rate:       N/A")
    print("=" * 50)

    # Print quality rules and SLAs
    if args.verbose:
        print("\n  Quality Rules:")
        for rule in validator.get_quality_rules():
            print(f"    - [{rule.get('type')}] {rule.get('description', rule.get('column', ''))}: {rule.get('threshold', rule.get('rule', ''))}")
        print("\n  SLAs:")
        for sla in validator.get_sla_rules():
            print(f"    - [{sla.get('type')}] {sla.get('description', '').strip()[:80]}: {sla.get('threshold')}")

    sys.exit(1 if invalid_count > 0 else 0)


if __name__ == "__main__":
    main()
