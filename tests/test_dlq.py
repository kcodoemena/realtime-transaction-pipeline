"""Tests for the DLQ message builder in streaming/dlq.py.

These tests exercise build_dlq_message (pure function, no Kafka dependency)
and the _truncate helper. The confluent_kafka dependency is mocked since
these tests run without a Kafka broker.
"""

import sys
from datetime import datetime
from pathlib import Path
from unittest import mock

import pytest

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))
sys.path.insert(0, str(PROJECT_ROOT / "streaming"))

# Mock confluent_kafka before importing the module so collection succeeds
# even when the library is not installed.
sys.modules.setdefault("confluent_kafka", mock.MagicMock())

try:
    from streaming.dlq import _truncate, build_dlq_message
except TypeError:
    # Python < 3.10 does not support PEP 604 union types (int | None).
    # The DLQ module uses that syntax, so skip these tests on older runtimes.
    pytest.skip(
        "streaming.dlq requires Python >= 3.10 for PEP 604 type unions",
        allow_module_level=True,
    )


# ---------------------------------------------------------------------------
# build_dlq_message tests
# ---------------------------------------------------------------------------


class TestBuildDLQMessage:
    def test_required_fields_present(self):
        msg = build_dlq_message(
            original_message='{"bad": "data"}',
            error_reason="Missing required field: amount",
            error_type="validation_error",
            source_topic="transactions",
        )
        assert msg["original_message"] == '{"bad": "data"}'
        assert msg["error_reason"] == "Missing required field: amount"
        assert msg["error_type"] == "validation_error"
        assert msg["source_topic"] == "transactions"
        assert msg["pipeline_component"] == "fraud_scoring_job"
        assert "timestamp" in msg

    def test_timestamp_is_iso8601(self):
        msg = build_dlq_message(
            original_message="raw",
            error_reason="parse failure",
            error_type="parse_error",
            source_topic="transactions",
        )
        # Should parse without error
        datetime.fromisoformat(msg["timestamp"])

    def test_optional_partition_and_offset(self):
        msg = build_dlq_message(
            original_message="raw",
            error_reason="reason",
            error_type="processing_error",
            source_topic="transactions",
            partition=3,
            offset=42,
        )
        assert msg["partition"] == 3
        assert msg["offset"] == 42

    def test_defaults_partition_offset_to_none(self):
        msg = build_dlq_message(
            original_message="raw",
            error_reason="reason",
            error_type="parse_error",
            source_topic="transactions",
        )
        assert msg["partition"] is None
        assert msg["offset"] is None

    def test_custom_pipeline_component(self):
        msg = build_dlq_message(
            original_message="raw",
            error_reason="reason",
            error_type="parse_error",
            source_topic="transactions",
            pipeline_component="custom_component",
        )
        assert msg["pipeline_component"] == "custom_component"

    def test_error_types(self):
        for error_type in ("parse_error", "validation_error", "processing_error"):
            msg = build_dlq_message(
                original_message="x",
                error_reason="r",
                error_type=error_type,
                source_topic="t",
            )
            assert msg["error_type"] == error_type


# ---------------------------------------------------------------------------
# _truncate tests
# ---------------------------------------------------------------------------


class TestTruncate:
    def test_short_string_unchanged(self):
        assert _truncate("hello", 10) == "hello"

    def test_exact_length_unchanged(self):
        assert _truncate("hello", 5) == "hello"

    def test_long_string_truncated(self):
        result = _truncate("hello world", 5)
        assert result == "hello..."
        assert len(result) == 8  # 5 + len("...")

    def test_empty_string(self):
        assert _truncate("", 10) == ""
