"""Basic import tests for all project modules.

These verify that each module can be imported without errors, catching
syntax issues, missing dependencies in the module-level scope, and
broken import chains. Modules that require external services (Kafka,
Spark, Postgres, Streamlit, Airflow) are tested only for importability
of their pure-Python components or skipped with a clear reason.
"""

import importlib
import sys
from pathlib import Path

import pytest

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))


class TestContractsImports:
    def test_import_validate_contract(self):
        mod = importlib.import_module("contracts.validate_contract")
        assert hasattr(mod, "ContractValidator")
        assert hasattr(mod, "ValidationResult")


class TestStreamingImports:
    def test_import_dlq_build_message(self):
        """Import the pure-Python build_dlq_message function from dlq.py.

        The full module requires confluent_kafka, so we test selectively.
        """
        from unittest import mock

        sys.modules.setdefault("confluent_kafka", mock.MagicMock())
        try:
            mod = importlib.import_module("streaming.dlq")
            assert hasattr(mod, "build_dlq_message")
            assert hasattr(mod, "_truncate")
        except ImportError as e:
            if "confluent_kafka" in str(e):
                pytest.skip("confluent_kafka not installed")
            raise
        except TypeError as e:
            if "unsupported operand" in str(e):
                pytest.skip("Requires Python >= 3.10 for PEP 604 unions")
            raise

    def test_import_fraud_scoring_job(self):
        """The fraud scoring job requires pyspark; skip if unavailable."""
        try:
            importlib.import_module("streaming.fraud_scoring_job")
        except ImportError as e:
            if "pyspark" in str(e):
                pytest.skip("pyspark not installed")
            raise


class TestProducerImports:
    def test_import_generate_transactions(self):
        try:
            mod = importlib.import_module("producer.generate_transactions")
            assert hasattr(mod, "generate_normal_transaction")
        except ImportError as e:
            if "confluent_kafka" in str(e) or "faker" in str(e):
                pytest.skip(f"Optional dependency not installed: {e}")
            raise


class TestSchemasImports:
    def test_import_register_schemas(self):
        try:
            mod = importlib.import_module("schemas.register_schemas")
            assert hasattr(mod, "register_schema")
        except ImportError as e:
            if "requests" in str(e):
                pytest.skip("requests not installed")
            raise


class TestEvaluationImports:
    def test_import_evaluate_scoring(self):
        try:
            mod = importlib.import_module("evaluation.evaluate_scoring")
            assert hasattr(mod, "evaluate")
        except ImportError as e:
            if "psycopg2" in str(e):
                pytest.skip("psycopg2 not installed")
            raise
