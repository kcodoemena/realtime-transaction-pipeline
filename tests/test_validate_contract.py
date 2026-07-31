"""Tests for the ContractValidator in contracts/validate_contract.py."""

import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path

import pytest

# Ensure the project root is importable
PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))
sys.path.insert(0, str(PROJECT_ROOT / "contracts"))

from contracts.validate_contract import ContractValidator, ValidationResult

CONTRACT_PATH = PROJECT_ROOT / "contracts" / "transaction_contract.yaml"


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


@pytest.fixture
def validator():
    """Return a ContractValidator loaded from the real contract YAML."""
    return ContractValidator(contract_path=CONTRACT_PATH)


def _valid_event() -> dict:
    """Return a minimal valid transaction event."""
    return {
        "schema_version": "1.0",
        "event_type": "transaction",
        "event_time": datetime.now(timezone.utc).isoformat(),
        "payload": {
            "transaction_id": str(uuid.uuid4()),
            "account_id": "ACCT-00001",
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "amount": 42.50,
            "currency": "USD",
            "merchant_category": "grocery",
            "merchant_name": "FreshMart",
            "location": {
                "lat": 40.7128,
                "lng": -74.0060,
                "country": "US",
            },
            "card_type": "visa",
            "is_online": False,
            "fraud_label": False,
            "fraud_type": None,
        },
    }


# ---------------------------------------------------------------------------
# ValidationResult unit tests
# ---------------------------------------------------------------------------


class TestValidationResult:
    def test_empty_result_is_valid(self):
        r = ValidationResult()
        assert r.is_valid is True
        assert len(r.errors) == 0
        assert len(r.warnings) == 0

    def test_result_with_error_is_invalid(self):
        r = ValidationResult()
        r.add_error("something broke")
        assert r.is_valid is False
        assert "something broke" in r.errors

    def test_result_with_only_warning_is_valid(self):
        r = ValidationResult()
        r.add_warning("minor issue")
        assert r.is_valid is True
        assert "minor issue" in r.warnings

    def test_to_dict(self):
        r = ValidationResult()
        r.add_error("err1")
        r.add_warning("warn1")
        d = r.to_dict()
        assert d["valid"] is False
        assert d["error_count"] == 1
        assert d["warning_count"] == 1

    def test_repr(self):
        r = ValidationResult()
        assert "VALID" in repr(r)
        r.add_error("e")
        assert "INVALID" in repr(r)


# ---------------------------------------------------------------------------
# ContractValidator tests -- valid events
# ---------------------------------------------------------------------------


class TestContractValidatorValid:
    def test_valid_event_passes(self, validator):
        event = _valid_event()
        result = validator.validate(event)
        assert result.is_valid, f"Expected valid but got errors: {result.errors}"

    def test_valid_event_with_fraud_type(self, validator):
        event = _valid_event()
        event["payload"]["fraud_label"] = True
        event["payload"]["fraud_type"] = "velocity_spike"
        result = validator.validate(event)
        assert result.is_valid, f"Errors: {result.errors}"

    def test_nullable_fraud_type_accepts_none(self, validator):
        event = _valid_event()
        event["payload"]["fraud_type"] = None
        result = validator.validate(event)
        assert result.is_valid


# ---------------------------------------------------------------------------
# ContractValidator tests -- invalid events
# ---------------------------------------------------------------------------


class TestContractValidatorInvalid:
    def test_non_dict_event(self, validator):
        result = validator.validate("not a dict")
        assert not result.is_valid
        assert any("must be a JSON object" in e for e in result.errors)

    def test_missing_required_field(self, validator):
        event = _valid_event()
        del event["schema_version"]
        result = validator.validate(event)
        assert not result.is_valid
        assert any("schema_version" in e for e in result.errors)

    def test_missing_required_payload_field(self, validator):
        event = _valid_event()
        del event["payload"]["transaction_id"]
        result = validator.validate(event)
        assert not result.is_valid
        assert any("transaction_id" in e for e in result.errors)

    def test_wrong_type_amount(self, validator):
        event = _valid_event()
        event["payload"]["amount"] = "not_a_number"
        result = validator.validate(event)
        assert not result.is_valid
        assert any("amount" in e and "type" in e.lower() for e in result.errors)

    def test_invalid_enum_currency(self, validator):
        event = _valid_event()
        event["payload"]["currency"] = "XYZ"
        result = validator.validate(event)
        assert not result.is_valid
        assert any("currency" in e for e in result.errors)

    def test_invalid_enum_merchant_category(self, validator):
        event = _valid_event()
        event["payload"]["merchant_category"] = "spaceflight"
        result = validator.validate(event)
        assert not result.is_valid

    def test_amount_below_minimum(self, validator):
        event = _valid_event()
        event["payload"]["amount"] = -10.0
        result = validator.validate(event)
        assert not result.is_valid
        assert any("minimum" in e for e in result.errors)

    def test_latitude_out_of_range(self, validator):
        event = _valid_event()
        event["payload"]["location"]["lat"] = 100.0
        result = validator.validate(event)
        assert not result.is_valid
        assert any("maximum" in e for e in result.errors)

    def test_longitude_out_of_range(self, validator):
        event = _valid_event()
        event["payload"]["location"]["lng"] = -200.0
        result = validator.validate(event)
        assert not result.is_valid
        assert any("minimum" in e for e in result.errors)

    def test_invalid_uuid_format(self, validator):
        event = _valid_event()
        event["payload"]["transaction_id"] = "not-a-uuid"
        result = validator.validate(event)
        assert not result.is_valid
        assert any("UUID" in e for e in result.errors)

    def test_invalid_iso8601_format(self, validator):
        event = _valid_event()
        event["event_time"] = "Jan 1 2024"
        result = validator.validate(event)
        assert not result.is_valid
        assert any("ISO-8601" in e for e in result.errors)

    def test_invalid_event_type_enum(self, validator):
        event = _valid_event()
        event["event_type"] = "refund"
        result = validator.validate(event)
        assert not result.is_valid


# ---------------------------------------------------------------------------
# Contract metadata accessors
# ---------------------------------------------------------------------------


class TestContractMetadata:
    def test_get_quality_rules(self, validator):
        rules = validator.get_quality_rules()
        assert isinstance(rules, list)
        assert len(rules) > 0
        assert any(r.get("type") == "freshness" for r in rules)

    def test_get_sla_rules(self, validator):
        slas = validator.get_sla_rules()
        assert isinstance(slas, list)
        assert len(slas) > 0

    def test_get_contract_info(self, validator):
        info = validator.get_contract_info()
        assert "title" in info
        assert "version" in info

    def test_contract_file_not_found(self):
        with pytest.raises(FileNotFoundError):
            ContractValidator(contract_path=Path("/nonexistent/contract.yaml"))
