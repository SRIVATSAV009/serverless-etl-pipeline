"""
Tests — Lambda Handler & Validator
Run with: pytest tests/ -v --cov=src/lambda
"""

import json
import pytest
from unittest.mock import patch, MagicMock
import sys
import os

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../src/lambda"))

from validator import SchemaValidator, ValidationResult


# ── SchemaValidator Tests ─────────────────────────────────────────────────────

class TestSchemaValidator:

    def test_valid_sales_record(self):
        record = {
            "transaction_id": "TXN-001",
            "store_id": "STORE-A",
            "product_id": "SKU-123",
            "quantity": 2,
            "price": 19.99,
            "timestamp": "2025-04-13T10:00:00Z",
        }
        line = json.dumps(record).encode("utf-8")
        validator = SchemaValidator("sales")
        result = validator.validate(line)
        assert result.is_valid is True
        assert result.errors == []

    def test_missing_required_field(self):
        record = {
            "transaction_id": "TXN-002",
            "store_id": "STORE-A",
            # missing product_id, quantity, price, timestamp
        }
        lines = "\n".join([json.dumps(record)] * 20).encode("utf-8")
        validator = SchemaValidator("sales")
        result = validator.validate(lines)
        assert result.is_valid is False
        assert any("missing" in e.lower() or "required" in e.lower() for e in result.errors)

    def test_wrong_field_type(self):
        record = {
            "transaction_id": "TXN-003",
            "store_id": "STORE-A",
            "product_id": "SKU-123",
            "quantity": "not-a-number",  # should be numeric
            "price": 9.99,
            "timestamp": "2025-04-13T10:00:00Z",
        }
        lines = "\n".join([json.dumps(record)] * 20).encode("utf-8")
        validator = SchemaValidator("sales")
        result = validator.validate(lines)
        assert result.is_valid is False

    def test_invalid_json(self):
        bad_content = b"this is not json\nalso not json\n" * 20
        validator = SchemaValidator("sales")
        result = validator.validate(bad_content)
        assert result.is_valid is False

    def test_empty_file(self):
        validator = SchemaValidator("sales")
        result = validator.validate(b"")
        assert result.is_valid is False
        assert any("empty" in e.lower() for e in result.errors)

    def test_unknown_source_type(self):
        with pytest.raises(ValueError, match="Unknown source type"):
            SchemaValidator("nonexistent_source")

    def test_high_error_rate_fails(self):
        """More than 10% bad records should fail validation."""
        good_record = {
            "transaction_id": "TXN-001",
            "store_id": "STORE-A",
            "product_id": "SKU-123",
            "quantity": 2,
            "price": 9.99,
            "timestamp": "2025-04-13T10:00:00Z",
        }
        bad_record = {"bad": "record"}
        # 50 good + 50 bad = 50% failure rate → should fail
        lines = []
        for i in range(50):
            lines.append(json.dumps(good_record))
            lines.append(json.dumps(bad_record))
        content = "\n".join(lines).encode("utf-8")
        validator = SchemaValidator("sales")
        result = validator.validate(content)
        assert result.is_valid is False

    def test_low_error_rate_passes_with_warning(self):
        """Less than 10% bad records should pass with warnings."""
        good_record = {
            "transaction_id": "TXN-001",
            "store_id": "STORE-A",
            "product_id": "SKU-123",
            "quantity": 2,
            "price": 9.99,
            "timestamp": "2025-04-13T10:00:00Z",
        }
        bad_record = {"bad": "record"}
        # 95 good + 5 bad = 5% failure rate → should pass with warnings
        lines = [json.dumps(good_record)] * 95 + [json.dumps(bad_record)] * 5
        content = "\n".join(lines).encode("utf-8")
        validator = SchemaValidator("sales")
        result = validator.validate(content)
        assert result.is_valid is True
        assert result.warnings  # should have warnings

    def test_inventory_schema(self):
        record = {
            "sku": "SKU-ABC",
            "store_id": "STORE-B",
            "quantity_on_hand": 150,
            "reorder_point": 50,
            "last_updated": "2025-04-13T08:00:00Z",
        }
        line = json.dumps(record).encode("utf-8")
        validator = SchemaValidator("inventory")
        result = validator.validate(line)
        assert result.is_valid is True

    def test_null_optional_field_warns_not_fails(self):
        record = {
            "transaction_id": "TXN-004",
            "store_id": "STORE-A",
            "product_id": "SKU-123",
            "quantity": 1,
            "price": 5.00,
            "timestamp": "2025-04-13T10:00:00Z",
            "customer_id": None,  # optional, null is OK
        }
        line = json.dumps(record).encode("utf-8")
        validator = SchemaValidator("sales")
        result = validator.validate(line)
        assert result.is_valid is True
        # null optional field should warn, not error
        assert any("null" in w.lower() for w in result.warnings)


# ── Router Tests ──────────────────────────────────────────────────────────────

class TestGlueJobRouter:

    def setup_method(self):
        os.environ.update({
            "GLUE_JOB_SALES": "etl-prod-sales-transform",
            "GLUE_JOB_INVENTORY": "etl-prod-inventory-transform",
            "GLUE_JOB_CLICKSTREAM": "etl-prod-clickstream-transform",
        })
        from router import GlueJobRouter
        self.router = GlueJobRouter()

    def test_routes_sales(self):
        assert self.router.get_job_name("sales") == "etl-prod-sales-transform"

    def test_routes_inventory(self):
        assert self.router.get_job_name("inventory") == "etl-prod-inventory-transform"

    def test_unknown_source_raises(self):
        with pytest.raises(ValueError, match="No Glue job registered"):
            self.router.get_job_name("unknown_source")

    def test_list_supported_sources(self):
        sources = self.router.list_supported_sources()
        assert "sales" in sources
        assert "inventory" in sources
