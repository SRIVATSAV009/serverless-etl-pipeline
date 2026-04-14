"""
Schema Validator
Validates incoming files against expected schemas before routing to Glue.
Bad data is caught at the boundary — never enters the transformation layer.
"""

import json
import logging
from dataclasses import dataclass, field
from typing import Any

logger = logging.getLogger(__name__)

# Schema registry — define expected fields and types per source
# In production this would be loaded from S3 or AWS Glue Data Catalog
SCHEMA_REGISTRY: dict[str, dict] = {
    "sales": {
        "required_fields": ["transaction_id", "store_id", "product_id", "quantity", "price", "timestamp"],
        "field_types": {
            "transaction_id": str,
            "store_id": str,
            "product_id": str,
            "quantity": (int, float),
            "price": (int, float),
            "timestamp": str,
        },
        "format": "json_lines",  # one JSON object per line
    },
    "inventory": {
        "required_fields": ["sku", "store_id", "quantity_on_hand", "reorder_point", "last_updated"],
        "field_types": {
            "sku": str,
            "store_id": str,
            "quantity_on_hand": (int, float),
            "reorder_point": (int, float),
            "last_updated": str,
        },
        "format": "json_lines",
    },
    "clickstream": {
        "required_fields": ["session_id", "user_id", "event_type", "page_url", "timestamp"],
        "field_types": {
            "session_id": str,
            "user_id": str,
            "event_type": str,
            "page_url": str,
            "timestamp": str,
        },
        "format": "json_lines",
    },
}


@dataclass
class ValidationResult:
    is_valid: bool
    errors: list[str] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)
    records_checked: int = 0


class SchemaValidator:
    """
    Validates file content against the registered schema for a given source type.
    Only reads a sample of the file (passed in by Lambda) to avoid memory issues.
    """

    def __init__(self, source_type: str):
        if source_type not in SCHEMA_REGISTRY:
            raise ValueError(
                f"Unknown source type '{source_type}'. "
                f"Registered types: {list(SCHEMA_REGISTRY.keys())}"
            )
        self.source_type = source_type
        self.schema = SCHEMA_REGISTRY[source_type]

    def validate(self, raw_bytes: bytes) -> ValidationResult:
        """
        Validate a sample of file bytes against the expected schema.
        Raises ValidationError if the file is structurally invalid.
        Logs warnings for data quality issues that don't block processing.
        """
        result = ValidationResult(is_valid=True)

        try:
            content = raw_bytes.decode("utf-8", errors="replace")
        except Exception as e:
            result.is_valid = False
            result.errors.append(f"File is not valid UTF-8: {e}")
            return result

        if self.schema["format"] == "json_lines":
            return self._validate_json_lines(content)

        result.is_valid = False
        result.errors.append(f"Unknown format: {self.schema['format']}")
        return result

    def _validate_json_lines(self, content: str) -> ValidationResult:
        """
        Validate JSON Lines format — one JSON object per line.
        Checks first 100 records from the sample to balance speed vs coverage.
        """
        result = ValidationResult(is_valid=True)
        lines = [l.strip() for l in content.splitlines() if l.strip()]

        if not lines:
            result.is_valid = False
            result.errors.append("File appears to be empty")
            return result

        # Validate up to 100 lines from the sample
        lines_to_check = lines[:100]
        parse_failures = 0

        for i, line in enumerate(lines_to_check):
            line_result = self._validate_single_record(line, line_number=i + 1)
            result.errors.extend(line_result.errors)
            result.warnings.extend(line_result.warnings)
            result.records_checked += 1

            if line_result.errors:
                parse_failures += 1

        # Fail if more than 10% of sampled records have errors
        failure_rate = parse_failures / len(lines_to_check)
        if failure_rate > 0.10:
            result.is_valid = False
            result.errors.insert(
                0,
                f"High error rate in sample: {failure_rate:.0%} of records failed validation "
                f"({parse_failures}/{len(lines_to_check)})",
            )
        elif result.errors:
            # Some errors but below threshold — log as warnings, allow processing
            result.warnings.extend(result.errors)
            result.errors = []
            result.is_valid = True
            logger.warning(
                "File has minor validation issues but is within acceptable threshold",
                extra={"source_type": self.source_type, "failure_rate": failure_rate},
            )

        return result

    def _validate_single_record(self, line: str, line_number: int) -> ValidationResult:
        """Validate a single JSON record against the schema."""
        result = ValidationResult(is_valid=True)

        # Parse JSON
        try:
            record: dict[str, Any] = json.loads(line)
        except json.JSONDecodeError as e:
            result.is_valid = False
            result.errors.append(f"Line {line_number}: Invalid JSON — {e}")
            return result

        if not isinstance(record, dict):
            result.is_valid = False
            result.errors.append(f"Line {line_number}: Expected JSON object, got {type(record).__name__}")
            return result

        # Check required fields
        missing = [f for f in self.schema["required_fields"] if f not in record]
        if missing:
            result.errors.append(f"Line {line_number}: Missing required fields: {missing}")

        # Check field types for present fields
        for field_name, expected_type in self.schema["field_types"].items():
            if field_name not in record:
                continue
            value = record[field_name]
            if value is None:
                result.warnings.append(f"Line {line_number}: Null value for field '{field_name}'")
                continue
            if not isinstance(value, expected_type):
                result.errors.append(
                    f"Line {line_number}: Field '{field_name}' expected "
                    f"{expected_type} but got {type(value).__name__} (value: {repr(value)[:50]})"
                )

        if result.errors:
            result.is_valid = False

        return result
