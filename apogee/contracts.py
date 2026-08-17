from __future__ import annotations

from pathlib import Path

import yaml

from .pipeline import ROOT, connect

TYPE_COMPATIBILITY = {
    "string": {"VARCHAR"},
    "enum": {"VARCHAR"},
    "timestamp": {"TIMESTAMP WITH TIME ZONE", "TIMESTAMP"},
    "float": {"DOUBLE", "FLOAT", "DECIMAL"},
    "integer": {"BIGINT", "INTEGER"},
    "boolean": {"BOOLEAN"},
    "date": {"DATE"},
}


def validate_contract(path: Path | None = None) -> list[dict]:
    path = path or ROOT / "contracts" / "llm_request_events.yaml"
    contract = yaml.safe_load(path.read_text(encoding="utf-8"))
    db = connect(read_only=True)
    try:
        actual = dict(
            db.execute(
                """
                SELECT column_name, data_type
                FROM information_schema.columns
                WHERE table_schema = 'bronze' AND table_name = 'llm_request_events'
                """
            ).fetchall()
        )
    finally:
        db.close()
    results = []
    for field, spec in contract["fields"].items():
        actual_type = actual.get(field)
        expected = spec["type"]
        compatible = actual_type in TYPE_COMPATIBILITY.get(expected, {expected.upper()})
        results.append(
            {
                "field": field,
                "expected": expected,
                "actual": actual_type,
                "passed": actual_type is not None and compatible,
            }
        )
    return results
