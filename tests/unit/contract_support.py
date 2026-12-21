"""Strict schema-contract checks for *written* tables (tests only).

``contracts.assert_columns_match`` deliberately ignores nullability because it
guards derived DataFrames before a MERGE. A table that has been written must
match its contract exactly, so these helpers also compare nullability and
report every difference, per column, in one loud assertion message.
"""

from __future__ import annotations

import json
from collections.abc import Iterable
from pathlib import Path
from typing import Any

from pyspark.sql.types import ArrayType, DataType, MapType, StructField, StructType

COLUMN_MAPPING_PREFIX = "delta.columnMapping."


def strip_metadata(data_type: DataType) -> DataType:
    """``data_type`` with all field metadata removed (recursively)."""
    if isinstance(data_type, StructType):
        return StructType(
            [StructField(f.name, strip_metadata(f.dataType), f.nullable) for f in data_type.fields]
        )
    if isinstance(data_type, ArrayType):
        return ArrayType(strip_metadata(data_type.elementType), data_type.containsNull)
    if isinstance(data_type, MapType):
        return MapType(
            strip_metadata(data_type.keyType),
            strip_metadata(data_type.valueType),
            data_type.valueContainsNull,
        )
    return data_type


def schema_drift(actual: StructType, expected: StructType) -> list[str]:
    """Every difference between ``actual`` and ``expected``: names, order, types, nullability.

    Field metadata (e.g. ``delta.columnMapping.*``) is ignored.
    """
    got = actual.fieldNames()
    want = expected.fieldNames()
    findings: list[str] = []
    for name in want:
        if name not in got:
            findings.append(f"missing column '{name}' (expected at position {want.index(name)})")
    for name in got:
        if name not in want:
            findings.append(f"unexpected column '{name}' at position {got.index(name)}")
    if set(got) == set(want) and got != want:
        for position, (g, w) in enumerate(zip(got, want, strict=True)):
            if g != w:
                findings.append(f"position {position}: column '{g}', contract has '{w}'")
    for name in (n for n in want if n in got):
        a, e = actual[name], expected[name]
        if strip_metadata(a.dataType) != strip_metadata(e.dataType):
            findings.append(
                f"column '{name}': type {a.dataType.simpleString()}"
                f" != contract {e.dataType.simpleString()}"
            )
        if a.nullable != e.nullable:
            findings.append(f"column '{name}': nullable={a.nullable} != contract {e.nullable}")
    return findings


def assert_schema_matches(actual: StructType, expected: StructType, *, what: str) -> None:
    """Fail with every drift finding if ``actual`` is not exactly ``expected``."""
    findings = schema_drift(actual, expected)
    if findings:
        raise AssertionError(
            f"{what} schema drifted from its contract:\n  - " + "\n  - ".join(findings)
        )


def delta_log_schema_json(commit_texts: Iterable[str]) -> dict[str, Any]:
    """The latest ``metaData.schemaString`` (parsed JSON) from ordered ``_delta_log`` commits."""
    latest: str | None = None
    for text in commit_texts:
        for line in text.splitlines():
            if line.strip():
                action = json.loads(line)
                if "metaData" in action:
                    latest = action["metaData"]["schemaString"]
    assert latest is not None, "no metaData action found in _delta_log"
    schema: dict[str, Any] = json.loads(latest)
    return schema


def delta_log_schema(commit_texts: Iterable[str]) -> StructType:
    """The table schema as *persisted* in ``_delta_log`` (independent of the Spark reader)."""
    return StructType.fromJson(delta_log_schema_json(commit_texts))


def local_commit_texts(table: str) -> list[str]:
    """Ordered JSON commit files of a local Delta table."""
    log = Path(table) / "_delta_log"
    return [p.read_text(encoding="utf-8") for p in sorted(log.glob("*.json"))]
