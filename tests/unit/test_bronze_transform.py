"""Bronze transform: strict schema, raw-payload purity, no Python UDFs."""

from __future__ import annotations

import ast
from collections.abc import Callable
from pathlib import Path

from pyspark.sql import DataFrame

import telemetry_lakehouse.bronze as bronze_pkg
from telemetry_lakehouse.bronze.ingest import transform_to_bronze
from telemetry_lakehouse.bronze.schema import BRONZE_SCHEMA

KafkaDfFactory = Callable[..., DataFrame]

PYTHON_UDF_PLAN_MARKERS = ("PythonUDF", "BatchEvalPython", "ArrowEvalPython", "PythonEvalType")


def _mixed_batch(
    kafka_df: KafkaDfFactory, payloads: dict[str, str]
) -> tuple[DataFrame, list[bytes | None]]:
    values: list[bytes | None] = [
        payloads["v1"].encode("utf-8"),
        payloads["v2"].encode("utf-8"),
        payloads["malformed"].encode("utf-8"),
        payloads["utf8"].encode("utf-8"),
        None,  # Kafka tombstone
    ]
    keys: list[bytes | None] = [b"stn-bourne-0042", b"stn-bourne-0042", b"stn-001", None, b"stn-x"]
    return kafka_df(list(zip(keys, values, strict=True))), values


def test_output_schema_matches_bronze_schema_verbatim(
    kafka_df: KafkaDfFactory, payloads: dict[str, str]
) -> None:
    source, _ = _mixed_batch(kafka_df, payloads)
    bronze = transform_to_bronze(source)

    # StructType equality covers names, order, types, nullability and metadata.
    assert bronze.schema == BRONZE_SCHEMA
    assert [f.name for f in bronze.schema.fields] == [f.name for f in BRONZE_SCHEMA.fields]


def test_raw_payload_is_byte_for_byte_and_nothing_dropped(
    kafka_df: KafkaDfFactory, payloads: dict[str, str]
) -> None:
    source, values = _mixed_batch(kafka_df, payloads)
    rows = transform_to_bronze(source).orderBy("kafka_offset").collect()

    assert len(rows) == len(values) == source.count()
    for row, original in zip(rows, values, strict=True):
        if original is None:
            assert row.raw_payload is None, "tombstone must stay a true null"
        else:
            assert row.raw_payload is not None
            assert row.raw_payload.encode("utf-8") == original


def test_kafka_metadata_and_ingested_at(
    kafka_df: KafkaDfFactory, payloads: dict[str, str]
) -> None:
    source, _ = _mixed_batch(kafka_df, payloads)
    rows = transform_to_bronze(source).orderBy("kafka_offset").collect()

    assert [r.kafka_offset for r in rows] == list(range(len(rows)))
    assert {r.kafka_topic for r in rows} == {"telemetry.raw"}
    assert {r.kafka_partition for r in rows} == {0}
    assert rows[0].kafka_key == "stn-bourne-0042"
    assert rows[3].kafka_key is None
    assert all(r.kafka_timestamp is not None for r in rows)
    assert all(r.ingested_at is not None for r in rows)


def test_no_python_udfs_in_logical_or_physical_plan(
    kafka_df: KafkaDfFactory, payloads: dict[str, str]
) -> None:
    source, _ = _mixed_batch(kafka_df, payloads)
    bronze = transform_to_bronze(source)
    qe = bronze._jdf.queryExecution()
    plans = "\n".join(
        [qe.analyzed().toString(), qe.optimizedPlan().toString(), qe.executedPlan().toString()]
    )
    for marker in PYTHON_UDF_PLAN_MARKERS:
        assert marker not in plans, f"Python UDF marker {marker!r} found in plan"


def test_bronze_source_registers_no_python_udfs() -> None:
    banned_names = {"udf", "pandas_udf", "udtf"}
    for path in sorted(Path(bronze_pkg.__file__).parent.glob("*.py")):
        tree = ast.parse(path.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom):
                imported = {alias.name for alias in node.names}
                assert not imported & banned_names, f"{path.name} imports {imported & banned_names}"
            if isinstance(node, ast.Attribute):
                assert node.attr not in banned_names, f"{path.name} uses .{node.attr}"
                assert node.attr != "register" or not (
                    isinstance(node.value, ast.Attribute) and node.value.attr == "udf"
                ), f"{path.name} registers a UDF"
