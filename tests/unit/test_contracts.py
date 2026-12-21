"""Shared contracts: every schema pinned to its spec, cross-layer lineage, payload models.

Each ``SPEC_*`` below is the reviewed specification of a contract in
``contracts/schemas.py``; any drift in a column's name, position, type or
nullability fails here. ``test_written_table_contracts.py`` checks that the
tables the pipelines actually write match the same contracts.
"""

from __future__ import annotations

import ast
import json
import re
import types
import typing
from collections.abc import Callable
from datetime import datetime
from pathlib import Path
from typing import Any

import pytest
from pydantic import BaseModel, ValidationError
from pyspark.sql.types import (
    BinaryType,
    DataType,
    DoubleType,
    IntegerType,
    LongType,
    NumericType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

import telemetry_lakehouse
from telemetry_lakehouse.contracts import (
    BRONZE_SCHEMA,
    DLQ_KEY,
    DLQ_SCHEMA,
    FAILURE_PRECEDENCE,
    FAILURE_STAGE_OF,
    GEOHASH_BASE32,
    GEOHASH_PRECISION,
    GOLD_CLUSTER_BY,
    GOLD_KEY,
    GOLD_METRIC_COLUMNS,
    GOLD_SCHEMA,
    GOLD_TABLE_PROPERTIES,
    GOLD_WINDOW_DURATION,
    KAFKA_SOURCE_SCHEMA,
    KNOWN_METRIC_KEYS,
    KNOWN_METRICS_SCHEMA,
    KNOWN_TELEMETRY_SCHEMA,
    KNOWN_TOP_LEVEL_KEYS,
    POSTGIS_COLUMNS,
    POSTGIS_KEY,
    POSTGIS_PAYLOAD_COLUMNS,
    POSTGIS_SINK_SCHEMA,
    POSTGIS_SRID,
    REQUIRED_STRING_FIELDS,
    SILVER_KEY,
    SILVER_SCHEMA,
    FailureReason,
    FailureStage,
    MetricsV1,
    MetricsV2,
    TelemetryV1,
    TelemetryV2,
    assert_columns_match,
)

from .conftest import V1_JSON, V2_JSON
from .contract_support import assert_schema_matches, schema_drift

SPEC_BRONZE_SCHEMA = StructType(
    [
        StructField("kafka_key", StringType(), nullable=True),
        StructField("raw_payload", StringType(), nullable=True),
        StructField("kafka_topic", StringType(), nullable=False),
        StructField("kafka_partition", IntegerType(), nullable=False),
        StructField("kafka_offset", LongType(), nullable=False),
        StructField("kafka_timestamp", TimestampType(), nullable=True),
        StructField("ingested_at", TimestampType(), nullable=False),
    ]
)

SPEC_KAFKA_SOURCE_SCHEMA = StructType(
    [
        StructField("key", BinaryType(), nullable=True),
        StructField("value", BinaryType(), nullable=True),
        StructField("topic", StringType(), nullable=True),
        StructField("partition", IntegerType(), nullable=True),
        StructField("offset", LongType(), nullable=True),
        StructField("timestamp", TimestampType(), nullable=True),
        StructField("timestampType", IntegerType(), nullable=True),
    ]
)

SPEC_KNOWN_METRICS_SCHEMA = StructType(
    [
        StructField("temperature_c", DoubleType(), nullable=True),
        StructField("humidity_pct", DoubleType(), nullable=True),
        StructField("pressure_hpa", DoubleType(), nullable=True),
        StructField("wind_speed_mps", DoubleType(), nullable=True),
    ]
)

SPEC_KNOWN_TELEMETRY_SCHEMA = StructType(
    [
        StructField("schema_version", StringType(), nullable=True),
        StructField("event_id", StringType(), nullable=True),
        StructField("device_id", StringType(), nullable=True),
        StructField("device_type", StringType(), nullable=True),
        StructField("event_timestamp", StringType(), nullable=True),
        StructField("latitude", DoubleType(), nullable=True),
        StructField("longitude", DoubleType(), nullable=True),
        StructField("battery_pct", DoubleType(), nullable=True),
        StructField("signal_rssi_dbm", IntegerType(), nullable=True),
        StructField("metrics", SPEC_KNOWN_METRICS_SCHEMA, nullable=True),
    ]
)

SPEC_POSTGIS_SINK_SCHEMA = StructType(
    [
        StructField("device_id", StringType(), nullable=False),
        StructField("device_type", StringType(), nullable=False),
        StructField("event_id", StringType(), nullable=False),
        StructField("event_timestamp_us", LongType(), nullable=False),
        StructField("latitude", DoubleType(), nullable=False),
        StructField("longitude", DoubleType(), nullable=False),
        StructField("battery_pct", DoubleType(), nullable=True),
        StructField("signal_rssi_dbm", IntegerType(), nullable=True),
        StructField("temperature_c", DoubleType(), nullable=True),
        StructField("humidity_pct", DoubleType(), nullable=True),
        StructField("pressure_hpa", DoubleType(), nullable=True),
        StructField("wind_speed_mps", DoubleType(), nullable=True),
        StructField("extra_metrics", StringType(), nullable=True),
    ]
)

SPEC_SILVER_SCHEMA = StructType(
    [
        StructField("schema_version", StringType(), nullable=False),
        StructField("event_id", StringType(), nullable=False),
        StructField("device_id", StringType(), nullable=False),
        StructField("device_type", StringType(), nullable=False),
        StructField("event_timestamp", TimestampType(), nullable=False),
        StructField("latitude", DoubleType(), nullable=False),
        StructField("longitude", DoubleType(), nullable=False),
        StructField("battery_pct", DoubleType(), nullable=True),
        StructField("signal_rssi_dbm", IntegerType(), nullable=True),
        StructField("temperature_c", DoubleType(), nullable=True),
        StructField("humidity_pct", DoubleType(), nullable=True),
        StructField("pressure_hpa", DoubleType(), nullable=True),
        StructField("wind_speed_mps", DoubleType(), nullable=True),
        StructField("kafka_topic", StringType(), nullable=False),
        StructField("kafka_partition", IntegerType(), nullable=False),
        StructField("kafka_offset", LongType(), nullable=False),
        StructField("ingested_at", TimestampType(), nullable=False),
        StructField("processed_at", TimestampType(), nullable=False),
        StructField("extra_metrics", StringType(), nullable=True),
    ]
)

SPEC_DLQ_SCHEMA = StructType(
    [
        StructField("raw_payload", StringType(), nullable=True),
        StructField("kafka_topic", StringType(), nullable=False),
        StructField("kafka_partition", IntegerType(), nullable=False),
        StructField("kafka_offset", LongType(), nullable=False),
        StructField("failure_stage", StringType(), nullable=False),
        StructField("failure_reason", StringType(), nullable=False),
        StructField("ingested_at", TimestampType(), nullable=False),
        StructField("quarantined_at", TimestampType(), nullable=False),
    ]
)

SPEC_GOLD_SCHEMA = StructType(
    [
        StructField("device_type", StringType(), nullable=False),
        StructField("geohash_prefix", StringType(), nullable=False),
        StructField("window_start", TimestampType(), nullable=False),
        StructField("window_end", TimestampType(), nullable=False),
        StructField("event_count", LongType(), nullable=False),
        StructField("distinct_device_count", LongType(), nullable=False),
        StructField("avg_battery_pct", DoubleType(), nullable=True),
        StructField("min_battery_pct", DoubleType(), nullable=True),
        StructField("avg_signal_rssi_dbm", DoubleType(), nullable=True),
        StructField("avg_temperature_c", DoubleType(), nullable=True),
        StructField("min_temperature_c", DoubleType(), nullable=True),
        StructField("max_temperature_c", DoubleType(), nullable=True),
        StructField("avg_humidity_pct", DoubleType(), nullable=True),
        StructField("min_humidity_pct", DoubleType(), nullable=True),
        StructField("max_humidity_pct", DoubleType(), nullable=True),
        StructField("avg_pressure_hpa", DoubleType(), nullable=True),
        StructField("avg_wind_speed_mps", DoubleType(), nullable=True),
        StructField("max_wind_speed_mps", DoubleType(), nullable=True),
        StructField("max_event_timestamp", TimestampType(), nullable=False),
        StructField("updated_at", TimestampType(), nullable=False),
    ]
)

BAD_GEO_JSON = (
    '{"schema_version":"1.0","event_id":"evt_bad_geo","device_id":"stn-0099",'
    '"device_type":"weather_station","event_timestamp":"2026-12-20T14:25:00Z",'
    '"latitude":142.5,"longitude":-70.59,"metrics":{"temperature_c":5.0}}'
)


def test_schemas_are_imported_from_contracts() -> None:
    """Every schema import goes to ``telemetry_lakehouse.contracts``."""
    package_dir = Path(telemetry_lakehouse.__file__).parent
    tests_dir = Path(__file__).parents[1]
    schema_names = {
        "BRONZE_SCHEMA",
        "KAFKA_SOURCE_SCHEMA",
        "SILVER_SCHEMA",
        "DLQ_SCHEMA",
        "GOLD_SCHEMA",
        "POSTGIS_SINK_SCHEMA",
    }
    for path in [*package_dir.rglob("*.py"), *tests_dir.rglob("*.py")]:
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            if isinstance(node, ast.ImportFrom) and node.module:
                names = {alias.name for alias in node.names}
                if names & schema_names:
                    assert node.module.startswith("telemetry_lakehouse.contracts"), (
                        f"{path.name} imports schemas from {node.module}"
                    )


CONTRACTS: dict[str, tuple[StructType, StructType]] = {
    "BRONZE_SCHEMA": (BRONZE_SCHEMA, SPEC_BRONZE_SCHEMA),
    "KAFKA_SOURCE_SCHEMA": (KAFKA_SOURCE_SCHEMA, SPEC_KAFKA_SOURCE_SCHEMA),
    "KNOWN_TELEMETRY_SCHEMA": (KNOWN_TELEMETRY_SCHEMA, SPEC_KNOWN_TELEMETRY_SCHEMA),
    "KNOWN_METRICS_SCHEMA": (KNOWN_METRICS_SCHEMA, SPEC_KNOWN_METRICS_SCHEMA),
    "SILVER_SCHEMA": (SILVER_SCHEMA, SPEC_SILVER_SCHEMA),
    "DLQ_SCHEMA": (DLQ_SCHEMA, SPEC_DLQ_SCHEMA),
    "GOLD_SCHEMA": (GOLD_SCHEMA, SPEC_GOLD_SCHEMA),
    "POSTGIS_SINK_SCHEMA": (POSTGIS_SINK_SCHEMA, SPEC_POSTGIS_SINK_SCHEMA),
}


@pytest.mark.parametrize("name", sorted(CONTRACTS))
def test_every_schema_matches_spec(name: str) -> None:
    """Names, order, types and nullability of every contract schema are pinned."""
    contract, spec = CONTRACTS[name]
    assert_schema_matches(contract, spec, what=name)
    assert contract == spec  # also field metadata (none is expected)


def test_silver_and_dlq_schemas_match_spec() -> None:
    assert SILVER_SCHEMA == SPEC_SILVER_SCHEMA
    assert DLQ_SCHEMA == SPEC_DLQ_SCHEMA


def test_merge_keys_are_pinned_and_not_null() -> None:
    assert SILVER_KEY == ("device_id", "event_timestamp")
    assert DLQ_KEY == ("kafka_topic", "kafka_partition", "kafka_offset")
    for schema, keys in ((SILVER_SCHEMA, SILVER_KEY), (DLQ_SCHEMA, DLQ_KEY), (GOLD_SCHEMA, GOLD_KEY)):
        for key in keys:
            assert not schema[key].nullable, key


# ---------------------------------------------------------------------------
# Drift detection: the contract checks fail loudly and name the column
# ---------------------------------------------------------------------------

Mutation = Callable[[list[StructField]], tuple[list[StructField], str]]


def _other_type(data_type: DataType) -> DataType:
    return LongType() if isinstance(data_type, StringType) else StringType()


def _rename(fields: list[StructField]) -> tuple[list[StructField], str]:
    f = fields[1]
    return [*fields[:1], StructField(f"{f.name}_v2", f.dataType, f.nullable), *fields[2:]], f.name


def _swap(fields: list[StructField]) -> tuple[list[StructField], str]:
    return [fields[1], fields[0], *fields[2:]], fields[1].name


def _retype(fields: list[StructField]) -> tuple[list[StructField], str]:
    f = fields[-1]
    return [*fields[:-1], StructField(f.name, _other_type(f.dataType), f.nullable)], f.name


def _flip_nullability(fields: list[StructField]) -> tuple[list[StructField], str]:
    f = fields[0]
    return [StructField(f.name, f.dataType, not f.nullable), *fields[1:]], f.name


def _drop(fields: list[StructField]) -> tuple[list[StructField], str]:
    return fields[:-1], fields[-1].name


def _add(fields: list[StructField]) -> tuple[list[StructField], str]:
    return [*fields, StructField("unexpected_col", StringType(), True)], "unexpected_col"


MUTATIONS: dict[str, Mutation] = {
    "rename": _rename,
    "swap": _swap,
    "retype": _retype,
    "flip_nullability": _flip_nullability,
    "drop": _drop,
    "add": _add,
}


@pytest.mark.parametrize("mutation", sorted(MUTATIONS))
@pytest.mark.parametrize("name", sorted(CONTRACTS))
def test_schema_drift_fails_loudly_and_names_the_column(name: str, mutation: str) -> None:
    contract, _ = CONTRACTS[name]
    drifted, column = MUTATIONS[mutation](list(contract.fields))
    findings = schema_drift(StructType(drifted), contract)
    assert findings, f"{mutation} of {name} was not detected"
    assert any(f"'{column}'" in finding for finding in findings), findings
    with pytest.raises(AssertionError, match=re.escape(f"'{column}'")):
        assert_schema_matches(StructType(drifted), contract, what=name)


def test_schema_drift_ignores_column_mapping_metadata() -> None:
    mapped = StructType(
        [
            StructField(f.name, f.dataType, f.nullable, {"delta.columnMapping.id": i + 1})
            for i, f in enumerate(GOLD_SCHEMA.fields)
        ]
    )
    assert schema_drift(mapped, GOLD_SCHEMA) == []


# ---------------------------------------------------------------------------
# Cross-layer lineage: Bronze -> Silver / DLQ -> Gold
# ---------------------------------------------------------------------------


def test_kafka_lineage_types_carry_through_bronze_silver_dlq() -> None:
    lineage = ("kafka_topic", "kafka_partition", "kafka_offset", "ingested_at")
    for column in lineage:
        bronze = BRONZE_SCHEMA[column]
        for layer in (SILVER_SCHEMA, DLQ_SCHEMA):
            assert layer[column].dataType == bronze.dataType, column
            assert layer[column].nullable == bronze.nullable, column
    assert DLQ_SCHEMA["raw_payload"].dataType == BRONZE_SCHEMA["raw_payload"].dataType
    assert DLQ_SCHEMA["raw_payload"].nullable  # tombstones are quarantined with a NULL payload
    # Bronze types come straight from the Kafka source (key/value decoded to strings).
    assert BRONZE_SCHEMA["kafka_partition"].dataType == KAFKA_SOURCE_SCHEMA["partition"].dataType
    assert BRONZE_SCHEMA["kafka_offset"].dataType == KAFKA_SOURCE_SCHEMA["offset"].dataType
    assert BRONZE_SCHEMA["kafka_timestamp"].dataType == KAFKA_SOURCE_SCHEMA["timestamp"].dataType


def test_silver_core_columns_are_the_flattened_known_payload() -> None:
    top_level = [f for f in KNOWN_TELEMETRY_SCHEMA.fields if f.name != "metrics"]
    flattened = [*top_level, *KNOWN_METRICS_SCHEMA.fields]
    core = SILVER_SCHEMA.fields[: len(flattened)]
    assert [f.name for f in core] == [f.name for f in flattened]
    for silver, known in zip(core, flattened, strict=True):
        expected = TimestampType() if known.name == "event_timestamp" else known.dataType
        assert silver.dataType == expected, silver.name


def test_gold_columns_derive_from_silver_columns() -> None:
    assert GOLD_SCHEMA["device_type"].dataType == SILVER_SCHEMA["device_type"].dataType
    # geohash_prefix and the window are derived from NOT NULL Silver columns.
    for column in ("device_type", "latitude", "longitude", "event_timestamp"):
        assert not SILVER_SCHEMA[column].nullable, column
    for field in GOLD_SCHEMA.fields:
        match = re.fullmatch(r"(avg|min|max)_(.+)", field.name)
        if match is None:
            continue
        source = SILVER_SCHEMA[match.group(2)]
        if isinstance(field.dataType, DoubleType):
            assert isinstance(source.dataType, NumericType), field.name
            assert field.nullable == source.nullable, field.name  # NULL only if all inputs are
        else:
            assert field.dataType == source.dataType, field.name


# ---------------------------------------------------------------------------
# Pydantic payload models (TelemetryV1 / TelemetryV2) <-> Spark contracts
# ---------------------------------------------------------------------------


def _without_none(annotation: Any) -> Any:
    if typing.get_origin(annotation) in (typing.Union, types.UnionType):
        args = [a for a in typing.get_args(annotation) if a is not type(None)]
        assert len(args) == 1, annotation
        return args[0]
    return annotation


def _payload_spark_type(annotation: Any, *, timestamp: DataType) -> DataType:
    """Spark type a payload model field is parsed into (``timestamp`` for ``datetime``)."""
    py_type = _without_none(annotation)
    if isinstance(py_type, type) and issubclass(py_type, BaseModel):
        return _known_struct(py_type, KNOWN_METRIC_KEYS, timestamp=timestamp)
    mapping: dict[Any, DataType] = {
        str: StringType(),
        float: DoubleType(),
        int: IntegerType(),
        datetime: timestamp,
    }
    return mapping[py_type]


def _known_struct(
    model: type[BaseModel], known: tuple[str, ...], *, timestamp: DataType
) -> StructType:
    """The Spark struct a payload model's *known* fields parse into (all nullable).

    Fields outside ``known`` (the v2 extras) are what Silver carries in ``extra_metrics``.
    """
    return StructType(
        [
            StructField(name, _payload_spark_type(info.annotation, timestamp=timestamp), True)
            for name, info in model.model_fields.items()
            if name in known
        ]
    )


@pytest.mark.parametrize("model", [TelemetryV1, TelemetryV2], ids=["v1", "v2"])
def test_payload_model_types_match_known_spark_schema(model: type[BaseModel]) -> None:
    parsed = _known_struct(model, KNOWN_TOP_LEVEL_KEYS, timestamp=StringType())
    assert_schema_matches(parsed, KNOWN_TELEMETRY_SCHEMA, what=f"{model.__name__} payload")
    assert parsed == KNOWN_TELEMETRY_SCHEMA


@pytest.mark.parametrize("model", [TelemetryV1, TelemetryV2], ids=["v1", "v2"])
def test_payload_model_required_fields_are_silver_not_null(model: type[BaseModel]) -> None:
    fields = model.model_fields
    required = {name for name, info in fields.items() if info.is_required()}
    assert required == {*REQUIRED_STRING_FIELDS, "latitude", "longitude"}
    for name in KNOWN_TOP_LEVEL_KEYS:
        if name == "metrics":
            continue
        silver = SILVER_SCHEMA[name]
        assert silver.nullable == (name not in required), name
        assert silver.dataType == _payload_spark_type(
            fields[name].annotation, timestamp=TimestampType()
        ), name
    metrics_model = _without_none(fields["metrics"].annotation)
    for name in KNOWN_METRIC_KEYS:
        silver = SILVER_SCHEMA[name]
        assert silver.nullable, name
        assert silver.dataType == _payload_spark_type(
            metrics_model.model_fields[name].annotation, timestamp=TimestampType()
        ), name


def test_v2_model_is_v1_plus_only_the_extras() -> None:
    assert set(TelemetryV1.model_fields) <= set(TelemetryV2.model_fields)
    assert set(MetricsV1.model_fields) <= set(MetricsV2.model_fields)
    for name, info in TelemetryV1.model_fields.items():
        if name in {"schema_version", "metrics"}:
            continue  # pattern / nested model intentionally specialized in v2
        v2 = TelemetryV2.model_fields[name]
        assert v2.annotation == info.annotation, name
        assert v2.is_required() == info.is_required(), name
    assert not TelemetryV2.model_fields["firmware_version"].is_required()
    assert not MetricsV2.model_fields["precipitation_mm"].is_required()


def test_schema_version_patterns_separate_v1_and_v2() -> None:
    v1: dict[str, Any] = json.loads(V1_JSON)
    v2: dict[str, Any] = json.loads(V2_JSON)
    assert TelemetryV1.model_validate({**v1, "schema_version": "1.7"}).schema_version == "1.7"
    with pytest.raises(ValidationError):
        TelemetryV1.model_validate({**v1, "schema_version": "2.0"})
    with pytest.raises(ValidationError):
        TelemetryV2.model_validate({**v2, "schema_version": "1.0"})
    with pytest.raises(ValidationError):
        TelemetryV1.model_validate({k: v for k, v in v1.items() if k != "latitude"})


def test_gold_schema_and_layout_match_spec() -> None:
    assert GOLD_SCHEMA == SPEC_GOLD_SCHEMA
    names = GOLD_SCHEMA.fieldNames()
    assert GOLD_KEY == ("device_type", "geohash_prefix", "window_start", "window_end")
    assert set(GOLD_KEY) <= set(names)
    assert GOLD_CLUSTER_BY == ("device_type", "geohash_prefix")
    assert all(not GOLD_SCHEMA[c].nullable for c in (*GOLD_KEY, *GOLD_CLUSTER_BY))
    # Every column except the key and updated_at decides whether a window changed.
    assert set(GOLD_METRIC_COLUMNS) == set(names) - set(GOLD_KEY) - {"updated_at"}
    assert GOLD_TABLE_PROPERTIES["delta.columnMapping.mode"] == "name"
    assert GOLD_TABLE_PROPERTIES["delta.enableIcebergCompatV2"] == "true"
    assert GOLD_TABLE_PROPERTIES["delta.enableDeletionVectors"] == "false"
    assert len(GEOHASH_BASE32) == 32 and len(set(GEOHASH_BASE32)) == 32
    assert not set("ailo") & set(GEOHASH_BASE32)
    assert GEOHASH_PRECISION == 5
    assert GOLD_WINDOW_DURATION == "1 hour"


def test_postgis_sink_schema_is_silver_projection() -> None:
    silver = {f.name: f for f in SILVER_SCHEMA.fields}
    for field in POSTGIS_SINK_SCHEMA.fields:
        if field.name == "event_timestamp_us":
            assert field.dataType == LongType() and not field.nullable
            continue
        assert field.dataType == silver[field.name].dataType, field.name
        assert field.nullable == silver[field.name].nullable, field.name
    assert POSTGIS_KEY == ("device_id",)
    assert POSTGIS_SRID == 4326
    assert POSTGIS_COLUMNS[:6] == (
        "device_id", "device_type", "event_id", "event_timestamp", "latitude", "longitude",
    )  # fmt: skip
    assert set(POSTGIS_PAYLOAD_COLUMNS) == set(POSTGIS_COLUMNS) - {"device_id", "event_timestamp"}


def test_assert_columns_match_ignores_nullability_only() -> None:
    relaxed = StructType([StructField(f.name, f.dataType, True) for f in SILVER_SCHEMA.fields])
    assert_columns_match(relaxed, SILVER_SCHEMA, what="relaxed")
    reordered = StructType(list(reversed(SILVER_SCHEMA.fields)))
    with pytest.raises(ValueError, match="reordered"):
        assert_columns_match(reordered, SILVER_SCHEMA, what="reordered")


def test_v1_and_v2_examples_validate_against_models() -> None:
    v1: dict[str, Any] = json.loads(V1_JSON)
    v2: dict[str, Any] = json.loads(V2_JSON)
    assert TelemetryV1.model_validate(v1).device_id == "stn-bourne-0042"
    parsed_v2 = TelemetryV2.model_validate(v2)
    assert parsed_v2.firmware_version == "2.4.1"
    assert parsed_v2.metrics is not None and parsed_v2.metrics.precipitation_mm == 0.2
    with pytest.raises(ValidationError):
        TelemetryV1.model_validate(v2)  # v1 forbids v2-only fields


def test_bad_geo_example_rejected_by_model() -> None:
    with pytest.raises(ValidationError):
        TelemetryV1.model_validate_json(BAD_GEO_JSON)


def test_models_agree_with_known_spark_schema() -> None:
    assert set(TelemetryV1.model_fields) == set(KNOWN_TOP_LEVEL_KEYS)
    assert set(MetricsV1.model_fields) == set(KNOWN_METRIC_KEYS)
    # v2-only fields are exactly what Silver carries in extra_metrics.
    assert set(TelemetryV2.model_fields) - set(KNOWN_TOP_LEVEL_KEYS) == {"firmware_version"}
    assert set(MetricsV2.model_fields) - set(KNOWN_METRIC_KEYS) == {"precipitation_mm"}


def test_failure_precedence_covers_every_reason() -> None:
    assert set(FAILURE_PRECEDENCE) == set(FailureReason)
    assert len(FAILURE_PRECEDENCE) == len(set(FAILURE_PRECEDENCE))
    assert set(FAILURE_STAGE_OF) == set(FailureReason)
    assert FAILURE_STAGE_OF[FailureReason.INVALID_JSON] is FailureStage.SILVER_PARSE
    assert FAILURE_STAGE_OF[FailureReason.INVALID_WGS84_LAT] is FailureStage.GEO_VALIDATION
