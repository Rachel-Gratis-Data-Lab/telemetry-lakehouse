"""Shared contracts: schema extraction, Silver/DLQ schemas, payload models."""

from __future__ import annotations

import ast
import json
from pathlib import Path
from typing import Any

import pytest
from pydantic import ValidationError
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

import telemetry_lakehouse
from telemetry_lakehouse.contracts import (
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
    KNOWN_METRIC_KEYS,
    KNOWN_TOP_LEVEL_KEYS,
    POSTGIS_COLUMNS,
    POSTGIS_KEY,
    POSTGIS_PAYLOAD_COLUMNS,
    POSTGIS_SINK_SCHEMA,
    POSTGIS_SRID,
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


def test_silver_and_dlq_schemas_match_spec() -> None:
    assert SILVER_SCHEMA == SPEC_SILVER_SCHEMA
    assert DLQ_SCHEMA == SPEC_DLQ_SCHEMA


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
