"""Silver parse/validate/project/dedup on in-memory Bronze frames (no streaming)."""

from __future__ import annotations

import ast
import json
from datetime import timedelta
from pathlib import Path

import pytest
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

import telemetry_lakehouse.contracts as contracts_pkg
import telemetry_lakehouse.silver as silver_pkg
from telemetry_lakehouse.contracts import (
    DLQ_SCHEMA,
    SILVER_SCHEMA,
    assert_columns_match,
)
from telemetry_lakehouse.silver.pipeline import apply_silver_sql_conf
from telemetry_lakehouse.silver.transform import (
    classify,
    dedup_latest,
    is_valid,
    parse_bronze,
    to_dlq,
    to_silver,
)

from .conftest import MALFORMED_JSON, V1_JSON, V2_JSON
from .silver_support import (
    BASE_INGEST,
    DROP,
    BronzeRow,
    bronze_df,
    dumps,
    future,
    local_naive,
    telemetry,
)

PYTHON_UDF_PLAN_MARKERS = ("PythonUDF", "BatchEvalPython", "ArrowEvalPython", "PythonEvalType")

MISSING_FIELD_EXAMPLE = '{"schema_version":"1.0","latitude":41.74,"longitude":-70.59}'
BAD_GEO_EXAMPLE = (
    '{"schema_version":"1.0","event_id":"evt_bad_geo","device_id":"stn-0099",'
    '"device_type":"weather_station","event_timestamp":"2026-12-20T14:25:00Z",'
    '"latitude":142.5,"longitude":-70.59,"metrics":{"temperature_c":5.0}}'
)


@pytest.fixture(autouse=True)
def _silver_conf(spark: SparkSession) -> None:
    apply_silver_sql_conf(spark)


def _classified(spark: SparkSession, payloads: list[str | None]) -> DataFrame:
    rows = [BronzeRow(payload=p, offset=i) for i, p in enumerate(payloads)]
    return classify(parse_bronze(bronze_df(spark, rows)))


def _outcome(spark: SparkSession, payload: str | None) -> tuple[str | None, str | None]:
    row = _classified(spark, [payload]).select("failure_reason", "failure_stage").first()
    assert row is not None
    return row.failure_reason, row.failure_stage


# ---------------------------------------------------------------------------
# Valid payloads -> Silver projection
# ---------------------------------------------------------------------------


def test_v1_projects_to_silver_with_null_extra_metrics(spark: SparkSession) -> None:
    classified = _classified(spark, [V1_JSON])
    silver = to_silver(classified.filter(is_valid()))
    assert_columns_match(silver.schema, SILVER_SCHEMA, what="silver")

    row = silver.withColumn(
        "ts", F.date_format("event_timestamp", "yyyy-MM-dd'T'HH:mm:ss.SSS")
    ).first()
    assert row is not None
    assert row.extra_metrics is None
    assert row.device_id == "stn-bourne-0042"
    assert row.ts == "2026-12-20T14:15:32.450"
    assert (row.latitude, row.longitude) == (41.7405, -70.5989)
    assert (row.battery_pct, row.signal_rssi_dbm) == (88.4, -74)
    assert (row.temperature_c, row.humidity_pct) == (4.2, 71.5)
    assert (row.pressure_hpa, row.wind_speed_mps) == (1016.8, 6.1)
    # ingested_at is carried forward unaltered from Bronze; processed_at is set now.
    assert row.ingested_at == local_naive(BASE_INGEST)
    assert row.processed_at is not None


def test_v2_extra_fields_land_in_extra_metrics(spark: SparkSession) -> None:
    silver = to_silver(_classified(spark, [V2_JSON]).filter(is_valid()))
    row = silver.first()
    assert row is not None
    assert json.loads(row.extra_metrics) == {
        "firmware_version": "2.4.1",
        "metrics.precipitation_mm": "0.2",
    }
    assert row.temperature_c == 4.0


def test_unknown_top_level_and_metric_keys_are_prefixed(spark: SparkSession) -> None:
    payload = telemetry(
        site={"zone": "A"},
        metrics={"temperature_c": 1.0, "uv_index": 3, "gust_mps": 9.5},
    )
    row = to_silver(_classified(spark, [dumps(payload)]).filter(is_valid())).first()
    assert row is not None
    assert json.loads(row.extra_metrics) == {
        "site": '{"zone":"A"}',
        "metrics.uv_index": "3",
        "metrics.gust_mps": "9.5",
    }


def test_one_output_row_per_input_row(spark: SparkSession) -> None:
    payloads: list[str | None] = [V1_JSON, V2_JSON, MALFORMED_JSON, None, BAD_GEO_EXAMPLE]
    classified = _classified(spark, payloads)
    assert classified.count() == len(payloads)
    valid = classified.filter(is_valid()).count()
    invalid = classified.filter(~is_valid()).count()
    assert valid + invalid == len(payloads)


# ---------------------------------------------------------------------------
# Failure codes
# ---------------------------------------------------------------------------

PARSE = "silver_parse"
CONTRACT = "contract_validation"
GEO = "geo_validation"

FAILURE_CASES: list[tuple[str, str | None, str, str]] = [
    ("tombstone", None, "NULL_PAYLOAD", PARSE),
    ("malformed_example", MALFORMED_JSON, "INVALID_JSON", PARSE),
    ("empty_string", "", "INVALID_JSON", PARSE),
    ("json_array", "[1, 2]", "INVALID_JSON", PARSE),
    ("json_scalar", "42", "INVALID_JSON", PARSE),
    ("json_null_literal", "null", "INVALID_JSON", PARSE),
    ("missing_field_example", MISSING_FIELD_EXAMPLE, "MISSING_REQUIRED_FIELD", CONTRACT),
    ("missing_schema_version", dumps(telemetry(schema_version=DROP)), "MISSING_REQUIRED_FIELD", CONTRACT),
    ("missing_event_id", dumps(telemetry(event_id=DROP)), "MISSING_REQUIRED_FIELD", CONTRACT),
    ("missing_device_id", dumps(telemetry(device_id=DROP)), "MISSING_REQUIRED_FIELD", CONTRACT),
    ("missing_device_type", dumps(telemetry(device_type=DROP)), "MISSING_REQUIRED_FIELD", CONTRACT),
    ("missing_event_timestamp", dumps(telemetry(event_timestamp=DROP)), "MISSING_REQUIRED_FIELD", CONTRACT),
    (
        "missing_device_id_and_event_timestamp",
        dumps(telemetry(device_id=DROP, event_timestamp=DROP)),
        "MISSING_REQUIRED_FIELD",
        CONTRACT,
    ),
    ("null_device_id", dumps(telemetry(device_id=None)), "MISSING_REQUIRED_FIELD", CONTRACT),
    ("blank_device_id", dumps(telemetry(device_id="   ")), "MISSING_REQUIRED_FIELD", CONTRACT),
    ("battery_not_number", dumps(telemetry(battery_pct="high")), "INVALID_FIELD_TYPE", CONTRACT),
    ("rssi_not_integer", dumps(telemetry(signal_rssi_dbm=-74.5)), "INVALID_FIELD_TYPE", CONTRACT),
    ("metrics_not_object", dumps(telemetry(metrics=5)), "INVALID_FIELD_TYPE", CONTRACT),
    (
        "metric_not_number",
        dumps(telemetry(metrics={"temperature_c": "warm"})),
        "INVALID_FIELD_TYPE",
        CONTRACT,
    ),
    ("bad_timestamp", dumps(telemetry(event_timestamp="yesterday")), "INVALID_TIMESTAMP", CONTRACT),
    (
        "future_timestamp",
        dumps(telemetry(event_timestamp=future(timedelta(hours=24, seconds=1)))),
        "FUTURE_EVENT_TIMESTAMP",
        CONTRACT,
    ),
    ("bad_geo_example", BAD_GEO_EXAMPLE, "INVALID_WGS84_LAT", GEO),
    ("lat_below_range", dumps(telemetry(latitude=-90.0001)), "INVALID_WGS84_LAT", GEO),
    ("lat_null", dumps(telemetry(latitude=None)), "INVALID_WGS84_LAT", GEO),
    ("lat_missing", dumps(telemetry(latitude=DROP)), "INVALID_WGS84_LAT", GEO),
    ("lat_quoted_string", dumps(telemetry(latitude="41.7")), "INVALID_WGS84_LAT", GEO),
    ("lat_nan", dumps(telemetry()).replace("41.7405", "NaN"), "INVALID_WGS84_LAT", GEO),
    ("lon_above_range", dumps(telemetry(longitude=180.5)), "INVALID_WGS84_LON", GEO),
    ("lon_below_range", dumps(telemetry(longitude=-181.0)), "INVALID_WGS84_LON", GEO),
    ("lon_null", dumps(telemetry(longitude=None)), "INVALID_WGS84_LON", GEO),
]


@pytest.mark.parametrize(
    ("payload", "reason", "stage"),
    [pytest.param(p, r, s, id=case_id) for case_id, p, r, s in FAILURE_CASES],
)
def test_failure_reason_and_stage(
    spark: SparkSession, payload: str | None, reason: str, stage: str
) -> None:
    assert _outcome(spark, payload) == (reason, stage)


@pytest.mark.parametrize(
    "payload",
    [
        pytest.param(dumps(telemetry(latitude=90.0, longitude=180.0)), id="max_bounds"),
        pytest.param(dumps(telemetry(latitude=-90.0, longitude=-180.0)), id="min_bounds"),
        pytest.param(dumps(telemetry(event_timestamp=future(timedelta(hours=24)))), id="skew_24h"),
        pytest.param(dumps(telemetry(event_timestamp=future(-timedelta(days=30)))), id="30d_late"),
        pytest.param(dumps(telemetry(battery_pct=None, metrics=None)), id="optional_nulls"),
        pytest.param(dumps(telemetry(event_timestamp="2026-12-20T14:25:00Z")), id="no_fraction"),
    ],
)
def test_boundary_payloads_are_valid(spark: SparkSession, payload: str) -> None:
    assert _outcome(spark, payload) == (None, None)


@pytest.mark.parametrize(
    ("payload", "reason"),
    [
        pytest.param(
            dumps(telemetry(device_id=DROP, latitude=142.5)),
            "MISSING_REQUIRED_FIELD",
            id="missing_beats_geo",
        ),
        pytest.param(
            dumps(telemetry(event_timestamp="bad", latitude=142.5)),
            "INVALID_TIMESTAMP",
            id="timestamp_beats_geo",
        ),
        pytest.param(
            dumps(telemetry(latitude=142.5, longitude=500.0)), "INVALID_WGS84_LAT", id="lat_beats_lon"
        ),
        pytest.param(
            dumps(telemetry(battery_pct="x", event_timestamp="bad")),
            "INVALID_FIELD_TYPE",
            id="type_beats_timestamp",
        ),
    ],
)
def test_single_primary_code_follows_precedence(
    spark: SparkSession, payload: str, reason: str
) -> None:
    assert _outcome(spark, payload)[0] == reason


def test_duplicate_json_keys_do_not_throw(spark: SparkSession) -> None:
    dup_device = dumps(telemetry()).replace(
        '"device_id": "stn-test-0001"', '"device_id": "first", "device_id": "stn-test-0001"'
    )
    classified = _classified(spark, ['{"a": 1, "a": 2}', dup_device])
    rows = classified.orderBy("kafka_offset").select("failure_reason", "_parsed.device_id").collect()
    assert rows[0].failure_reason == "MISSING_REQUIRED_FIELD"
    assert rows[1].failure_reason is None
    assert rows[1].device_id == "stn-test-0001"


def test_extra_metrics_key_collision_does_not_throw(spark: SparkSession) -> None:
    payload = telemetry(metrics={"precipitation_mm": 0.2})
    payload["metrics.precipitation_mm"] = "top-level"
    row = to_silver(_classified(spark, [dumps(payload)]).filter(is_valid())).first()
    assert row is not None
    assert json.loads(row.extra_metrics) == {"metrics.precipitation_mm": "0.2"}


def test_dlq_projection_keeps_raw_payload(spark: SparkSession) -> None:
    payloads: list[str | None] = [MALFORMED_JSON, None, BAD_GEO_EXAMPLE]
    dlq = to_dlq(_classified(spark, payloads).filter(~is_valid()))
    assert_columns_match(dlq.schema, DLQ_SCHEMA, what="dlq")
    rows = dlq.orderBy("kafka_offset").collect()
    assert [r.raw_payload for r in rows] == payloads
    assert all(r.quarantined_at is not None for r in rows)
    assert all(r.ingested_at == local_naive(BASE_INGEST) for r in rows)


# ---------------------------------------------------------------------------
# Intra-batch dedup
# ---------------------------------------------------------------------------


def test_dedup_latest_orders_by_ingested_partition_offset(spark: SparkSession) -> None:
    payload = dumps(telemetry())
    later = BASE_INGEST + timedelta(minutes=5)
    rows = [
        BronzeRow(payload, offset=50, partition=0, ingested_at=BASE_INGEST),
        BronzeRow(payload, offset=1, partition=0, ingested_at=later),
        BronzeRow(payload, offset=0, partition=1, ingested_at=later),
        BronzeRow(payload, offset=3, partition=1, ingested_at=later),
    ]
    silver = to_silver(classify(parse_bronze(bronze_df(spark, rows))).filter(is_valid()))
    kept = dedup_latest(silver).collect()
    assert len(kept) == 1
    assert (kept[0].kafka_partition, kept[0].kafka_offset) == (1, 3)


# ---------------------------------------------------------------------------
# No Python UDFs / SQL strings
# ---------------------------------------------------------------------------


def test_no_python_udfs_in_plans(spark: SparkSession) -> None:
    classified = _classified(spark, [V1_JSON, V2_JSON, MALFORMED_JSON, None])
    for frame in (
        dedup_latest(to_silver(classified.filter(is_valid()))),
        to_dlq(classified.filter(~is_valid())),
    ):
        qe = frame._jdf.queryExecution()
        plans = "\n".join(
            [qe.analyzed().toString(), qe.optimizedPlan().toString(), qe.executedPlan().toString()]
        )
        for marker in PYTHON_UDF_PLAN_MARKERS:
            assert marker not in plans, f"Python UDF marker {marker!r} found in plan"


def test_silver_and_contracts_source_use_no_udfs_or_sql_strings() -> None:
    banned = {"udf", "pandas_udf", "udtf", "expr", "selectExpr", "sql"}
    dirs = [Path(silver_pkg.__file__).parent, Path(contracts_pkg.__file__).parent]
    for path in sorted(p for d in dirs for p in d.glob("*.py")):
        tree = ast.parse(path.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom):
                imported = {alias.name for alias in node.names}
                assert not imported & banned, f"{path.name} imports {imported & banned}"
            if isinstance(node, ast.Attribute):
                assert node.attr not in banned, f"{path.name} uses .{node.attr}"
