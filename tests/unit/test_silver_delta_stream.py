"""Local Delta streaming: Bronze Delta -> Silver MERGE + DLQ with availableNow.

Bronze tables are seeded directly (controlled ingested_at / partition / offset)
under ``tmp_path``; the real Silver streaming query runs against them.
"""

from __future__ import annotations

import json
import re
from datetime import timedelta
from pathlib import Path
from typing import Any

from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql.types import StringType, StructField, StructType

from telemetry_lakehouse.contracts import DLQ_SCHEMA, SILVER_SCHEMA
from telemetry_lakehouse.silver.merge import merge_silver

from .conftest import MALFORMED_JSON, V1_JSON, V2_JSON
from .silver_support import (
    BASE_EVENT,
    BASE_INGEST,
    DROP,
    BronzeRow,
    SilverPaths,
    append_bronze,
    dumps,
    iso_z,
    local_naive,
    run_silver,
    telemetry,
)

MISSING_FIELD_EXAMPLE = '{"schema_version":"1.0","latitude":41.74,"longitude":-70.59}'
BAD_GEO_EXAMPLE = (
    '{"schema_version":"1.0","event_id":"evt_bad_geo","device_id":"stn-0099",'
    '"device_type":"weather_station","event_timestamp":"2026-12-20T14:25:00Z",'
    '"latitude":142.5,"longitude":-70.59,"metrics":{"temperature_c":5.0}}'
)

# (payload, expected failure_reason or None for valid, expected stage)
MIXED_BATCH: list[tuple[str | None, str | None, str | None]] = [
    (V1_JSON, None, None),
    (V2_JSON, None, None),
    (MALFORMED_JSON, "INVALID_JSON", "silver_parse"),
    (None, "NULL_PAYLOAD", "silver_parse"),
    (BAD_GEO_EXAMPLE, "INVALID_WGS84_LAT", "geo_validation"),
    (dumps(telemetry(event_id="evt_lon", longitude=-200.0)), "INVALID_WGS84_LON", "geo_validation"),
    (MISSING_FIELD_EXAMPLE, "MISSING_REQUIRED_FIELD", "contract_validation"),
    (dumps(telemetry(device_id=DROP)), "MISSING_REQUIRED_FIELD", "contract_validation"),
    (dumps(telemetry(event_timestamp=DROP)), "MISSING_REQUIRED_FIELD", "contract_validation"),
    (
        dumps(telemetry(device_id=DROP, event_timestamp=DROP)),
        "MISSING_REQUIRED_FIELD",
        "contract_validation",
    ),
]


def _seed_mixed(spark: SparkSession, paths: SilverPaths) -> None:
    rows = [BronzeRow(payload, offset=i) for i, (payload, _, _) in enumerate(MIXED_BATCH)]
    append_bronze(spark, paths.bronze, rows)


def _snapshot(spark: SparkSession, path: str, drop: str) -> list[tuple[Any, ...]]:
    """Sorted table contents without the wall-clock column ``drop``."""
    frame = spark.read.format("delta").load(path).drop(drop)
    return sorted((tuple(r) for r in frame.collect()), key=repr)  # repr: rows may hold None


def _version(spark: SparkSession, path: str) -> int:
    version: int = DeltaTable.forPath(spark, path).history(1).collect()[0].version
    return version


# ---------------------------------------------------------------------------
# Validation / DLQ
# ---------------------------------------------------------------------------


def test_mixed_batch_routes_every_row_without_loss(spark: SparkSession, tmp_path: Path) -> None:
    paths = SilverPaths.under(tmp_path)
    _seed_mixed(spark, paths)
    run_silver(spark, paths)  # asserts termination and exception() is None

    silver = spark.read.format("delta").load(paths.silver)
    dlq = spark.read.format("delta").load(paths.dlq)
    assert silver.schema == SILVER_SCHEMA
    assert dlq.schema == DLQ_SCHEMA

    expected_valid = [i for i, (_, reason, _) in enumerate(MIXED_BATCH) if reason is None]
    expected_dlq = {
        i: (payload, reason, stage)
        for i, (payload, reason, stage) in enumerate(MIXED_BATCH)
        if reason is not None
    }

    # Zero silent data loss: valid + quarantined == rows sent.
    assert silver.count() + dlq.count() == len(MIXED_BATCH)
    assert sorted(r.kafka_offset for r in silver.collect()) == expected_valid

    dlq_rows = {r.kafka_offset: r for r in dlq.collect()}
    assert set(dlq_rows) == set(expected_dlq)
    for offset, (payload, reason, stage) in expected_dlq.items():
        row = dlq_rows[offset]
        assert row.failure_reason == reason, f"offset {offset}"
        assert row.failure_stage == stage, f"offset {offset}"
        assert row.raw_payload == payload, "raw payload must be byte-identical (tombstone NULL)"
        assert row.ingested_at == local_naive(BASE_INGEST)
        assert row.quarantined_at is not None


def test_v1_and_v2_write_cleanly_into_silver(spark: SparkSession, tmp_path: Path) -> None:
    paths = SilverPaths.under(tmp_path)
    append_bronze(
        spark, paths.bronze, [BronzeRow(V1_JSON, offset=0), BronzeRow(V2_JSON, offset=1)]
    )
    run_silver(spark, paths)

    rows = {r.schema_version: r for r in spark.read.format("delta").load(paths.silver).collect()}
    assert set(rows) == {"1.0", "2.0"}
    assert rows["1.0"].extra_metrics is None
    assert json.loads(rows["2.0"].extra_metrics) == {
        "firmware_version": "2.4.1",
        "metrics.precipitation_mm": "0.2",
    }
    assert rows["2.0"].ingested_at == local_naive(BASE_INGEST)
    assert all(r.processed_at is not None for r in rows.values())


# ---------------------------------------------------------------------------
# Idempotency
# ---------------------------------------------------------------------------


def test_reprocessing_same_batch_is_idempotent(spark: SparkSession, tmp_path: Path) -> None:
    paths = SilverPaths.under(tmp_path)
    _seed_mixed(spark, paths)
    run_silver(spark, paths)
    silver_before = _snapshot(spark, paths.silver, "processed_at")
    dlq_before = _snapshot(spark, paths.dlq, "quarantined_at")
    versions = (_version(spark, paths.silver), _version(spark, paths.dlq))

    # Same checkpoint, no new Bronze data: nothing is processed or committed.
    run_silver(spark, paths)
    assert (_version(spark, paths.silver), _version(spark, paths.dlq)) == versions

    # Fresh checkpoint = full replay of the same Bronze batch.
    run_silver(spark, paths, checkpoint=str(tmp_path / "checkpoints" / "replay"))
    assert _snapshot(spark, paths.silver, "processed_at") == silver_before
    assert _snapshot(spark, paths.dlq, "quarantined_at") == dlq_before


# ---------------------------------------------------------------------------
# Late, duplicate and out-of-order reconciliation
# ---------------------------------------------------------------------------


def _event(event_id: str, offset_hours: float, battery: float) -> str:
    return dumps(
        telemetry(
            event_id=event_id,
            event_timestamp=iso_z(BASE_EVENT + timedelta(hours=offset_hours)),
            battery_pct=battery,
        )
    )


def test_late_duplicate_and_out_of_order_events_reconcile(
    spark: SparkSession, tmp_path: Path
) -> None:
    paths = SilverPaths.under(tmp_path)
    t0 = BASE_INGEST

    # Batch 1: A (twice in the same batch), B.
    append_bronze(
        spark,
        paths.bronze,
        [
            BronzeRow(_event("A", 0, 10.0), offset=0, ingested_at=t0),
            BronzeRow(_event("A", 0, 10.5), offset=1, ingested_at=t0),  # same batch, wins
            BronzeRow(_event("B", -0.5, 20.0), offset=2, ingested_at=t0),
        ],
    )
    run_silver(spark, paths)

    # Batch 2, ingested 30h later:
    # - C is new and >24h past its event time: must be inserted, not dropped;
    # - A re-arrives with a newer ingested_at: must update A.
    t30 = t0 + timedelta(hours=30)
    append_bronze(
        spark,
        paths.bronze,
        [
            BronzeRow(_event("C", -5, 30.0), offset=3, ingested_at=t30),
            BronzeRow(_event("A", 0, 11.0), offset=4, ingested_at=t30),
        ],
    )
    run_silver(spark, paths)

    # Batch 3: a stale copy of B (older ingested_at) must not overwrite it;
    # D is out of order (earliest event time so far).
    stale = t0 - timedelta(hours=1)
    append_bronze(
        spark,
        paths.bronze,
        [
            BronzeRow(_event("B", -0.5, 99.0), offset=5, ingested_at=stale),
            BronzeRow(_event("D", -48, 40.0), offset=6, ingested_at=t30),
        ],
    )
    run_silver(spark, paths)

    silver = spark.read.format("delta").load(paths.silver)
    rows = {r.event_id: r for r in silver.collect()}
    assert silver.count() == 4, "no duplicate rows"
    assert silver.select("device_id", "event_timestamp").distinct().count() == 4
    assert set(rows) == {"A", "B", "C", "D"}
    assert (rows["A"].battery_pct, rows["A"].kafka_offset) == (11.0, 4)
    assert rows["A"].ingested_at == local_naive(t30)
    assert (rows["B"].battery_pct, rows["B"].kafka_offset) == (20.0, 2), "stale overwrite"
    assert rows["C"].battery_pct == 30.0
    assert rows["D"].battery_pct == 40.0
    assert spark.read.format("delta").load(paths.dlq).count() == 0


# ---------------------------------------------------------------------------
# Transaction log
# ---------------------------------------------------------------------------


def test_delta_log_shows_merge_not_overwrite(spark: SparkSession, tmp_path: Path) -> None:
    paths = SilverPaths.under(tmp_path)
    _seed_mixed(spark, paths)
    run_silver(spark, paths)
    append_bronze(spark, paths.bronze, [BronzeRow(_event("late", -30, 1.0), offset=100)])
    run_silver(spark, paths)

    # Silver records a Change Data Feed for Gold.
    silver_detail = DeltaTable.forPath(spark, paths.silver).detail().collect()[0]
    assert silver_detail.properties.get("delta.enableChangeDataFeed") == "true"

    for path in (paths.silver, paths.dlq):
        assert (Path(path) / "_delta_log" / "00000000000000000000.json").is_file()
        history = DeltaTable.forPath(spark, path).history().collect()
        operations = {h.operation for h in history}
        assert "MERGE" in operations, path
        assert operations <= {"CREATE TABLE", "MERGE"}, f"{path}: {operations}"
        assert not any(h.operationParameters.get("mode") == "Overwrite" for h in history)

    merges = [
        h
        for h in DeltaTable.forPath(spark, paths.silver).history().collect()
        if h.operation == "MERGE"
    ]
    for merge in merges:
        predicate = merge.operationParameters["predicate"]
        # Logged with resolved attribute ids, e.g.
        # (device_id#1 = device_id#2) AND (event_timestamp#3 = event_timestamp#4)
        #   AND ((event_timestamp#3 >= <ts>) AND (event_timestamp#3 <= <ts>))
        assert re.search(r"event_timestamp#\d+ >= \d{4}-\d{2}-\d{2} ", predicate), predicate
        assert re.search(r"event_timestamp#\d+ <= \d{4}-\d{2}-\d{2} ", predicate), predicate


# ---------------------------------------------------------------------------
# Schema evolution (Silver only)
# ---------------------------------------------------------------------------


def test_silver_merge_evolves_schema_without_rewriting_files(
    spark: SparkSession, tmp_path: Path
) -> None:
    paths = SilverPaths.under(tmp_path)
    append_bronze(spark, paths.bronze, [BronzeRow(V1_JSON, offset=0)])
    run_silver(spark, paths)
    files_before = set(spark.read.format("delta").load(paths.silver).inputFiles())
    assert files_before

    # A future code-first column, nullable, on a brand-new key.
    evolved_schema = StructType(
        [*SILVER_SCHEMA.fields, StructField("firmware_version", StringType(), nullable=True)]
    )
    new_row = (
        "3.0", "evt_future", "stn-future-0001", "weather_station", BASE_EVENT,
        10.0, 20.0, None, None, None, None, None, None,
        "telemetry.raw", 0, 999, BASE_INGEST, BASE_INGEST, None, "3.0.0",
    )  # fmt: skip
    merge_silver(spark.createDataFrame([new_row], evolved_schema), paths.silver)

    table = spark.read.format("delta").load(paths.silver)
    assert table.columns == [*SILVER_SCHEMA.fieldNames(), "firmware_version"]
    values = {r.event_id: r.firmware_version for r in table.collect()}
    assert values == {"evt_01JFZ9X8M2K3P4Q5R6S7T8U9V0": None, "evt_future": "3.0.0"}
    assert files_before <= set(table.inputFiles()), "existing Parquet files were rewritten"
    # Evolution was scoped to the statement; session auto-merge is still off.
    assert spark.conf.get("spark.databricks.delta.schema.autoMerge.enabled") == "false"


# ---------------------------------------------------------------------------
# Backpressure
# ---------------------------------------------------------------------------


def test_max_files_per_trigger_bounds_micro_batches(spark: SparkSession, tmp_path: Path) -> None:
    paths = SilverPaths.under(tmp_path)
    for i in range(3):
        append_bronze(spark, paths.bronze, [BronzeRow(_event(f"E{i}", -i, 50.0), offset=i)])

    query = run_silver(spark, paths, max_files_per_trigger=1)
    batches = [p for p in query.recentProgress if p["numInputRows"] > 0]
    assert len(batches) == 3
    assert all(p["numInputRows"] == 1 for p in batches)
    assert spark.read.format("delta").load(paths.silver).count() == 3
