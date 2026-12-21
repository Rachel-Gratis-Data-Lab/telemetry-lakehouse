"""Silver change feed -> latest point per device (local Spark, real Silver MERGE CDF)."""

from __future__ import annotations

from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from telemetry_lakehouse.contracts import POSTGIS_SINK_SCHEMA, assert_columns_match
from telemetry_lakehouse.gold.postgis.transform import latest_per_device
from telemetry_lakehouse.gold.postgis.writer import micros_to_utc

from .gold_support import H1, INGEST, Reading, seed_silver, silver_df

_UDF_MARKERS = ("PythonUDF", "BatchEvalPython", "ArrowEvalPython", "pythonUDF")


def _changes(spark: SparkSession, path: str) -> DataFrame:
    return (
        spark.read.format("delta")
        .option("readChangeFeed", "true")
        .option("startingVersion", 0)
        .load(path)
    )


def _by_device(frame: DataFrame) -> dict[str, Any]:
    rows = frame.collect()
    assert len(rows) == len({r.device_id for r in rows}), "more than one row per device"
    return {r.device_id: r for r in rows}


@pytest.fixture()
def silver_path(tmp_path: Path) -> str:
    return str(tmp_path / "silver")


def test_newest_reading_per_device_wins(spark: SparkSession, silver_path: str) -> None:
    seed_silver(
        spark,
        silver_path,
        [
            Reading("a-old", H1, device_id="dev-a", temperature_c=1.0),
            Reading("a-new", H1 + timedelta(minutes=30), device_id="dev-a", temperature_c=2.0),
            Reading("b-only", H1 + timedelta(minutes=5), device_id="dev-b", latitude=41.5265),
        ],
    )
    # A late, older reading for dev-a arrives in a later commit: it must not win.
    seed_silver(
        spark, silver_path, [Reading("a-late", H1 - timedelta(hours=3), device_id="dev-a")]
    )
    latest = _by_device(latest_per_device(_changes(spark, silver_path)))
    assert set(latest) == {"dev-a", "dev-b"}
    assert latest["dev-a"].event_id == "a-new"
    assert latest["dev-a"].temperature_c == 2.0
    assert micros_to_utc(latest["dev-a"].event_timestamp_us) == H1 + timedelta(minutes=30)
    assert (latest["dev-b"].latitude, latest["dev-b"].longitude) == (41.5265, -70.5989)


def test_update_preimage_is_never_chosen(spark: SparkSession, silver_path: str) -> None:
    original = Reading("evt-1", H1, device_id="dev-a", latitude=41.70, temperature_c=1.0)
    seed_silver(spark, silver_path, [original])
    # Same Silver key re-ingested later with a corrected position: an UPDATE.
    seed_silver(
        spark,
        silver_path,
        [original.but(latitude=41.75, temperature_c=9.0, ingested_at=INGEST + timedelta(hours=1))],
    )
    changes = _changes(spark, silver_path)
    kinds = {r._change_type for r in changes.select("_change_type").collect()}
    assert {"insert", "update_preimage", "update_postimage"} <= kinds

    latest = _by_device(latest_per_device(changes))["dev-a"]
    assert (latest.latitude, latest.temperature_c) == (41.75, 9.0)

    # Even a batch holding only the pre-image yields nothing for the device.
    preimage_only = changes.filter(F.col("_change_type") == "update_preimage")
    assert latest_per_device(preimage_only).count() == 0


def _cdf_rows(spark: SparkSession, rows: list[tuple[Reading, int, str]]) -> DataFrame:
    """In-memory CDF batch: (reading, commit version, change type) per row."""
    frames = [
        silver_df(spark, [reading])
        .withColumn("kafka_partition", F.lit(reading.offset % 2).cast("int"))
        .withColumn("_change_type", F.lit(change))
        .withColumn("_commit_version", F.lit(version).cast("long"))
        .withColumn("_commit_timestamp", F.current_timestamp())
        for reading, version, change in rows
    ]
    batch = frames[0]
    for frame in frames[1:]:
        batch = batch.unionByName(frame)
    return batch


def test_same_timestamp_ties_break_by_commit_then_ingestion(spark: SparkSession) -> None:
    base = Reading("evt-1", H1, device_id="dev-a")
    batch = _cdf_rows(
        spark,
        [
            (base.but(temperature_c=1.0), 3, "insert"),
            (base.but(temperature_c=2.0, ingested_at=INGEST + timedelta(hours=1)), 4,
             "update_postimage"),
            # Same commit, later ingestion and higher offset: wins.
            (base.but(temperature_c=3.0, ingested_at=INGEST + timedelta(hours=2), offset=7), 5,
             "update_postimage"),
            (base.but(temperature_c=4.0, ingested_at=INGEST + timedelta(hours=2), offset=6), 5,
             "update_postimage"),
        ],
    )  # fmt: skip
    assert _by_device(latest_per_device(batch))["dev-a"].temperature_c == 3.0


def test_output_matches_contract_and_carries_extra_metrics(
    spark: SparkSession, silver_path: str
) -> None:
    seed_silver(spark, silver_path, [Reading("evt-1", H1, device_id="dev-a")])
    points = latest_per_device(_changes(spark, silver_path))
    assert_columns_match(points.schema, POSTGIS_SINK_SCHEMA, what="test")
    assert points.columns == POSTGIS_SINK_SCHEMA.fieldNames()

    with_extra = _changes(spark, silver_path).withColumn(
        "extra_metrics", F.lit('{"firmware_version":"2.4.1"}')
    )
    row = latest_per_device(with_extra).first()
    assert row is not None and row.extra_metrics == '{"firmware_version":"2.4.1"}'


def test_rejects_input_that_is_not_silver(spark: SparkSession, silver_path: str) -> None:
    seed_silver(spark, silver_path, [Reading("evt-1", H1)])
    with pytest.raises(Exception, match="latitude"):
        latest_per_device(_changes(spark, silver_path).drop("latitude"))


def test_no_python_udfs_in_plans(spark: SparkSession, silver_path: str) -> None:
    seed_silver(spark, silver_path, [Reading("evt-1", H1), Reading("evt-2", H1, device_id="x")])
    execution = latest_per_device(_changes(spark, silver_path))._jdf.queryExecution()
    plans = [
        execution.analyzed().toString(),
        execution.optimizedPlan().toString(),
        execution.executedPlan().toString(),
    ]
    for plan in plans:
        for marker in _UDF_MARKERS:
            assert marker not in plan
