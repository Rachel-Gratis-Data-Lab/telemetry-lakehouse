"""Gold transforms on in-memory DataFrames: geohash, windows, rollup math, no UDFs."""

from __future__ import annotations

import math
import random
from datetime import timedelta
from typing import Any

import pytest
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StructField, StructType

from telemetry_lakehouse.contracts import GOLD_KEY, GOLD_METRIC_COLUMNS, GOLD_SCHEMA
from telemetry_lakehouse.gold.transform import (
    aggregate_windows,
    geohash_prefix,
    recompute_affected,
    to_gold_input,
)

from .gold_support import (
    BOURNE,
    BOURNE_GEOHASH,
    H1,
    H2,
    LONDON,
    LONDON_GEOHASH,
    Reading,
    reference_geohash,
    silver_df,
)
from .silver_support import local_naive

COORDS = StructType(
    [
        StructField("latitude", DoubleType(), nullable=False),
        StructField("longitude", DoubleType(), nullable=False),
    ]
)


def _geohashes(spark: SparkSession, points: list[tuple[float, float]]) -> list[str]:
    frame = spark.createDataFrame(points, COORDS)
    rows = frame.select(geohash_prefix(F.col("latitude"), F.col("longitude")).alias("g")).collect()
    return [r.g for r in rows]


# ---------------------------------------------------------------------------
# Geohash
# ---------------------------------------------------------------------------


def test_known_coordinates_produce_expected_geohash(spark: SparkSession) -> None:
    assert _geohashes(spark, [BOURNE, LONDON]) == [BOURNE_GEOHASH, LONDON_GEOHASH]
    assert reference_geohash(*BOURNE) == "drmv3"  # see gold_support (not drmn5)


@pytest.mark.parametrize(
    ("point", "expected"),
    [
        ((0.0, 0.0), "s0000"),
        ((90.0, 180.0), "zzzzz"),
        ((-90.0, -180.0), "00000"),
        ((90.0, -180.0), "bpbpb"),
        ((-90.0, 180.0), "pbpbp"),
    ],
)
def test_geohash_wgs84_corners(
    spark: SparkSession, point: tuple[float, float], expected: str
) -> None:
    assert reference_geohash(*point) == expected
    assert _geohashes(spark, [point]) == [expected]


def test_geohash_matches_reference_encoder_on_random_points(spark: SparkSession) -> None:
    rng = random.Random(20261221)
    points = [(rng.uniform(-90, 90), rng.uniform(-180, 180)) for _ in range(500)]
    expected = [reference_geohash(lat, lon) for lat, lon in points]
    assert _geohashes(spark, points) == expected


# ---------------------------------------------------------------------------
# Windows and aggregation math
# ---------------------------------------------------------------------------

# Two device types, two cells, two hours; overlapping timestamps across devices,
# NULL metrics, and a second device in the same window.
BATCH: list[Reading] = [
    Reading("a1", H1 + timedelta(minutes=5), battery_pct=90.0, temperature_c=3.0),
    Reading("a2", H1 + timedelta(minutes=5), device_id="stn-0002", battery_pct=70.0,
            temperature_c=5.5, humidity_pct=None, signal_rssi_dbm=-80),
    Reading("a3", H1 + timedelta(minutes=59, seconds=59), battery_pct=None,
            temperature_c=-1.25, wind_speed_mps=12.0, pressure_hpa=None),
    Reading("a4", H2, battery_pct=60.0, temperature_c=8.0),  # exactly on the hour -> H2
    Reading("b1", H1 + timedelta(minutes=5), device_id="buoy-01", device_type="buoy",
            battery_pct=50.0, temperature_c=10.0, signal_rssi_dbm=None),
    Reading("c1", H1 + timedelta(minutes=30), device_id="stn-0100",
            latitude=LONDON[0], longitude=LONDON[1], temperature_c=None, humidity_pct=None,
            pressure_hpa=None, wind_speed_mps=None, battery_pct=None, signal_rssi_dbm=None),
]  # fmt: skip


def _manual_rollup(frame: DataFrame) -> DataFrame:
    """Independent rollup written directly against Silver columns."""
    window = F.window("event_timestamp", "1 hour")
    return (
        frame.withColumn("ws", window.start)
        .withColumn("we", window.end)
        .withColumn("g", geohash_prefix(F.col("latitude"), F.col("longitude")))
        .groupBy("device_type", "g", "ws", "we")
        .agg(
            F.count("*").alias("event_count"),
            F.countDistinct("device_id").alias("distinct_device_count"),
            F.mean("battery_pct").alias("avg_battery_pct"),
            F.min("battery_pct").alias("min_battery_pct"),
            F.mean("signal_rssi_dbm").alias("avg_signal_rssi_dbm"),
            F.mean("temperature_c").alias("avg_temperature_c"),
            F.min("temperature_c").alias("min_temperature_c"),
            F.max("temperature_c").alias("max_temperature_c"),
            F.mean("humidity_pct").alias("avg_humidity_pct"),
            F.min("humidity_pct").alias("min_humidity_pct"),
            F.max("humidity_pct").alias("max_humidity_pct"),
            F.mean("pressure_hpa").alias("avg_pressure_hpa"),
            F.mean("wind_speed_mps").alias("avg_wind_speed_mps"),
            F.max("wind_speed_mps").alias("max_wind_speed_mps"),
            F.max("event_timestamp").alias("max_event_timestamp"),
        )
        .withColumnRenamed("g", "geohash_prefix")
        .withColumnRenamed("ws", "window_start")
        .withColumnRenamed("we", "window_end")
    )


def _keyed(rows: list[Any]) -> dict[tuple[Any, ...], tuple[Any, ...]]:
    return {tuple(r[k] for k in GOLD_KEY): tuple(r[c] for c in GOLD_METRIC_COLUMNS) for r in rows}


def _assert_same(actual: tuple[Any, ...], expected: tuple[Any, ...]) -> None:
    assert len(actual) == len(expected)
    for name, got, want in zip(GOLD_METRIC_COLUMNS, actual, expected, strict=True):
        if isinstance(want, float):
            assert got is not None and math.isclose(got, want, rel_tol=1e-12), name
        else:
            assert got == want, name


def test_to_gold_input_assigns_hourly_windows(spark: SparkSession) -> None:
    rows = {r.event_id: r for r in to_gold_input(silver_df(spark, BATCH)).collect()}
    assert rows["a3"].window_start == local_naive(H1)
    assert rows["a3"].window_end == local_naive(H2)
    assert rows["a4"].window_start == local_naive(H2), "window start is inclusive"
    assert rows["a1"].geohash_prefix == BOURNE_GEOHASH
    assert rows["c1"].geohash_prefix == LONDON_GEOHASH


def test_aggregation_matches_manual_rollup(spark: SparkSession) -> None:
    silver = silver_df(spark, BATCH)
    gold = aggregate_windows(to_gold_input(silver))
    assert gold.schema.fieldNames() == GOLD_SCHEMA.fieldNames()

    actual = _keyed(gold.collect())
    expected = _keyed(_manual_rollup(silver).collect())
    assert set(actual) == set(expected)
    assert len(actual) == 4  # (station, Bourne, H1), (station, Bourne, H2), buoy, London
    for key, values in expected.items():
        _assert_same(actual[key], values)


def test_aggregation_hand_checked_window(spark: SparkSession) -> None:
    gold = aggregate_windows(to_gold_input(silver_df(spark, BATCH)))
    row = {(r.device_type, r.geohash_prefix, r.window_start): r for r in gold.collect()}[
        ("weather_station", BOURNE_GEOHASH, local_naive(H1))
    ]
    assert row.event_count == 3
    assert row.distinct_device_count == 2
    assert row.avg_battery_pct == pytest.approx(80.0)  # NULL battery ignored
    assert row.min_battery_pct == 70.0
    assert row.avg_signal_rssi_dbm == pytest.approx((-74 - 80 - 74) / 3)
    assert row.avg_temperature_c == pytest.approx((3.0 + 5.5 - 1.25) / 3)
    assert (row.min_temperature_c, row.max_temperature_c) == (-1.25, 5.5)
    assert row.avg_humidity_pct == pytest.approx(70.0)
    assert row.avg_pressure_hpa == pytest.approx(1016.0)
    assert row.max_wind_speed_mps == 12.0
    assert row.max_event_timestamp == local_naive(H1 + timedelta(minutes=59, seconds=59))
    assert row.updated_at is not None


def test_all_null_metrics_roll_up_to_null(spark: SparkSession) -> None:
    gold = aggregate_windows(to_gold_input(silver_df(spark, BATCH)))
    london = next(r for r in gold.collect() if r.geohash_prefix == LONDON_GEOHASH)
    assert london.event_count == 1
    assert london.avg_temperature_c is None and london.min_battery_pct is None


def test_recompute_returns_null_metrics_for_an_emptied_window(spark: SparkSession) -> None:
    silver = silver_df(spark, BATCH)
    affected = spark.createDataFrame(
        [("weather_station", BOURNE_GEOHASH, H1, H2), ("weather_station", "zzzzz", H1, H2)],
        StructType(GOLD_SCHEMA.fields[: len(GOLD_KEY)]),
    )
    rows = {r.geohash_prefix: r for r in recompute_affected(silver, affected).collect()}
    assert rows[BOURNE_GEOHASH].event_count == 3
    assert rows["zzzzz"].event_count is None, "empty window must be marked for deletion"


# ---------------------------------------------------------------------------
# Native expressions only
# ---------------------------------------------------------------------------

_UDF_MARKERS = ("PythonUDF", "BatchEvalPython", "ArrowEvalPython", "pythonUDF")


def test_no_python_udfs_in_plans(spark: SparkSession) -> None:
    silver = silver_df(spark, BATCH)
    affected = to_gold_input(silver).select(*GOLD_KEY).distinct()
    frame = recompute_affected(silver, affected)
    execution = frame._jdf.queryExecution()
    plans = [
        execution.analyzed().toString(),
        execution.optimizedPlan().toString(),
        execution.executedPlan().toString(),
    ]
    for plan in plans:
        for marker in _UDF_MARKERS:
            assert marker not in plan
