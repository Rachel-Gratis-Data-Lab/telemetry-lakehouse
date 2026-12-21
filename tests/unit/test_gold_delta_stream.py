"""Local Delta streaming: Silver Change Data Feed -> Gold MERGE with availableNow.

Silver is seeded with the real Silver MERGE (so its change feed is real) under
``tmp_path``; the real Gold streaming query runs against it.
"""

from __future__ import annotations

import re
from datetime import timedelta
from pathlib import Path

import pytest
from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from telemetry_lakehouse.contracts import (
    GOLD_SCHEMA,
    GOLD_TABLE_PROPERTIES,
    SILVER_SCHEMA,
)
from telemetry_lakehouse.gold.merge import SilverChangeFeedDisabledError
from telemetry_lakehouse.gold.transform import aggregate_windows, to_gold_input

from .conftest import V1_JSON, V2_JSON
from .gold_support import (
    BOURNE_GEOHASH,
    H1,
    H2,
    H3,
    INGEST,
    LONDON,
    LONDON_GEOHASH,
    GoldPaths,
    Reading,
    gold_rows,
    last_merge_metrics,
    metric_values,
    run_gold,
    seed_silver,
    version,
)
from .silver_support import (
    BronzeRow,
    SilverPaths,
    append_bronze,
    local_naive,
    run_silver,
)

STATION = "weather_station"


def _hour(base: Reading, n: int, start: int = 0) -> list[Reading]:
    """``n`` readings from distinct devices spread across the hour of ``base``."""
    return [
        base.but(
            event_id=f"{base.event_id}-{i}",
            device_id=f"stn-{start + i:04d}",
            event_timestamp=base.event_timestamp + timedelta(minutes=10 * i),
            battery_pct=80.0 + i,
            temperature_c=2.0 + i,
            offset=start + i,
        )
        for i in range(n)
    ]


H1_READINGS = _hour(Reading("h1", H1 + timedelta(minutes=1)), 3, start=0)
H2_READINGS = _hour(Reading("h2", H2 + timedelta(minutes=1)), 2, start=10)


def _key(window: object, geohash: str = BOURNE_GEOHASH) -> tuple[object, ...]:
    return (STATION, geohash, local_naive(window))  # type: ignore[arg-type]


# ---------------------------------------------------------------------------
# Table layout: Liquid Clustering + Iceberg compatibility
# ---------------------------------------------------------------------------


def test_gold_table_is_liquid_clustered_and_iceberg_compatible(
    spark: SparkSession, tmp_path: Path
) -> None:
    paths = GoldPaths.under(tmp_path)
    seed_silver(spark, paths.silver, H1_READINGS)
    run_gold(spark, paths)

    detail = DeltaTable.forPath(spark, paths.gold).detail().first()
    assert detail is not None
    assert detail.clusteringColumns == ["device_type", "geohash_prefix"]
    assert detail.partitionColumns == []
    assert GOLD_TABLE_PROPERTIES.items() <= dict(detail.properties).items()
    features = set(detail.tableFeatures)
    assert {"clustering", "columnMapping", "icebergCompatV2"} <= features
    assert "deletionVectors" not in features

    table = spark.read.format("delta").load(paths.gold)
    assert table.schema == GOLD_SCHEMA


# ---------------------------------------------------------------------------
# Idempotency
# ---------------------------------------------------------------------------


def test_rerun_over_unchanged_silver_is_idempotent(spark: SparkSession, tmp_path: Path) -> None:
    paths = GoldPaths.under(tmp_path)
    seed_silver(spark, paths.silver, [*H1_READINGS, *H2_READINGS])
    run_gold(spark, paths)
    before = gold_rows(spark, paths.gold)
    gold_version = version(spark, paths.gold)
    assert len(before) == 2

    # Same checkpoint, no Silver changes: nothing processed, nothing committed.
    run_gold(spark, paths)
    assert version(spark, paths.gold) == gold_version

    # Fresh checkpoint = full replay of the Silver snapshot: every window is
    # recomputed, but none changed, so no row is updated.
    run_gold(spark, paths, checkpoint=str(tmp_path / "checkpoints" / "replay"))
    after = gold_rows(spark, paths.gold)
    assert after.keys() == before.keys()
    for key, row in after.items():
        assert metric_values(row) == metric_values(before[key])
        assert row.updated_at == before[key].updated_at
    metrics = last_merge_metrics(spark, paths.gold)
    assert metrics["numTargetRowsUpdated"] == 0
    assert metrics["numTargetRowsInserted"] == 0
    assert metrics["numTargetRowsDeleted"] == 0


# ---------------------------------------------------------------------------
# Only affected windows are recalculated
# ---------------------------------------------------------------------------


def test_new_hour_is_added_without_touching_existing_windows(
    spark: SparkSession, tmp_path: Path
) -> None:
    paths = GoldPaths.under(tmp_path)
    seed_silver(spark, paths.silver, [*H1_READINGS, *H2_READINGS])
    run_gold(spark, paths)
    before = gold_rows(spark, paths.gold)

    seed_silver(spark, paths.silver, [Reading("h3", H3 + timedelta(minutes=7), offset=50)])
    run_gold(spark, paths)

    after = gold_rows(spark, paths.gold)
    assert set(after) == {_key(H1), _key(H2), _key(H3)}
    assert after[_key(H3)].event_count == 1
    for key in (_key(H1), _key(H2)):
        assert after[key] == before[key], "an untouched window was rewritten"
    metrics = last_merge_metrics(spark, paths.gold)
    assert metrics["numSourceRows"] == 1, "only the new window is recomputed"
    assert (metrics["numTargetRowsInserted"], metrics["numTargetRowsUpdated"]) == (1, 0)


def test_late_reading_recomputes_its_whole_hour(spark: SparkSession, tmp_path: Path) -> None:
    paths = GoldPaths.under(tmp_path)
    seed_silver(spark, paths.silver, [*H1_READINGS, *H2_READINGS])
    run_gold(spark, paths)
    before = gold_rows(spark, paths.gold)
    assert before[_key(H1)].event_count == 3

    # A reading for H1 that arrives a day late, from a new device.
    late = Reading(
        "late",
        H1 + timedelta(minutes=45),
        device_id="stn-late",
        battery_pct=40.0,
        temperature_c=-6.0,
        wind_speed_mps=20.0,
        ingested_at=INGEST + timedelta(days=1),
        offset=99,
    )
    seed_silver(spark, paths.silver, [late])
    run_gold(spark, paths)

    after = gold_rows(spark, paths.gold)
    h1 = after[_key(H1)]
    assert h1.event_count == 4, "rollup must cover the whole hour, not just the late reading"
    assert h1.distinct_device_count == 4
    assert h1.min_battery_pct == 40.0
    assert h1.avg_battery_pct == pytest.approx((80.0 + 81.0 + 82.0 + 40.0) / 4)
    assert (h1.min_temperature_c, h1.max_temperature_c) == (-6.0, 4.0)
    assert h1.max_wind_speed_mps == 20.0
    assert h1.updated_at > before[_key(H1)].updated_at

    # Matches a manual rollup of everything Silver holds for that hour.
    silver = spark.read.format("delta").load(paths.silver)
    manual = aggregate_windows(
        to_gold_input(silver).filter(F.col("window_start") == F.lit(local_naive(H1)))
    ).first()
    assert manual is not None
    assert metric_values(h1) == metric_values(manual)

    assert after[_key(H2)] == before[_key(H2)], "H2 must not be recalculated"
    metrics = last_merge_metrics(spark, paths.gold)
    assert metrics["numSourceRows"] == 1
    assert (metrics["numTargetRowsInserted"], metrics["numTargetRowsUpdated"]) == (0, 1)


def test_update_that_moves_a_reading_recomputes_both_windows(
    spark: SparkSession, tmp_path: Path
) -> None:
    paths = GoldPaths.under(tmp_path)
    seed_silver(spark, paths.silver, [*H1_READINGS, *H2_READINGS[:1]])
    run_gold(spark, paths)
    assert gold_rows(spark, paths.gold)[_key(H1)].event_count == 3

    # Corrected coordinates for one H1 reading and for the only H2 reading:
    # same Silver key, newer ingested_at, now in the London cell.
    newer = INGEST + timedelta(hours=1)
    moved = [
        r.but(latitude=LONDON[0], longitude=LONDON[1], ingested_at=newer)
        for r in (H1_READINGS[0], H2_READINGS[0])
    ]
    seed_silver(spark, paths.silver, moved)
    run_gold(spark, paths)

    after = gold_rows(spark, paths.gold)
    assert after[_key(H1)].event_count == 2, "the window the reading left is recomputed"
    assert after[_key(H1, LONDON_GEOHASH)].event_count == 1
    assert after[_key(H2, LONDON_GEOHASH)].event_count == 1
    assert _key(H2) not in after, "a window with no readings left is removed"
    metrics = last_merge_metrics(spark, paths.gold)
    assert metrics["numTargetRowsDeleted"] == 1


# ---------------------------------------------------------------------------
# Transaction log and guards
# ---------------------------------------------------------------------------


def test_gold_history_is_merge_only_with_window_bounds(
    spark: SparkSession, tmp_path: Path
) -> None:
    paths = GoldPaths.under(tmp_path)
    seed_silver(spark, paths.silver, H1_READINGS)
    run_gold(spark, paths)
    seed_silver(spark, paths.silver, H2_READINGS)
    run_gold(spark, paths)

    history = DeltaTable.forPath(spark, paths.gold).history().collect()
    operations = {h.operation for h in history}
    assert operations == {"CREATE TABLE", "MERGE"}, operations
    assert not any(h.operationParameters.get("mode") == "Overwrite" for h in history)
    for merge in (h for h in history if h.operation == "MERGE"):
        predicate = merge.operationParameters["predicate"]
        assert re.search(r"window_start#\d+ >= \d{4}-\d{2}-\d{2} ", predicate), predicate
        assert re.search(r"window_start#\d+ <= \d{4}-\d{2}-\d{2} ", predicate), predicate


def test_silver_without_change_feed_fails_fast(spark: SparkSession, tmp_path: Path) -> None:
    paths = GoldPaths.under(tmp_path)
    DeltaTable.createIfNotExists(spark).location(paths.silver).addColumns(SILVER_SCHEMA).execute()
    with pytest.raises(SilverChangeFeedDisabledError, match="delta.enableChangeDataFeed"):
        run_gold(spark, paths)


# ---------------------------------------------------------------------------
# End to end: Bronze -> Silver -> Gold
# ---------------------------------------------------------------------------


def test_bronze_to_silver_to_gold(spark: SparkSession, tmp_path: Path) -> None:
    silver_paths = SilverPaths.under(tmp_path)
    gold_paths = GoldPaths(
        silver=silver_paths.silver,
        gold=str(tmp_path / "gold"),
        checkpoint=str(tmp_path / "checkpoints" / "gold"),
    )
    append_bronze(
        spark,
        silver_paths.bronze,
        [BronzeRow(V1_JSON, offset=0), BronzeRow(V2_JSON, offset=1), BronzeRow(None, offset=2)],
    )
    run_silver(spark, silver_paths)
    run_gold(spark, gold_paths)

    rows = list(gold_rows(spark, gold_paths.gold).values())
    assert len(rows) == 1  # v1 + v2: same station, cell and hour (14:00 UTC)
    row = rows[0]
    assert (row.device_type, row.geohash_prefix) == (STATION, BOURNE_GEOHASH)
    assert row.window_start == local_naive(H1)
    assert (row.event_count, row.distinct_device_count) == (2, 1)
    assert row.avg_temperature_c == pytest.approx(4.1)
    assert row.min_battery_pct == 88.2
