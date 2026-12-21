"""Helpers for Gold tests: Silver seeding via real MERGEs, Gold runs, reference geohash."""

from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.streaming import StreamingQuery

from telemetry_lakehouse.contracts import GOLD_METRIC_COLUMNS, SILVER_SCHEMA
from telemetry_lakehouse.gold.config import GoldSettings
from telemetry_lakehouse.gold.pipeline import run_gold_pipeline
from telemetry_lakehouse.silver.merge import ensure_silver_table, merge_silver

from .sentinels import GOLD_ENV

STREAM_TIMEOUT_S = 180

# Hour boundaries (UTC) used by the window tests.
H1 = datetime(2026, 12, 20, 14, 0, 0, tzinfo=UTC)
H2 = H1 + timedelta(hours=1)
H3 = H1 + timedelta(hours=2)
INGEST = datetime(2026, 12, 20, 18, 0, 0, tzinfo=UTC)

# 41.7405, -70.5989 (Bourne, MA) is in cell drmv3: lat [41.7041, 41.7480],
# lon [-70.6201, -70.5762]. (drmn5, quoted in the issue, is ~80 km west near
# Providence, RI: lat [41.8359, 41.8799], lon [-71.5869, -71.5430].)
BOURNE = (41.7405, -70.5989)
BOURNE_GEOHASH = "drmv3"
LONDON = (51.5074, -0.1278)
LONDON_GEOHASH = "gcpvj"

_BASE32 = "0123456789bcdefghjkmnpqrstuvwxyz"


def reference_geohash(lat: float, lon: float, precision: int = 5) -> str:
    """Textbook bisection geohash encoder (tests only; never used by the pipeline)."""
    lat_lo, lat_hi, lon_lo, lon_hi = -90.0, 90.0, -180.0, 180.0
    chars: list[str] = []
    bits = 0
    value = 0
    even = True
    while len(chars) < precision:
        if even:
            mid = (lon_lo + lon_hi) / 2
            if lon >= mid:
                value = value * 2 + 1
                lon_lo = mid
            else:
                value *= 2
                lon_hi = mid
        else:
            mid = (lat_lo + lat_hi) / 2
            if lat >= mid:
                value = value * 2 + 1
                lat_lo = mid
            else:
                value *= 2
                lat_hi = mid
        even = not even
        bits += 1
        if bits == 5:
            chars.append(_BASE32[value])
            bits = 0
            value = 0
    return "".join(chars)


@dataclass(frozen=True)
class Reading:
    """One Silver row; unspecified metrics are typical weather-station values."""

    event_id: str
    event_timestamp: datetime
    device_id: str = "stn-0001"
    device_type: str = "weather_station"
    latitude: float = BOURNE[0]
    longitude: float = BOURNE[1]
    battery_pct: float | None = 88.0
    signal_rssi_dbm: int | None = -74
    temperature_c: float | None = 4.0
    humidity_pct: float | None = 70.0
    pressure_hpa: float | None = 1016.0
    wind_speed_mps: float | None = 6.0
    ingested_at: datetime = INGEST
    offset: int = 0

    def but(self, **changes: Any) -> Reading:
        return replace(self, **changes)

    def to_silver_tuple(self) -> tuple[Any, ...]:
        return (
            "1.0", self.event_id, self.device_id, self.device_type, self.event_timestamp,
            self.latitude, self.longitude, self.battery_pct, self.signal_rssi_dbm,
            self.temperature_c, self.humidity_pct, self.pressure_hpa, self.wind_speed_mps,
            "telemetry.raw", 0, self.offset, self.ingested_at, self.ingested_at, None,
        )  # fmt: skip


def silver_df(spark: SparkSession, readings: list[Reading]) -> DataFrame:
    return spark.createDataFrame([r.to_silver_tuple() for r in readings], SILVER_SCHEMA)


def seed_silver(spark: SparkSession, path: str, readings: list[Reading]) -> None:
    """Upsert readings into Silver with the real Silver MERGE (one CDF commit)."""
    ensure_silver_table(spark, path)
    merge_silver(silver_df(spark, readings), path)


@dataclass(frozen=True)
class GoldPaths:
    silver: str
    gold: str
    checkpoint: str

    @classmethod
    def under(cls, root: Path) -> GoldPaths:
        return cls(
            silver=str(root / "silver"),
            gold=str(root / "gold"),
            checkpoint=str(root / "checkpoints" / "gold"),
        )


def gold_settings(max_files_per_trigger: int = 10) -> GoldSettings:
    env = {**GOLD_ENV, "SPARK_MAX_FILES_PER_TRIGGER": str(max_files_per_trigger)}
    return GoldSettings.from_env(env)


def run_gold(
    spark: SparkSession, paths: GoldPaths, *, checkpoint: str | None = None
) -> StreamingQuery:
    """Run the Gold pipeline with ``availableNow`` and assert it finished cleanly."""
    query = run_gold_pipeline(
        spark,
        gold_settings(),
        silver_path=paths.silver,
        gold_path=paths.gold,
        checkpoint_path=checkpoint or paths.checkpoint,
        available_now=True,
    )
    finished = query.awaitTermination(STREAM_TIMEOUT_S)
    assert finished, "availableNow Gold stream did not terminate"
    assert query.exception() is None, f"stream failed: {query.exception()}"
    return query


def gold_rows(spark: SparkSession, path: str) -> dict[tuple[Any, ...], Any]:
    """Gold rows keyed by (device_type, geohash_prefix, window_start)."""
    return {
        (r.device_type, r.geohash_prefix, r.window_start): r
        for r in spark.read.format("delta").load(path).collect()
    }


def metric_values(row: Any) -> tuple[Any, ...]:
    return tuple(row[c] for c in GOLD_METRIC_COLUMNS)


def version(spark: SparkSession, path: str) -> int:
    latest: int = DeltaTable.forPath(spark, path).history(1).collect()[0].version
    return latest


def last_merge_metrics(spark: SparkSession, path: str) -> dict[str, int]:
    entry = DeltaTable.forPath(spark, path).history(1).collect()[0]
    assert entry.operation == "MERGE", entry.operation
    return {k: int(v) for k, v in entry.operationMetrics.items()}
