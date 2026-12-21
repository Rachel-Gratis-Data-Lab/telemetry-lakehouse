"""Helpers for Silver/DLQ tests: payload builders, Bronze table seeding, stream runs."""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.streaming import StreamingQuery

from telemetry_lakehouse.bronze.ingest import ensure_bronze_table
from telemetry_lakehouse.contracts.schemas import BRONZE_SCHEMA
from telemetry_lakehouse.silver.config import SilverSettings
from telemetry_lakehouse.silver.pipeline import run_silver_pipeline

from .sentinels import SILVER_ENV

STREAM_TIMEOUT_S = 180
TOPIC = "telemetry.raw"

# Timezone-aware datetimes so Spark stores absolute instants regardless of the
# Python process's local zone.
BASE_INGEST = datetime(2026, 12, 20, 15, 0, 0, tzinfo=UTC)
BASE_EVENT = datetime(2026, 12, 20, 14, 15, 32, 450000, tzinfo=UTC)

DROP: Any = object()  # sentinel: remove the key from the payload


def iso_z(ts: datetime) -> str:
    """ISO-8601 UTC string with millisecond precision and a ``Z`` suffix."""
    return ts.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def local_naive(ts: datetime) -> datetime:
    """What PySpark's ``collect()`` returns for the instant ``ts`` (local, naive)."""
    return ts.astimezone().replace(tzinfo=None)


def telemetry(**overrides: Any) -> dict[str, Any]:
    """A valid v1 payload dict; ``overrides`` replace keys, ``DROP`` removes them."""
    payload: dict[str, Any] = {
        "schema_version": "1.0",
        "event_id": "evt_test_0001",
        "device_id": "stn-test-0001",
        "device_type": "weather_station",
        "event_timestamp": iso_z(BASE_EVENT),
        "latitude": 41.7405,
        "longitude": -70.5989,
        "battery_pct": 88.4,
        "signal_rssi_dbm": -74,
        "metrics": {
            "temperature_c": 4.2,
            "humidity_pct": 71.5,
            "pressure_hpa": 1016.8,
            "wind_speed_mps": 6.1,
        },
    }
    for key, value in overrides.items():
        if value is DROP:
            payload.pop(key, None)
        else:
            payload[key] = value
    return payload


def dumps(payload: dict[str, Any]) -> str:
    return json.dumps(payload)


@dataclass(frozen=True)
class BronzeRow:
    """One Bronze record to seed: payload plus controllable Kafka metadata."""

    payload: str | None
    offset: int
    partition: int = 0
    ingested_at: datetime = BASE_INGEST
    topic: str = TOPIC


def bronze_df(spark: SparkSession, rows: list[BronzeRow]) -> DataFrame:
    data = [
        (None, r.payload, r.topic, r.partition, r.offset, r.ingested_at, r.ingested_at)
        for r in rows
    ]
    return spark.createDataFrame(data, schema=BRONZE_SCHEMA)


def append_bronze(spark: SparkSession, table_path: str, rows: list[BronzeRow]) -> None:
    """Append rows to a Bronze Delta table (one commit, one data file)."""
    ensure_bronze_table(spark, table_path)
    bronze_df(spark, rows).coalesce(1).write.format("delta").mode("append").save(table_path)


@dataclass(frozen=True)
class SilverPaths:
    bronze: str
    silver: str
    dlq: str
    checkpoint: str

    @classmethod
    def under(cls, root: Path) -> SilverPaths:
        return cls(
            bronze=str(root / "bronze"),
            silver=str(root / "silver"),
            dlq=str(root / "dlq"),
            checkpoint=str(root / "checkpoints" / "silver"),
        )


def silver_settings(max_files_per_trigger: int = 10) -> SilverSettings:
    env = {**SILVER_ENV, "SPARK_MAX_FILES_PER_TRIGGER": str(max_files_per_trigger)}
    return SilverSettings.from_env(env)


def run_silver(
    spark: SparkSession,
    paths: SilverPaths,
    *,
    checkpoint: str | None = None,
    max_files_per_trigger: int = 10,
) -> StreamingQuery:
    """Run the Silver pipeline with ``availableNow`` and assert it finished cleanly."""
    query = run_silver_pipeline(
        spark,
        silver_settings(max_files_per_trigger),
        bronze_path=paths.bronze,
        silver_path=paths.silver,
        dlq_path=paths.dlq,
        checkpoint_path=checkpoint or paths.checkpoint,
        available_now=True,
    )
    finished = query.awaitTermination(STREAM_TIMEOUT_S)
    assert finished, "availableNow Silver stream did not terminate"
    assert query.exception() is None, f"stream failed: {query.exception()}"
    return query


def future(delta: timedelta) -> str:
    """Event timestamp string ``delta`` after ``BASE_INGEST``."""
    return iso_z(BASE_INGEST + delta)
