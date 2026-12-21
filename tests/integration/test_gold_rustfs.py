"""End-to-end: Kafka -> Bronze -> Silver -> Gold hourly rollups, all Delta tables on RustFS."""

from __future__ import annotations

import json
from datetime import UTC

import pytest
from delta.tables import DeltaTable
from pyspark.sql import SparkSession

from telemetry_lakehouse.bronze.ingest import run_bronze_ingest
from telemetry_lakehouse.contracts import GOLD_SCHEMA
from telemetry_lakehouse.gold.config import GoldSettings
from telemetry_lakehouse.gold.pipeline import run_gold_pipeline
from telemetry_lakehouse.silver.config import SilverSettings
from telemetry_lakehouse.silver.pipeline import run_silver_pipeline
from telemetry_lakehouse.storage import TableLayout, checkpoint_path

from .support import IntegrationRun, produce_messages

pytestmark = pytest.mark.integration

STREAM_TIMEOUT_S = 300
BOURNE_GEOHASH = "drmv3"  # 41.7405, -70.5989


def _reading(i: int, hour: int, temperature: float, device_type: str = "weather_station") -> str:
    return json.dumps(
        {
            "schema_version": "1.0",
            "event_id": f"evt_gold_it_{i:04d}",
            "device_id": f"stn-gold-{i % 3:03d}",
            "device_type": device_type,
            "event_timestamp": f"2026-12-20T{hour:02d}:{(i * 7) % 60:02d}:00.000Z",
            "latitude": 41.7405,
            "longitude": -70.5989,
            "battery_pct": 80.0 + i,
            "metrics": {"temperature_c": temperature},
        }
    )


# (event index, hour, temperature, device type)
READINGS = [
    (0, 14, 1.0, "weather_station"),
    (1, 14, 2.0, "weather_station"),
    (2, 14, 3.0, "weather_station"),
    (3, 15, 10.0, "weather_station"),
    (4, 14, 20.0, "buoy"),
]


def test_kafka_bronze_silver_gold_on_rustfs(
    spark: SparkSession, integration_run: IntegrationRun
) -> None:
    run = integration_run
    produce_messages(
        run.settings.kafka_bootstrap_servers,
        run.topic,
        [(f"k{i}", _reading(i, h, t, d)) for i, h, t, d in READINGS],
    )
    bronze = run_bronze_ingest(
        spark,
        run.settings,
        topic=run.topic,
        consumer_group=run.consumer_group,
        table_path=run.table_path,
        checkpoint_path=run.checkpoint_path,
        available_now=True,
    )
    assert bronze.awaitTermination(STREAM_TIMEOUT_S)
    assert bronze.exception() is None

    prefix = run.table_path.rsplit("/", 1)[0]  # s3a://<bucket>/_it/<run_id>
    silver_path, dlq_path, gold_path = f"{prefix}/silver", f"{prefix}/dlq", f"{prefix}/gold"

    silver_settings = SilverSettings.from_env()  # SPARK_CHECKPOINT_DIR patched to tmp_path
    silver = run_silver_pipeline(
        spark,
        silver_settings,
        bronze_path=run.table_path,
        silver_path=silver_path,
        dlq_path=dlq_path,
        checkpoint_path=checkpoint_path(silver_settings.storage, TableLayout.SILVER),
        available_now=True,
    )
    assert silver.awaitTermination(STREAM_TIMEOUT_S), "Silver stream did not finish"
    assert silver.exception() is None

    gold_settings = GoldSettings.from_env()

    def _run_gold() -> None:
        query = run_gold_pipeline(
            spark,
            gold_settings,
            silver_path=silver_path,
            gold_path=gold_path,
            checkpoint_path=checkpoint_path(gold_settings.storage, TableLayout.GOLD),
            available_now=True,
        )
        assert query.awaitTermination(STREAM_TIMEOUT_S), "Gold stream did not finish"
        assert query.exception() is None

    _run_gold()

    detail = DeltaTable.forPath(spark, gold_path).detail().first()
    assert detail is not None
    assert detail.clusteringColumns == ["device_type", "geohash_prefix"]
    assert detail.partitionColumns == []

    gold = spark.read.format("delta").load(gold_path)
    assert gold.schema == GOLD_SCHEMA
    # collect() returns naive local datetimes; astimezone() reads them as local time.
    rows = {(r.device_type, r.window_start.astimezone(UTC).hour): r for r in gold.collect()}
    assert set(rows) == {("weather_station", 14), ("weather_station", 15), ("buoy", 14)}
    assert {r.geohash_prefix for r in rows.values()} == {BOURNE_GEOHASH}
    station_14 = rows[("weather_station", 14)]
    assert (station_14.event_count, station_14.distinct_device_count) == (3, 3)
    assert station_14.avg_temperature_c == pytest.approx(2.0)
    assert (station_14.min_temperature_c, station_14.max_temperature_c) == (1.0, 3.0)
    assert rows[("buoy", 14)].event_count == 1

    # Re-run with the same checkpoint and unchanged Silver: no new Gold commits.
    version = DeltaTable.forPath(spark, gold_path).history(1).collect()[0].version
    _run_gold()
    assert DeltaTable.forPath(spark, gold_path).history(1).collect()[0].version == version
