"""Shared fixtures for fast unit + local Delta smoke tests (no Docker services)."""

from __future__ import annotations

from collections.abc import Callable, Iterator
from datetime import datetime

import pytest
from delta import configure_spark_with_delta_pip
from pyspark.sql import DataFrame, SparkSession

from telemetry_lakehouse.bronze.schema import KAFKA_SOURCE_SCHEMA

V1_JSON = """{
  "schema_version": "1.0",
  "event_id": "evt_01JFZ9X8M2K3P4Q5R6S7T8U9V0",
  "device_id": "stn-bourne-0042",
  "device_type": "weather_station",
  "event_timestamp": "2026-12-20T14:15:32.450Z",
  "latitude": 41.7405,
  "longitude": -70.5989,
  "battery_pct": 88.4,
  "signal_rssi_dbm": -74,
  "metrics": {
    "temperature_c": 4.2,
    "humidity_pct": 71.5,
    "pressure_hpa": 1016.8,
    "wind_speed_mps": 6.1
  }
}"""

V2_JSON = """{
  "schema_version": "2.0",
  "event_id": "evt_01JFZ9X8M2K3P4Q5R6S7T8U9V1",
  "device_id": "stn-bourne-0042",
  "device_type": "weather_station",
  "event_timestamp": "2026-12-20T14:20:32.100Z",
  "latitude": 41.7405,
  "longitude": -70.5989,
  "battery_pct": 88.2,
  "signal_rssi_dbm": -73,
  "firmware_version": "2.4.1",
  "metrics": {
    "temperature_c": 4.0,
    "humidity_pct": 72.1,
    "pressure_hpa": 1016.5,
    "wind_speed_mps": 6.4,
    "precipitation_mm": 0.2
  }
}"""

MALFORMED_JSON = '{ "device_id": "stn-001", "temperature_c": '

# Multi-byte UTF-8 (2-byte é, 4-byte emoji) to prove byte-for-byte fidelity.
UTF8_JSON = '{"device_id": "stn-é-🌧", "note": "ñandú ✓"}'

KafkaRow = tuple[bytes | None, bytes | None]
KafkaDfFactory = Callable[..., DataFrame]

FIXED_KAFKA_TS = datetime(2026, 12, 20, 14, 15, 33)


@pytest.fixture(scope="session")
def spark() -> Iterator[SparkSession]:
    """Local, Delta-enabled SparkSession (Delta jars only; no Kafka/S3A)."""
    builder = (
        SparkSession.builder.appName("telemetry-lakehouse-unit")
        .master("local[1]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.databricks.delta.schema.autoMerge.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
    )
    session = configure_spark_with_delta_pip(builder).getOrCreate()
    yield session
    session.stop()


@pytest.fixture()
def kafka_df(spark: SparkSession) -> KafkaDfFactory:
    """Factory building in-memory DataFrames shaped like Spark's Kafka source."""

    def _build(
        rows: list[KafkaRow], topic: str = "telemetry.raw", partition: int = 0
    ) -> DataFrame:
        data = [
            (key, value, topic, partition, offset, FIXED_KAFKA_TS, 0)
            for offset, (key, value) in enumerate(rows)
        ]
        return spark.createDataFrame(data, schema=KAFKA_SOURCE_SCHEMA)

    return _build


@pytest.fixture()
def payloads() -> dict[str, str]:
    """Named raw payload strings from the producer contract examples."""
    return {
        "v1": V1_JSON,
        "v2": V2_JSON,
        "malformed": MALFORMED_JSON,
        "utf8": UTF8_JSON,
    }
