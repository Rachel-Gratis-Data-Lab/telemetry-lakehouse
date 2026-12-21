"""End-to-end: Kafka -> Bronze -> Silver MERGE + DLQ, all Delta tables on RustFS."""

from __future__ import annotations

import json

import pytest
from delta.tables import DeltaTable
from pyspark.sql import SparkSession

from telemetry_lakehouse.bronze.ingest import run_bronze_ingest
from telemetry_lakehouse.contracts import DLQ_SCHEMA, SILVER_SCHEMA
from telemetry_lakehouse.silver.config import SilverSettings
from telemetry_lakehouse.silver.pipeline import run_silver_pipeline
from telemetry_lakehouse.storage import TableLayout, checkpoint_path

from .support import IntegrationRun, produce_messages

pytestmark = pytest.mark.integration

STREAM_TIMEOUT_S = 300


def _valid(i: int) -> str:
    return json.dumps(
        {
            "schema_version": "1.0",
            "event_id": f"evt_it_{i:04d}",
            "device_id": f"stn-it-{i:03d}",
            "device_type": "weather_station",
            "event_timestamp": f"2026-12-20T14:{i:02d}:00.000Z",
            "latitude": 41.7405,
            "longitude": -70.5989,
            "metrics": {"temperature_c": 4.2},
        }
    )


# (key, payload, expected failure_reason or None)
MESSAGES: list[tuple[str, str | None, str | None]] = [
    *[(f"stn-it-{i:03d}", _valid(i), None) for i in range(6)],
    ("stn-it-dup", _valid(0), None),  # duplicate of event 0 -> collapses in Silver
    ("stn-bad-json", '{ "device_id": "stn-001", "temperature_c": ', "INVALID_JSON"),
    ("stn-tombstone", None, "NULL_PAYLOAD"),
    (
        "stn-0099",
        (
            '{"schema_version":"1.0","event_id":"evt_bad_geo","device_id":"stn-0099",'
            '"device_type":"weather_station","event_timestamp":"2026-12-20T14:25:00Z",'
            '"latitude":142.5,"longitude":-70.59,"metrics":{"temperature_c":5.0}}'
        ),
        "INVALID_WGS84_LAT",
    ),
    (
        "stn-missing",
        '{"schema_version":"1.0","latitude":41.74,"longitude":-70.59}',
        "MISSING_REQUIRED_FIELD",
    ),
]


def test_kafka_bronze_silver_dlq_on_rustfs(
    spark: SparkSession, integration_run: IntegrationRun
) -> None:
    run = integration_run
    produce_messages(
        run.settings.kafka_bootstrap_servers, run.topic, [(k, p) for k, p, _ in MESSAGES]
    )

    bronze_query = run_bronze_ingest(
        spark,
        run.settings,
        topic=run.topic,
        consumer_group=run.consumer_group,
        table_path=run.table_path,
        checkpoint_path=run.checkpoint_path,
        available_now=True,
    )
    assert bronze_query.awaitTermination(STREAM_TIMEOUT_S)
    assert bronze_query.exception() is None

    prefix = run.table_path.rsplit("/", 1)[0]  # s3a://<bucket>/_it/<run_id>
    silver_path, dlq_path = f"{prefix}/silver", f"{prefix}/dlq"
    silver_settings = SilverSettings.from_env()  # SPARK_CHECKPOINT_DIR patched to tmp_path

    def _run_silver() -> None:
        query = run_silver_pipeline(
            spark,
            silver_settings,
            bronze_path=run.table_path,
            silver_path=silver_path,
            dlq_path=dlq_path,
            checkpoint_path=checkpoint_path(silver_settings.storage, TableLayout.SILVER),
            available_now=True,
        )
        assert query.awaitTermination(STREAM_TIMEOUT_S), "Silver stream did not finish"
        assert query.exception() is None

    _run_silver()

    silver = spark.read.format("delta").load(silver_path)
    dlq = spark.read.format("delta").load(dlq_path)
    assert silver.schema == SILVER_SCHEMA
    assert dlq.schema == DLQ_SCHEMA

    expected_invalid = {p: r for _, p, r in MESSAGES if r is not None}
    distinct_valid = {p for _, p, r in MESSAGES if r is None}
    assert silver.count() == len(distinct_valid)
    assert silver.select("device_id", "event_timestamp").distinct().count() == silver.count()
    assert {r.raw_payload: r.failure_reason for r in dlq.collect()} == expected_invalid
    # Zero silent loss: every Bronze row is in Silver, the DLQ, or a collapsed duplicate.
    duplicates = (len(MESSAGES) - len(expected_invalid)) - len(distinct_valid)
    assert silver.count() + dlq.count() + duplicates == len(MESSAGES)

    # Re-run with the same checkpoint: no new commits.
    def _versions() -> list[int]:
        return [
            DeltaTable.forPath(spark, p).history(1).collect()[0].version
            for p in (silver_path, dlq_path)
        ]

    versions = _versions()
    _run_silver()
    assert _versions() == versions
