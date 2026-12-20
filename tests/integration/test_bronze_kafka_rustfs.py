"""End-to-end: Kafka -> Bronze Delta on RustFS, exactly-once on re-run."""

from __future__ import annotations

import json
from collections import Counter, defaultdict

import pytest
from confluent_kafka import KafkaError, Message, Producer
from delta.tables import DeltaTable
from pyspark.sql import SparkSession

from telemetry_lakehouse.bronze.ingest import run_bronze_ingest
from telemetry_lakehouse.bronze.schema import BRONZE_SCHEMA

from .support import TEST_TOPIC_PARTITIONS, IntegrationRun

pytestmark = pytest.mark.integration

N_MESSAGES = 10
STREAM_TIMEOUT_S = 300


def _deterministic_messages() -> list[tuple[str, str]]:
    """(key, payload) pairs: N-1 valid v1 events + 1 malformed payload."""
    messages: list[tuple[str, str]] = []
    for i in range(N_MESSAGES - 1):
        payload = {
            "schema_version": "1.0",
            "event_id": f"evt_it_{i:04d}",
            "device_id": f"stn-it-{i:03d}",
            "device_type": "weather_station",
            "event_timestamp": f"2026-12-20T14:{i:02d}:00.000Z",
            "latitude": 41.7405,
            "longitude": -70.5989,
            "battery_pct": 88.4,
            "signal_rssi_dbm": -74,
            "metrics": {"temperature_c": 4.2, "humidity_pct": 71.5},
        }
        messages.append((f"stn-it-{i:03d}", json.dumps(payload, sort_keys=True)))
    messages.append((f"stn-it-{N_MESSAGES - 1:03d}", '{ "device_id": "stn-001", "temperature_c": '))
    return messages


def _produce(bootstrap: str, topic: str, messages: list[tuple[str, str]]) -> None:
    errors: list[KafkaError] = []

    def _on_delivery(err: KafkaError | None, _msg: Message) -> None:
        if err is not None:
            errors.append(err)

    producer = Producer(
        {"bootstrap.servers": bootstrap, "enable.idempotence": True, "acks": "all"}
    )
    for i, (key, payload) in enumerate(messages):
        producer.produce(
            topic,
            key=key.encode("utf-8"),
            value=payload.encode("utf-8"),
            partition=i % TEST_TOPIC_PARTITIONS,
            on_delivery=_on_delivery,
        )
    remaining = producer.flush(30)
    assert remaining == 0, f"{remaining} messages not delivered"
    assert not errors, f"delivery errors: {errors}"


def _run_once(spark: SparkSession, run: IntegrationRun) -> None:
    query = run_bronze_ingest(
        spark,
        run.settings,
        topic=run.topic,
        consumer_group=run.consumer_group,
        table_path=run.table_path,
        checkpoint_path=run.checkpoint_path,
        available_now=True,
    )
    assert query.awaitTermination(STREAM_TIMEOUT_S), "availableNow ingest did not finish"
    assert query.exception() is None


def test_kafka_to_bronze_rustfs_exactly_once(
    spark: SparkSession, integration_run: IntegrationRun
) -> None:
    run = integration_run
    messages = _deterministic_messages()
    _produce(run.settings.kafka_bootstrap_servers, run.topic, messages)

    # --- First run: everything lands exactly once ---------------------------
    _run_once(spark, run)
    table = spark.read.format("delta").load(run.table_path)
    rows = table.collect()

    assert table.schema == BRONZE_SCHEMA
    assert len(rows) == N_MESSAGES
    assert {r.kafka_topic for r in rows} == {run.topic}
    assert {r.kafka_key for r in rows} == {key for key, _ in messages}
    assert Counter(r.raw_payload for r in rows) == Counter(p for _, p in messages)
    assert all(r.kafka_timestamp is not None for r in rows)
    assert all(r.ingested_at is not None for r in rows)

    coords = [(r.kafka_partition, r.kafka_offset) for r in rows]
    assert len(set(coords)) == len(coords), "duplicate (partition, offset)"
    by_partition: dict[int, list[int]] = defaultdict(list)
    for partition, offset in coords:
        by_partition[partition].append(offset)
    assert set(by_partition) == set(range(TEST_TOPIC_PARTITIONS))
    for offsets in by_partition.values():
        assert sorted(offsets) == list(range(len(offsets)))

    delta = DeltaTable.forPath(spark, run.table_path)
    version_after_first = delta.history(1).collect()[0].version
    assert any(h.operation == "STREAMING UPDATE" for h in delta.history().collect())

    # --- Re-run with no new messages: checkpoint prevents duplicate appends --
    _run_once(spark, run)
    rerun = spark.read.format("delta").load(run.table_path)
    assert rerun.count() == N_MESSAGES
    assert rerun.select("kafka_partition", "kafka_offset").distinct().count() == N_MESSAGES
    assert delta.history(1).collect()[0].version == version_after_first
