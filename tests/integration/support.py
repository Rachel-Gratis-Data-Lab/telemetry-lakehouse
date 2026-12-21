"""Shared types/helpers for integration tests (importable as ``integration.support``)."""

from __future__ import annotations

from dataclasses import dataclass

from confluent_kafka import KafkaError, Message, Producer

from telemetry_lakehouse.bronze.config import BronzeSettings

TEST_TOPIC_PARTITIONS = 2


@dataclass(frozen=True)
class IntegrationRun:
    """Isolated per-test resources: topic, consumer group, RustFS prefix, checkpoint."""

    run_id: str
    settings: BronzeSettings
    topic: str
    consumer_group: str
    table_path: str
    checkpoint_path: str


def produce_messages(bootstrap: str, topic: str, messages: list[tuple[str, str | None]]) -> None:
    """Idempotently produce (key, payload) pairs round-robin across test partitions.

    A ``None`` payload produces a Kafka tombstone.
    """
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
            value=None if payload is None else payload.encode("utf-8"),
            partition=i % TEST_TOPIC_PARTITIONS,
            on_delivery=_on_delivery,
        )
    remaining = producer.flush(30)
    assert remaining == 0, f"{remaining} messages not delivered"
    assert not errors, f"delivery errors: {errors}"
