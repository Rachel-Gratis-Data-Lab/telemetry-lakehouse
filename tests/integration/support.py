"""Shared types/constants for integration tests (importable as ``integration.support``)."""

from __future__ import annotations

from dataclasses import dataclass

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
