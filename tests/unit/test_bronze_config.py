"""Bronze config wiring: storage composition, Kafka options, fail-fast env."""

from __future__ import annotations

import pytest
from pydantic import ValidationError

from telemetry_lakehouse.bronze.config import (
    REQUIRED_ENV,
    BronzeSettings,
    kafka_source_options,
)

from .sentinels import BRONZE_ENV, SECRET_VALUES


@pytest.fixture()
def env_settings(monkeypatch: pytest.MonkeyPatch) -> BronzeSettings:
    for name, value in BRONZE_ENV.items():
        monkeypatch.setenv(name, value)
    return BronzeSettings.from_env()


def test_sentinel_env_covers_every_required_var() -> None:
    assert set(BRONZE_ENV) == set(REQUIRED_ENV)


def test_storage_settings_are_composed(env_settings: BronzeSettings) -> None:
    assert env_settings.storage.rustfs_endpoint == "http://sentinel-rustfs:1234"
    assert env_settings.storage.rustfs_bucket == "sentinel-bucket"
    assert env_settings.storage.spark_checkpoint_dir == "/sentinel/checkpoints"
    assert env_settings.spark_master == "local[2]"


def test_kafka_options_wire_env_and_backpressure(env_settings: BronzeSettings) -> None:
    opts = kafka_source_options(env_settings)

    assert opts["kafka.bootstrap.servers"] == "sentinel-kafka:19092"
    assert opts["subscribe"] == "sentinel.topic"
    assert opts["kafka.group.id"] == "sentinel-group"
    assert opts["maxOffsetsPerTrigger"] == "777"
    assert opts["failOnDataLoss"] == "true"
    assert opts["startingOffsets"] == "earliest"


def test_kafka_options_overrides(env_settings: BronzeSettings) -> None:
    opts = kafka_source_options(env_settings, topic="it.topic", consumer_group="it-group")
    assert opts["subscribe"] == "it.topic"
    assert opts["kafka.group.id"] == "it-group"
    assert opts["maxOffsetsPerTrigger"] == "777"


@pytest.mark.parametrize("missing", sorted(REQUIRED_ENV))
def test_missing_env_var_is_named(missing: str) -> None:
    env = {k: v for k, v in BRONZE_ENV.items() if k != missing}
    with pytest.raises(ValueError, match=f"Bronze ingest: .*{missing}"):
        BronzeSettings.from_env(env)


def test_non_positive_max_offsets_rejected() -> None:
    env = {**BRONZE_ENV, "KAFKA_MAX_OFFSETS_PER_TRIGGER": "0"}
    with pytest.raises(ValidationError):
        BronzeSettings.from_env(env)


def test_secrets_hidden_from_repr(env_settings: BronzeSettings) -> None:
    rendered = repr(env_settings) + str(env_settings)
    for secret in SECRET_VALUES:
        assert secret not in rendered
