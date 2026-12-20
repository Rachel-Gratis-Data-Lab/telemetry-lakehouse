"""Config wiring: every endpoint/knob comes from env vars, nothing hardcoded."""

from __future__ import annotations

import ast
from pathlib import Path

import pytest
from pydantic import ValidationError

import telemetry_lakehouse.bronze as bronze_pkg
from telemetry_lakehouse.bronze.config import (
    ENV_FIELDS,
    BronzeSettings,
    bronze_checkpoint_path,
    bronze_table_path,
    build_spark_conf,
    kafka_source_options,
)

SENTINEL_ENV: dict[str, str] = {
    "RUSTFS_ENDPOINT": "http://sentinel-rustfs:1234",
    "RUSTFS_ACCESS_KEY": "sentinel-access-key",
    "RUSTFS_SECRET_KEY": "sentinel-secret-key",
    "RUSTFS_BUCKET": "sentinel-bucket",
    "AWS_REGION": "sentinel-region-1",
    "KAFKA_BOOTSTRAP_SERVERS": "sentinel-kafka:19092",
    "KAFKA_TELEMETRY_TOPIC": "sentinel.topic",
    "KAFKA_CONSUMER_GROUP": "sentinel-group",
    "KAFKA_MAX_OFFSETS_PER_TRIGGER": "777",
    "SPARK_MASTER": "local[2]",
    "SPARK_CHECKPOINT_DIR": "/sentinel/checkpoints",
}

BRONZE_SRC_DIR = Path(bronze_pkg.__file__).parent


@pytest.fixture()
def env_settings(monkeypatch: pytest.MonkeyPatch) -> BronzeSettings:
    for name, value in SENTINEL_ENV.items():
        monkeypatch.setenv(name, value)
    return BronzeSettings.from_env()


def test_sentinel_env_covers_every_required_var() -> None:
    assert set(SENTINEL_ENV) == set(ENV_FIELDS)


def test_spark_conf_wires_rustfs_from_env(env_settings: BronzeSettings) -> None:
    conf = build_spark_conf(env_settings)

    assert conf["spark.hadoop.fs.s3a.endpoint"] == "http://sentinel-rustfs:1234"
    assert conf["spark.hadoop.fs.s3a.path.style.access"] == "true"
    assert conf["spark.hadoop.fs.s3a.connection.ssl.enabled"] == "false"
    assert conf["spark.hadoop.fs.s3a.endpoint.region"] == "sentinel-region-1"
    assert conf["spark.hadoop.fs.s3a.access.key"] == "sentinel-access-key"
    assert conf["spark.hadoop.fs.s3a.secret.key"] == "sentinel-secret-key"
    assert conf["spark.databricks.delta.schema.autoMerge.enabled"] == "false"


def test_https_endpoint_enables_ssl(monkeypatch: pytest.MonkeyPatch) -> None:
    for name, value in SENTINEL_ENV.items():
        monkeypatch.setenv(name, value)
    monkeypatch.setenv("RUSTFS_ENDPOINT", "https://sentinel-rustfs:1234")
    conf = build_spark_conf(BronzeSettings.from_env())
    assert conf["spark.hadoop.fs.s3a.connection.ssl.enabled"] == "true"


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


def test_paths_rooted_in_env(env_settings: BronzeSettings) -> None:
    assert bronze_table_path(env_settings) == "s3a://sentinel-bucket/bronze/telemetry_raw"
    assert bronze_checkpoint_path(env_settings).startswith("/sentinel/checkpoints/")


@pytest.mark.parametrize("missing", sorted(ENV_FIELDS))
def test_missing_env_var_is_named(missing: str) -> None:
    env = {k: v for k, v in SENTINEL_ENV.items() if k != missing}
    with pytest.raises(ValueError, match=missing):
        BronzeSettings.from_env(env)


def test_non_positive_max_offsets_rejected() -> None:
    env = {**SENTINEL_ENV, "KAFKA_MAX_OFFSETS_PER_TRIGGER": "0"}
    with pytest.raises(ValidationError):
        BronzeSettings.from_env(env)


def test_secrets_hidden_from_repr(env_settings: BronzeSettings) -> None:
    rendered = repr(env_settings) + str(env_settings)
    assert "sentinel-secret-key" not in rendered
    assert "sentinel-access-key" not in rendered


def _string_constants(path: Path) -> set[str]:
    tree = ast.parse(path.read_text(encoding="utf-8"))
    return {
        node.value
        for node in ast.walk(tree)
        if isinstance(node, ast.Constant) and isinstance(node.value, str)
    }


def test_no_hardcoded_credentials_or_endpoints_in_bronze_source() -> None:
    forbidden_exact = {"test", "rustfsadmin", "telemetry-lakehouse", "telemetry.raw"}
    forbidden_substrings = ("rustfsadmin", "localhost", "127.0.0.1", ":9000", ":9092")
    sources = sorted(BRONZE_SRC_DIR.glob("*.py"))
    assert sources, "no bronze sources found"
    for path in sources:
        constants = _string_constants(path)
        assert not constants & forbidden_exact, f"{path.name}: {constants & forbidden_exact}"
        for literal in constants:
            for bad in forbidden_substrings:
                assert bad not in literal, f"{path.name}: hardcoded {bad!r} in {literal!r}"
