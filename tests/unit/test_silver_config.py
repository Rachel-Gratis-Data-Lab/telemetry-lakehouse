"""Silver config wiring: storage composition, backpressure, Silver-only conf."""

from __future__ import annotations

import pytest
from pydantic import ValidationError

from telemetry_lakehouse.silver.config import (
    REQUIRED_ENV,
    SilverSettings,
    bronze_source_options,
    build_silver_spark_conf,
)

from .sentinels import SECRET_VALUES, SILVER_ENV


@pytest.fixture()
def settings() -> SilverSettings:
    return SilverSettings.from_env(SILVER_ENV)


def test_sentinel_env_covers_every_required_var() -> None:
    assert set(SILVER_ENV) == set(REQUIRED_ENV)


def test_from_env_reads_os_environ(monkeypatch: pytest.MonkeyPatch) -> None:
    for name, value in SILVER_ENV.items():
        monkeypatch.setenv(name, value)
    monkeypatch.setenv("SPARK_MAX_FILES_PER_TRIGGER", "7")
    settings = SilverSettings.from_env()
    assert settings.spark_max_files_per_trigger == 7
    assert settings.storage.rustfs_bucket == "sentinel-bucket"


def test_max_files_per_trigger_flows_into_source_options(settings: SilverSettings) -> None:
    assert bronze_source_options(settings) == {"maxFilesPerTrigger": "10"}


def test_spark_conf_extends_shared_storage_conf(settings: SilverSettings) -> None:
    conf = build_silver_spark_conf(settings)
    assert conf["spark.hadoop.fs.s3a.endpoint"] == "http://sentinel-rustfs:1234"
    # Session auto-merge stays off; evolution is per-MERGE (withSchemaEvolution).
    assert conf["spark.databricks.delta.schema.autoMerge.enabled"] == "false"
    assert conf["spark.sql.mapKeyDedupPolicy"] == "LAST_WIN"
    assert conf["spark.sql.session.timeZone"] == "UTC"
    assert not any("stateStore" in key for key in conf), "Silver is stateless"


@pytest.mark.parametrize("missing", sorted(REQUIRED_ENV))
def test_missing_env_var_is_named(missing: str) -> None:
    env = {k: v for k, v in SILVER_ENV.items() if k != missing}
    with pytest.raises(ValueError, match=f"Silver promotion: .*{missing}"):
        SilverSettings.from_env(env)


@pytest.mark.parametrize("bad", ["0", "-1", "ten"])
def test_invalid_max_files_rejected(bad: str) -> None:
    with pytest.raises(ValidationError):
        SilverSettings.from_env({**SILVER_ENV, "SPARK_MAX_FILES_PER_TRIGGER": bad})


def test_secrets_hidden_from_repr(settings: SilverSettings) -> None:
    rendered = repr(settings) + str(settings)
    for secret in SECRET_VALUES:
        assert secret not in rendered
