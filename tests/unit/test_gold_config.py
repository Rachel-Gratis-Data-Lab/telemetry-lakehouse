"""GoldSettings, Gold Spark conf and Silver change-feed source options (no Spark)."""

from __future__ import annotations

import pytest
from pydantic import ValidationError

from telemetry_lakehouse.gold.config import (
    REQUIRED_ENV,
    GoldSettings,
    build_gold_spark_conf,
    silver_cdf_source_options,
)
from telemetry_lakehouse.storage import STORAGE_ENV_FIELDS, delta_s3a_spark_conf

from .sentinels import GOLD_ENV


def test_settings_compose_storage_and_gold_fields() -> None:
    settings = GoldSettings.from_env(GOLD_ENV)
    assert settings.storage.rustfs_bucket == "sentinel-bucket"
    assert settings.spark_master == "local[2]"
    assert settings.spark_max_files_per_trigger == 10
    assert set(REQUIRED_ENV) == {*STORAGE_ENV_FIELDS, "SPARK_MASTER", "SPARK_MAX_FILES_PER_TRIGGER"}


@pytest.mark.parametrize("name", sorted(GOLD_ENV))
def test_each_missing_variable_is_named(name: str) -> None:
    env = {k: v for k, v in GOLD_ENV.items() if k != name}
    with pytest.raises(ValueError, match=name):
        GoldSettings.from_env(env)


@pytest.mark.parametrize("value", ["0", "-1", "many"])
def test_invalid_max_files_per_trigger_rejected(value: str) -> None:
    with pytest.raises(ValidationError):
        GoldSettings.from_env({**GOLD_ENV, "SPARK_MAX_FILES_PER_TRIGGER": value})


def test_source_options_read_the_change_feed_with_backpressure() -> None:
    options = silver_cdf_source_options(GoldSettings.from_env(GOLD_ENV))
    assert options == {"readChangeFeed": "true", "maxFilesPerTrigger": "10"}


def test_gold_conf_extends_shared_conf_with_utc() -> None:
    settings = GoldSettings.from_env(GOLD_ENV)
    conf = build_gold_spark_conf(settings)
    assert conf["spark.sql.session.timeZone"] == "UTC"
    assert conf["spark.databricks.delta.schema.autoMerge.enabled"] == "false"
    assert delta_s3a_spark_conf(settings.storage).items() <= conf.items()
