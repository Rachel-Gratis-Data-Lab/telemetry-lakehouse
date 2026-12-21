"""Environment-driven configuration for Gold rollups.

Object-store and checkpoint settings come from ``telemetry_lakehouse.storage``;
this module adds the Spark master and the Silver change-feed backpressure knob.
"""

from __future__ import annotations

from collections.abc import Mapping

from pydantic import BaseModel, ConfigDict, PositiveInt

from telemetry_lakehouse.storage import (
    STORAGE_ENV_FIELDS,
    StorageSettings,
    delta_s3a_spark_conf,
    require_env,
)

# Gold-specific env var name -> GoldSettings field name.
GOLD_ENV_FIELDS: dict[str, str] = {
    "SPARK_MASTER": "spark_master",
    "SPARK_MAX_FILES_PER_TRIGGER": "spark_max_files_per_trigger",
}

# Every variable the Gold job requires.
REQUIRED_ENV: tuple[str, ...] = (*STORAGE_ENV_FIELDS, *GOLD_ENV_FIELDS)


class GoldSettings(BaseModel):
    """Validated, immutable runtime settings for Gold rollups."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    storage: StorageSettings
    spark_master: str
    spark_max_files_per_trigger: PositiveInt

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> GoldSettings:
        """Build settings from ``env`` (defaults to ``os.environ``).

        Raises ``ValueError`` naming every missing or empty variable.
        """
        values = require_env(REQUIRED_ENV, env, purpose="Gold rollups")
        return cls.model_validate(
            {
                "storage": StorageSettings.from_values(values),
                **{field: values[name] for name, field in GOLD_ENV_FIELDS.items()},
            }
        )


def build_gold_spark_conf(settings: GoldSettings) -> dict[str, str]:
    """Shared Delta/S3A conf plus a UTC session zone (hourly windows are UTC hours)."""
    return {
        **delta_s3a_spark_conf(settings.storage),
        "spark.sql.session.timeZone": "UTC",
    }


def silver_cdf_source_options(settings: GoldSettings) -> dict[str, str]:
    """Delta streaming-source options: Silver's Change Data Feed, with backpressure."""
    return {
        "readChangeFeed": "true",
        "maxFilesPerTrigger": str(settings.spark_max_files_per_trigger),
    }
