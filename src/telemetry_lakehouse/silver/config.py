"""Environment-driven configuration for Silver promotion + DLQ quarantine.

Object-store and checkpoint settings come from ``telemetry_lakehouse.storage``;
this module adds the Spark master, the Bronze-source backpressure knob and the
Silver-only SQL conf.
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

# Silver-specific env var name -> SilverSettings field name.
SILVER_ENV_FIELDS: dict[str, str] = {
    "SPARK_MASTER": "spark_master",
    "SPARK_MAX_FILES_PER_TRIGGER": "spark_max_files_per_trigger",
}

# Every variable Silver promotion requires.
REQUIRED_ENV: tuple[str, ...] = (*STORAGE_ENV_FIELDS, *SILVER_ENV_FIELDS)

# Session SQL conf the Silver job depends on. Runtime-settable, so
# ``run_silver_pipeline`` applies it to whatever session it is given.
# - LAST_WIN: a payload with duplicate JSON keys (or a map_concat key
#   collision in extra_metrics) must not throw and kill the stream.
SILVER_SQL_CONF: dict[str, str] = {
    "spark.sql.mapKeyDedupPolicy": "LAST_WIN",
}


class SilverSettings(BaseModel):
    """Validated, immutable runtime settings for Silver promotion."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    storage: StorageSettings
    spark_master: str
    spark_max_files_per_trigger: PositiveInt

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> SilverSettings:
        """Build settings from ``env`` (defaults to ``os.environ``).

        Raises ``ValueError`` naming every missing or empty variable.
        """
        values = require_env(REQUIRED_ENV, env, purpose="Silver promotion")
        return cls.model_validate(
            {
                "storage": StorageSettings.from_values(values),
                **{field: values[name] for name, field in SILVER_ENV_FIELDS.items()},
            }
        )


def build_silver_spark_conf(settings: SilverSettings) -> dict[str, str]:
    """Shared Delta/S3A conf plus Silver's UTC session zone and ``SILVER_SQL_CONF``.

    Session-level schema auto-merge stays **off**: schema evolution is scoped
    to the Silver MERGE statement itself (``withSchemaEvolution()``).
    """
    return {
        **delta_s3a_spark_conf(settings.storage),
        "spark.sql.session.timeZone": "UTC",
        **SILVER_SQL_CONF,
    }


def bronze_source_options(settings: SilverSettings) -> dict[str, str]:
    """Delta streaming-source options for reading Bronze (backpressure guard)."""
    return {"maxFilesPerTrigger": str(settings.spark_max_files_per_trigger)}
