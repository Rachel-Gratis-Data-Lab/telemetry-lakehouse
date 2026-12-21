"""Environment-driven configuration for the Bronze ingest.

Object-store and checkpoint settings come from ``telemetry_lakehouse.storage``;
this module adds the Kafka source and Spark master. Every value is read from
environment variables (see ``.env.example``); a missing variable is a hard error.
"""

from __future__ import annotations

from collections.abc import Mapping

from pydantic import BaseModel, ConfigDict, PositiveInt

from telemetry_lakehouse.storage import STORAGE_ENV_FIELDS, StorageSettings, require_env

# Bronze-specific env var name -> BronzeSettings field name.
BRONZE_ENV_FIELDS: dict[str, str] = {
    "KAFKA_BOOTSTRAP_SERVERS": "kafka_bootstrap_servers",
    "KAFKA_TELEMETRY_TOPIC": "kafka_topic",
    "KAFKA_CONSUMER_GROUP": "kafka_consumer_group",
    "KAFKA_MAX_OFFSETS_PER_TRIGGER": "kafka_max_offsets_per_trigger",
    "SPARK_MASTER": "spark_master",
}

# Every variable the Bronze ingest requires.
REQUIRED_ENV: tuple[str, ...] = (*STORAGE_ENV_FIELDS, *BRONZE_ENV_FIELDS)


class BronzeSettings(BaseModel):
    """Validated, immutable runtime settings for the Bronze ingest."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    storage: StorageSettings
    kafka_bootstrap_servers: str
    kafka_topic: str
    kafka_consumer_group: str
    kafka_max_offsets_per_trigger: PositiveInt
    spark_master: str

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> BronzeSettings:
        """Build settings from ``env`` (defaults to ``os.environ``).

        Raises ``ValueError`` naming every missing or empty variable.
        """
        values = require_env(REQUIRED_ENV, env, purpose="Bronze ingest")
        return cls.model_validate(
            {
                "storage": StorageSettings.from_values(values),
                **{field: values[name] for name, field in BRONZE_ENV_FIELDS.items()},
            }
        )


def kafka_source_options(
    settings: BronzeSettings,
    *,
    topic: str | None = None,
    consumer_group: str | None = None,
    starting_offsets: str = "earliest",
) -> dict[str, str]:
    """Options for Spark's ``kafka`` streaming source.

    ``maxOffsetsPerTrigger`` is the backpressure guard. ``failOnDataLoss`` is
    explicit: if retention deletes offsets we have not ingested, fail loudly.
    Offsets are tracked in the Spark checkpoint; ``kafka.group.id`` only names
    the consumer for broker-side observability/ACLs.
    """
    return {
        "kafka.bootstrap.servers": settings.kafka_bootstrap_servers,
        "subscribe": topic or settings.kafka_topic,
        "kafka.group.id": consumer_group or settings.kafka_consumer_group,
        "maxOffsetsPerTrigger": str(settings.kafka_max_offsets_per_trigger),
        "startingOffsets": starting_offsets,
        "failOnDataLoss": "true",
    }
