"""Environment-driven configuration for the Bronze ingest.

Every endpoint, credential, and tuning knob is read from environment variables
(see ``.env.example``). Nothing sensitive has a default in code: a missing
variable is a hard error.
"""

from __future__ import annotations

import os
from collections.abc import Mapping
from urllib.parse import urlparse

from pydantic import BaseModel, ConfigDict, PositiveInt, SecretStr

DEFAULT_BRONZE_TABLE_PREFIX = "bronze/telemetry_raw"
DEFAULT_BRONZE_CHECKPOINT_NAME = "bronze/telemetry_raw"

# Env var name -> BronzeSettings field name.
ENV_FIELDS: dict[str, str] = {
    "RUSTFS_ENDPOINT": "rustfs_endpoint",
    "RUSTFS_ACCESS_KEY": "rustfs_access_key",
    "RUSTFS_SECRET_KEY": "rustfs_secret_key",
    "RUSTFS_BUCKET": "rustfs_bucket",
    "AWS_REGION": "aws_region",
    "KAFKA_BOOTSTRAP_SERVERS": "kafka_bootstrap_servers",
    "KAFKA_TELEMETRY_TOPIC": "kafka_topic",
    "KAFKA_CONSUMER_GROUP": "kafka_consumer_group",
    "KAFKA_MAX_OFFSETS_PER_TRIGGER": "kafka_max_offsets_per_trigger",
    "SPARK_MASTER": "spark_master",
    "SPARK_CHECKPOINT_DIR": "spark_checkpoint_dir",
}


class BronzeSettings(BaseModel):
    """Validated, immutable runtime settings for the Bronze ingest."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    rustfs_endpoint: str
    rustfs_access_key: SecretStr
    rustfs_secret_key: SecretStr
    rustfs_bucket: str
    aws_region: str
    kafka_bootstrap_servers: str
    kafka_topic: str
    kafka_consumer_group: str
    kafka_max_offsets_per_trigger: PositiveInt
    spark_master: str
    spark_checkpoint_dir: str

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> BronzeSettings:
        """Build settings from ``env`` (defaults to ``os.environ``).

        Raises ``ValueError`` naming every missing or empty variable.
        """
        source: Mapping[str, str] = os.environ if env is None else env
        missing = [name for name in ENV_FIELDS if not source.get(name, "").strip()]
        if missing:
            raise ValueError(
                "Missing required environment variable(s) for Bronze ingest: "
                + ", ".join(missing)
            )
        values = {field: source[name].strip() for name, field in ENV_FIELDS.items()}
        return cls.model_validate(values)


def build_spark_conf(settings: BronzeSettings) -> dict[str, str]:
    """Spark/Delta/S3A configuration for writing Delta tables to RustFS."""
    scheme = urlparse(settings.rustfs_endpoint).scheme.lower()
    return {
        # Delta Lake 3.x
        "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension",
        "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        # Bronze is strict: never auto-evolve the table schema.
        "spark.databricks.delta.schema.autoMerge.enabled": "false",
        # S3A -> RustFS (S3-compatible, path-style addressing)
        "spark.hadoop.fs.s3a.impl": "org.apache.hadoop.fs.s3a.S3AFileSystem",
        "spark.hadoop.fs.s3a.endpoint": settings.rustfs_endpoint,
        "spark.hadoop.fs.s3a.endpoint.region": settings.aws_region,
        "spark.hadoop.fs.s3a.path.style.access": "true",
        "spark.hadoop.fs.s3a.connection.ssl.enabled": "true" if scheme == "https" else "false",
        "spark.hadoop.fs.s3a.aws.credentials.provider": (
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"
        ),
        "spark.hadoop.fs.s3a.access.key": settings.rustfs_access_key.get_secret_value(),
        "spark.hadoop.fs.s3a.secret.key": settings.rustfs_secret_key.get_secret_value(),
    }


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


def bronze_table_path(settings: BronzeSettings, prefix: str = DEFAULT_BRONZE_TABLE_PREFIX) -> str:
    """S3A URI of the Bronze Delta table in the RustFS bucket."""
    return f"s3a://{settings.rustfs_bucket}/{prefix.strip('/')}"


def bronze_checkpoint_path(
    settings: BronzeSettings, name: str = DEFAULT_BRONZE_CHECKPOINT_NAME
) -> str:
    """Checkpoint location rooted at ``SPARK_CHECKPOINT_DIR``."""
    return f"{settings.spark_checkpoint_dir.rstrip('/')}/{name.strip('/')}"
