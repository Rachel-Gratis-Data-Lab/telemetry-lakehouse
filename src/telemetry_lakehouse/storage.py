"""Shared storage settings: RustFS (S3A) object store, Delta conf, table layout, checkpoints.

Every layer (Bronze, Silver, ...) composes ``StorageSettings`` and builds its
Spark conf on top of ``delta_s3a_spark_conf``. Nothing sensitive has a default
in code: a missing environment variable is a hard error naming it.
"""

from __future__ import annotations

import os
from collections.abc import Iterable, Mapping
from enum import StrEnum
from urllib.parse import urlparse

from pydantic import BaseModel, ConfigDict, SecretStr

# Must match the Hadoop version bundled with PySpark 3.5.x.
HADOOP_AWS_VERSION = "3.3.4"

# Env var name -> StorageSettings field name.
STORAGE_ENV_FIELDS: dict[str, str] = {
    "RUSTFS_ENDPOINT": "rustfs_endpoint",
    "RUSTFS_ACCESS_KEY": "rustfs_access_key",
    "RUSTFS_SECRET_KEY": "rustfs_secret_key",
    "RUSTFS_BUCKET": "rustfs_bucket",
    "AWS_REGION": "aws_region",
    "SPARK_CHECKPOINT_DIR": "spark_checkpoint_dir",
}


class TableLayout(StrEnum):
    """Delta table prefixes inside the bucket; also each query's checkpoint subdirectory."""

    BRONZE = "bronze/telemetry_raw"
    SILVER = "silver/telemetry"
    DLQ = "dlq/telemetry"
    GOLD = "gold/telemetry_hourly"


def require_env(
    names: Iterable[str], env: Mapping[str, str] | None = None, *, purpose: str
) -> dict[str, str]:
    """Return stripped values for ``names`` from ``env`` (defaults to ``os.environ``).

    Raises ``ValueError`` naming every missing or empty variable.
    """
    source: Mapping[str, str] = os.environ if env is None else env
    wanted = list(names)
    missing = [name for name in wanted if not source.get(name, "").strip()]
    if missing:
        raise ValueError(
            f"Missing required environment variable(s) for {purpose}: " + ", ".join(missing)
        )
    return {name: source[name].strip() for name in wanted}


class StorageSettings(BaseModel):
    """Validated, immutable object-store and checkpoint settings."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    rustfs_endpoint: str
    rustfs_access_key: SecretStr
    rustfs_secret_key: SecretStr
    rustfs_bucket: str
    aws_region: str
    spark_checkpoint_dir: str

    @classmethod
    def from_values(cls, values: Mapping[str, str]) -> StorageSettings:
        """Build from an env-var-name -> value mapping (e.g. ``require_env`` output)."""
        return cls.model_validate(
            {field: values[name] for name, field in STORAGE_ENV_FIELDS.items()}
        )


def delta_s3a_spark_conf(storage: StorageSettings) -> dict[str, str]:
    """Delta Lake 3.x + S3A -> RustFS Spark configuration shared by every layer.

    Session-level schema auto-merge is always off; Silver scopes schema
    evolution to its MERGE statement instead.
    """
    scheme = urlparse(storage.rustfs_endpoint).scheme.lower()
    return {
        # Delta Lake 3.x
        "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension",
        "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        "spark.databricks.delta.schema.autoMerge.enabled": "false",
        # S3A -> RustFS (S3-compatible, path-style addressing)
        "spark.hadoop.fs.s3a.impl": "org.apache.hadoop.fs.s3a.S3AFileSystem",
        "spark.hadoop.fs.s3a.endpoint": storage.rustfs_endpoint,
        "spark.hadoop.fs.s3a.endpoint.region": storage.aws_region,
        "spark.hadoop.fs.s3a.path.style.access": "true",
        "spark.hadoop.fs.s3a.connection.ssl.enabled": "true" if scheme == "https" else "false",
        "spark.hadoop.fs.s3a.aws.credentials.provider": (
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"
        ),
        "spark.hadoop.fs.s3a.access.key": storage.rustfs_access_key.get_secret_value(),
        "spark.hadoop.fs.s3a.secret.key": storage.rustfs_secret_key.get_secret_value(),
    }


def s3a_packages() -> list[str]:
    """Maven coordinates for the S3A filesystem."""
    return [f"org.apache.hadoop:hadoop-aws:{HADOOP_AWS_VERSION}"]


def table_path(storage: StorageSettings, prefix: str) -> str:
    """S3A URI of a Delta table at ``prefix`` in the RustFS bucket."""
    return f"s3a://{storage.rustfs_bucket}/{prefix.strip('/')}"


def checkpoint_path(storage: StorageSettings, name: str) -> str:
    """Streaming checkpoint location ``name`` rooted at ``SPARK_CHECKPOINT_DIR``."""
    return f"{storage.spark_checkpoint_dir.rstrip('/')}/{name.strip('/')}"
