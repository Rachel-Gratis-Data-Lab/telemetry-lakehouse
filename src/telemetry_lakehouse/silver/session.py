"""SparkSession factory for Silver promotion (Delta + S3A; no Kafka)."""

from __future__ import annotations

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

from telemetry_lakehouse.silver.config import SilverSettings, build_silver_spark_conf
from telemetry_lakehouse.storage import s3a_packages


def build_spark_session(
    settings: SilverSettings,
    *,
    app_name: str = "telemetry-lakehouse-silver",
    with_s3a: bool = True,
    extra_conf: dict[str, str] | None = None,
) -> SparkSession:
    """Build (or reuse) a Delta-enabled SparkSession configured from ``settings``."""
    builder = SparkSession.builder.appName(app_name).master(settings.spark_master)
    conf = {**build_silver_spark_conf(settings), **(extra_conf or {})}
    for key, value in conf.items():
        builder = builder.config(key, value)
    packages = s3a_packages() if with_s3a else []
    spark: SparkSession = configure_spark_with_delta_pip(
        builder, extra_packages=packages
    ).getOrCreate()
    return spark
