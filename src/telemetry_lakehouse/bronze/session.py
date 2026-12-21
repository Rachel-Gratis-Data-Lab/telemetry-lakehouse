"""SparkSession factory for the Bronze ingest (Delta + Kafka source + S3A)."""

from __future__ import annotations

import pyspark
from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

from telemetry_lakehouse.bronze.config import BronzeSettings
from telemetry_lakehouse.storage import delta_s3a_spark_conf, s3a_packages


def kafka_s3a_packages() -> list[str]:
    """Maven coordinates for the Kafka source and S3A filesystem."""
    return [
        f"org.apache.spark:spark-sql-kafka-0-10_2.12:{pyspark.__version__}",
        *s3a_packages(),
    ]


def build_spark_session(
    settings: BronzeSettings,
    *,
    app_name: str = "telemetry-lakehouse-bronze",
    with_kafka_s3a: bool = True,
    extra_conf: dict[str, str] | None = None,
) -> SparkSession:
    """Build (or reuse) a Delta-enabled SparkSession configured from ``settings``."""
    builder = SparkSession.builder.appName(app_name).master(settings.spark_master)
    conf = {**delta_s3a_spark_conf(settings.storage), **(extra_conf or {})}
    for key, value in conf.items():
        builder = builder.config(key, value)
    packages = kafka_s3a_packages() if with_kafka_s3a else []
    spark: SparkSession = configure_spark_with_delta_pip(
        builder, extra_packages=packages
    ).getOrCreate()
    return spark
