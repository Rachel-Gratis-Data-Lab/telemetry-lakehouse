"""SparkSession factory for the Bronze ingest."""

from __future__ import annotations

import pyspark
from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

from telemetry_lakehouse.bronze.config import BronzeSettings, build_spark_conf

# Must match the Hadoop version bundled with PySpark 3.5.x.
HADOOP_AWS_VERSION = "3.3.4"


def kafka_s3a_packages() -> list[str]:
    """Maven coordinates for the Kafka source and S3A filesystem."""
    return [
        f"org.apache.spark:spark-sql-kafka-0-10_2.12:{pyspark.__version__}",
        f"org.apache.hadoop:hadoop-aws:{HADOOP_AWS_VERSION}",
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
    conf = {**build_spark_conf(settings), **(extra_conf or {})}
    for key, value in conf.items():
        builder = builder.config(key, value)
    packages = kafka_s3a_packages() if with_kafka_s3a else []
    spark: SparkSession = configure_spark_with_delta_pip(
        builder, extra_packages=packages
    ).getOrCreate()
    return spark
