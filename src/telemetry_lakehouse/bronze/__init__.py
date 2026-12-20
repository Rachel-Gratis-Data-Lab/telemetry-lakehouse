"""Bronze layer: strict, append-only raw Kafka telemetry landing zone."""

from telemetry_lakehouse.bronze.config import (
    BronzeSettings,
    bronze_checkpoint_path,
    bronze_table_path,
    build_spark_conf,
    kafka_source_options,
)
from telemetry_lakehouse.bronze.ingest import (
    ensure_bronze_table,
    read_kafka_stream,
    run_bronze_ingest,
    transform_to_bronze,
    write_bronze_stream,
)
from telemetry_lakehouse.bronze.schema import BRONZE_SCHEMA, KAFKA_SOURCE_SCHEMA

__all__ = [
    "BRONZE_SCHEMA",
    "KAFKA_SOURCE_SCHEMA",
    "BronzeSettings",
    "bronze_checkpoint_path",
    "bronze_table_path",
    "build_spark_conf",
    "ensure_bronze_table",
    "kafka_source_options",
    "read_kafka_stream",
    "run_bronze_ingest",
    "transform_to_bronze",
    "write_bronze_stream",
]
