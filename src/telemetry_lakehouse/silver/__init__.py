"""Silver layer: parse/validate Bronze, MERGE into Silver, quarantine to the DLQ."""

from telemetry_lakehouse.silver.config import (
    SilverSettings,
    bronze_source_options,
    build_silver_spark_conf,
)
from telemetry_lakehouse.silver.merge import (
    ensure_dlq_table,
    ensure_silver_table,
    make_batch_handler,
    merge_dlq,
    merge_silver,
)
from telemetry_lakehouse.silver.pipeline import read_bronze_stream, run_silver_pipeline
from telemetry_lakehouse.silver.transform import (
    classify,
    dedup_latest,
    parse_bronze,
    to_dlq,
    to_silver,
)

__all__ = [
    "SilverSettings",
    "bronze_source_options",
    "build_silver_spark_conf",
    "classify",
    "dedup_latest",
    "ensure_dlq_table",
    "ensure_silver_table",
    "make_batch_handler",
    "merge_dlq",
    "merge_silver",
    "parse_bronze",
    "read_bronze_stream",
    "run_silver_pipeline",
    "to_dlq",
    "to_silver",
]
