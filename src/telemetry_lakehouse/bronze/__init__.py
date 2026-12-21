"""Bronze layer: strict, append-only raw Kafka telemetry landing zone.

Schemas live in ``telemetry_lakehouse.contracts``; storage settings in
``telemetry_lakehouse.storage``.
"""

from telemetry_lakehouse.bronze.config import BronzeSettings, kafka_source_options
from telemetry_lakehouse.bronze.ingest import (
    ensure_bronze_table,
    read_kafka_stream,
    run_bronze_ingest,
    transform_to_bronze,
    write_bronze_stream,
)

__all__ = [
    "BronzeSettings",
    "ensure_bronze_table",
    "kafka_source_options",
    "read_kafka_stream",
    "run_bronze_ingest",
    "transform_to_bronze",
    "write_bronze_stream",
]
