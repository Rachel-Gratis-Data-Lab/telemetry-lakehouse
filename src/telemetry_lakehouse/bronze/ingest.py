"""Kafka -> Bronze Delta Lake raw telemetry ingest (PySpark Structured Streaming).

Bronze contract:
- Strict ``BRONZE_SCHEMA`` on the Kafka envelope; no ``mergeSchema`` here.
- Payload preserved verbatim (UTF-8 string) in ``raw_payload``; never parsed.
- Append-only writes with checkpointing for exactly-once replay.
- Backpressure via ``maxOffsetsPerTrigger``.
- Native PySpark expressions only (no Python UDFs, no SQL strings).
"""

from __future__ import annotations

import argparse

from delta.tables import DeltaTable
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQuery
from pyspark.sql.types import DataType, IntegerType, LongType, StringType, TimestampType

from telemetry_lakehouse import storage
from telemetry_lakehouse.bronze.config import BronzeSettings, kafka_source_options
from telemetry_lakehouse.contracts.schemas import BRONZE_SCHEMA
from telemetry_lakehouse.storage import TableLayout

# Kafka never emits null topic/partition/offset; Spark's source just declares
# them nullable. ``coalesce`` with a sentinel is the PySpark-native way to
# narrow nullability to match BRONZE_SCHEMA. A sentinel can never appear for
# real Kafka records; an offset of -1 would be an obvious anomaly if it did.
_SENTINEL_TOPIC = ""
_SENTINEL_PARTITION = -1
_SENTINEL_OFFSET = -1


def read_kafka_stream(
    spark: SparkSession,
    settings: BronzeSettings,
    *,
    topic: str | None = None,
    consumer_group: str | None = None,
    starting_offsets: str = "earliest",
) -> DataFrame:
    """Streaming DataFrame over the telemetry Kafka topic."""
    options = kafka_source_options(
        settings,
        topic=topic,
        consumer_group=consumer_group,
        starting_offsets=starting_offsets,
    )
    return spark.readStream.format("kafka").options(**options).load()


def _non_null(column: Column, data_type: DataType, sentinel: object) -> Column:
    """Cast ``column`` and narrow it to non-nullable via a sentinel fallback."""
    return F.coalesce(column.cast(data_type), F.lit(sentinel).cast(data_type))


def transform_to_bronze(kafka_df: DataFrame) -> DataFrame:
    """Map a Kafka-shaped DataFrame to the strict Bronze envelope.

    Pure projection: one output row per input row, payload bytes untouched
    (binary -> string cast is a byte-preserving UTF-8 reinterpretation; a null
    tombstone value stays null).
    """
    return kafka_df.select(
        F.col("key").cast(StringType()).alias("kafka_key"),
        F.col("value").cast(StringType()).alias("raw_payload"),
        _non_null(F.col("topic"), StringType(), _SENTINEL_TOPIC).alias("kafka_topic"),
        _non_null(F.col("partition"), IntegerType(), _SENTINEL_PARTITION).alias(
            "kafka_partition"
        ),
        _non_null(F.col("offset"), LongType(), _SENTINEL_OFFSET).alias("kafka_offset"),
        F.col("timestamp").cast(TimestampType()).alias("kafka_timestamp"),
        F.current_timestamp().alias("ingested_at"),
    )


def ensure_bronze_table(spark: SparkSession, table_path: str) -> None:
    """Create the Bronze Delta table with the explicit schema if it is absent."""
    (
        DeltaTable.createIfNotExists(spark)
        .location(table_path)
        .addColumns(BRONZE_SCHEMA)
        .execute()
    )


def write_bronze_stream(
    bronze_df: DataFrame,
    table_path: str,
    checkpoint_path: str,
    *,
    available_now: bool = False,
    query_name: str | None = None,
) -> StreamingQuery:
    """Start an append-only Delta streaming write of the Bronze envelope."""
    if bronze_df.schema != BRONZE_SCHEMA:
        raise ValueError(
            "Bronze DataFrame schema does not match BRONZE_SCHEMA: "
            f"{bronze_df.schema.simpleString()} != {BRONZE_SCHEMA.simpleString()}"
        )
    writer = (
        bronze_df.writeStream.format("delta")
        .outputMode("append")
        .option("checkpointLocation", checkpoint_path)
        .option("mergeSchema", "false")
    )
    if query_name:
        writer = writer.queryName(query_name)
    if available_now:
        writer = writer.trigger(availableNow=True)
    return writer.start(table_path)


def run_bronze_ingest(
    spark: SparkSession,
    settings: BronzeSettings,
    *,
    topic: str | None = None,
    consumer_group: str | None = None,
    table_path: str | None = None,
    checkpoint_path: str | None = None,
    available_now: bool = False,
) -> StreamingQuery:
    """Wire Kafka source -> Bronze transform -> Delta sink and start the query."""
    target = table_path or storage.table_path(settings.storage, TableLayout.BRONZE)
    checkpoint = checkpoint_path or storage.checkpoint_path(settings.storage, TableLayout.BRONZE)
    ensure_bronze_table(spark, target)
    kafka_df = read_kafka_stream(spark, settings, topic=topic, consumer_group=consumer_group)
    return write_bronze_stream(
        transform_to_bronze(kafka_df),
        target,
        checkpoint,
        available_now=available_now,
        query_name="bronze_telemetry_raw",
    )


def main(argv: list[str] | None = None) -> None:
    """CLI entry point: ``telemetry-bronze [--available-now]``."""
    from telemetry_lakehouse.bronze.session import build_spark_session

    parser = argparse.ArgumentParser(description="Kafka -> Bronze Delta raw ingest")
    parser.add_argument(
        "--available-now",
        action="store_true",
        help="Process all currently available Kafka offsets, then stop.",
    )
    args = parser.parse_args(argv)

    settings = BronzeSettings.from_env()
    spark = build_spark_session(settings)
    query = run_bronze_ingest(spark, settings, available_now=args.available_now)
    query.awaitTermination()


if __name__ == "__main__":
    main()
