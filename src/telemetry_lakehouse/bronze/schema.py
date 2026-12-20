"""Strict Bronze-layer schemas.

Bronze is a byte-faithful landing zone for the Kafka envelope. The payload is
never parsed here: it is kept verbatim in ``raw_payload`` so that any producer
schema version (v1, v2, malformed) lands without loss. Parsing, validation,
schema evolution and DLQ routing belong to Silver promotion.
"""

from __future__ import annotations

from pyspark.sql.types import (
    BinaryType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

# ``raw_payload`` is nullable so a Kafka tombstone (null value) is stored as a
# true null rather than being coerced or dropped (100% raw fidelity).
BRONZE_SCHEMA: StructType = StructType(
    [
        StructField("kafka_key", StringType(), nullable=True),
        StructField("raw_payload", StringType(), nullable=True),
        StructField("kafka_topic", StringType(), nullable=False),
        StructField("kafka_partition", IntegerType(), nullable=False),
        StructField("kafka_offset", LongType(), nullable=False),
        StructField("kafka_timestamp", TimestampType(), nullable=True),
        StructField("ingested_at", TimestampType(), nullable=False),
    ]
)

# Shape of the DataFrame produced by Spark's ``kafka`` streaming source.
# Used to build mock Kafka DataFrames and file-backed stand-in stream sources.
KAFKA_SOURCE_SCHEMA: StructType = StructType(
    [
        StructField("key", BinaryType(), nullable=True),
        StructField("value", BinaryType(), nullable=True),
        StructField("topic", StringType(), nullable=True),
        StructField("partition", IntegerType(), nullable=True),
        StructField("offset", LongType(), nullable=True),
        StructField("timestamp", TimestampType(), nullable=True),
        StructField("timestampType", IntegerType(), nullable=True),
    ]
)
