"""Explicit Spark schemas shared across the medallion layers.

- ``BRONZE_SCHEMA`` / ``KAFKA_SOURCE_SCHEMA``: strict Kafka envelope (Bronze).
- ``KNOWN_TELEMETRY_SCHEMA``: the core producer fields Silver parses from
  ``raw_payload``; anything else is carried in ``extra_metrics``.
- ``SILVER_SCHEMA`` / ``DLQ_SCHEMA``: Silver and Dead-Letter-Queue tables.
- ``GOLD_SCHEMA``: hourly rollups by device type and geohash cell.
"""

from __future__ import annotations

from pyspark.sql.types import (
    BinaryType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

# ---------------------------------------------------------------------------
# Bronze
# ---------------------------------------------------------------------------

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

# ---------------------------------------------------------------------------
# Producer payload (parsed at Silver)
# ---------------------------------------------------------------------------

KNOWN_METRICS_SCHEMA: StructType = StructType(
    [
        StructField("temperature_c", DoubleType(), nullable=True),
        StructField("humidity_pct", DoubleType(), nullable=True),
        StructField("pressure_hpa", DoubleType(), nullable=True),
        StructField("wind_speed_mps", DoubleType(), nullable=True),
    ]
)

# ``event_timestamp`` is parsed as a string and cast separately so that a
# malformed timestamp (INVALID_TIMESTAMP) is distinguishable from a missing one.
KNOWN_TELEMETRY_SCHEMA: StructType = StructType(
    [
        StructField("schema_version", StringType(), nullable=True),
        StructField("event_id", StringType(), nullable=True),
        StructField("device_id", StringType(), nullable=True),
        StructField("device_type", StringType(), nullable=True),
        StructField("event_timestamp", StringType(), nullable=True),
        StructField("latitude", DoubleType(), nullable=True),
        StructField("longitude", DoubleType(), nullable=True),
        StructField("battery_pct", DoubleType(), nullable=True),
        StructField("signal_rssi_dbm", IntegerType(), nullable=True),
        StructField("metrics", KNOWN_METRICS_SCHEMA, nullable=True),
    ]
)

KNOWN_TOP_LEVEL_KEYS: tuple[str, ...] = tuple(f.name for f in KNOWN_TELEMETRY_SCHEMA.fields)
KNOWN_METRIC_KEYS: tuple[str, ...] = tuple(f.name for f in KNOWN_METRICS_SCHEMA.fields)

# Payload fields that must be present and non-blank strings.
REQUIRED_STRING_FIELDS: tuple[str, ...] = (
    "schema_version",
    "event_id",
    "device_id",
    "device_type",
    "event_timestamp",
)

# Prefix applied to unknown keys found inside the nested ``metrics`` object.
EXTRA_METRICS_PREFIX = "metrics."

# ---------------------------------------------------------------------------
# Silver + DLQ
# ---------------------------------------------------------------------------

SILVER_SCHEMA: StructType = StructType(
    [
        StructField("schema_version", StringType(), nullable=False),
        StructField("event_id", StringType(), nullable=False),
        StructField("device_id", StringType(), nullable=False),
        StructField("device_type", StringType(), nullable=False),
        StructField("event_timestamp", TimestampType(), nullable=False),
        StructField("latitude", DoubleType(), nullable=False),
        StructField("longitude", DoubleType(), nullable=False),
        StructField("battery_pct", DoubleType(), nullable=True),
        StructField("signal_rssi_dbm", IntegerType(), nullable=True),
        StructField("temperature_c", DoubleType(), nullable=True),
        StructField("humidity_pct", DoubleType(), nullable=True),
        StructField("pressure_hpa", DoubleType(), nullable=True),
        StructField("wind_speed_mps", DoubleType(), nullable=True),
        StructField("kafka_topic", StringType(), nullable=False),
        StructField("kafka_partition", IntegerType(), nullable=False),
        StructField("kafka_offset", LongType(), nullable=False),
        StructField("ingested_at", TimestampType(), nullable=False),
        StructField("processed_at", TimestampType(), nullable=False),
        StructField("extra_metrics", StringType(), nullable=True),
    ]
)

# Silver business key (MERGE condition + intra-batch dedup key).
SILVER_KEY: tuple[str, ...] = ("device_id", "event_timestamp")

DLQ_SCHEMA: StructType = StructType(
    [
        StructField("raw_payload", StringType(), nullable=True),
        StructField("kafka_topic", StringType(), nullable=False),
        StructField("kafka_partition", IntegerType(), nullable=False),
        StructField("kafka_offset", LongType(), nullable=False),
        StructField("failure_stage", StringType(), nullable=False),
        StructField("failure_reason", StringType(), nullable=False),
        StructField("ingested_at", TimestampType(), nullable=False),
        StructField("quarantined_at", TimestampType(), nullable=False),
    ]
)

# DLQ identity: a Bronze row's Kafka coordinates (insert-only MERGE key).
DLQ_KEY: tuple[str, ...] = ("kafka_topic", "kafka_partition", "kafka_offset")

# ---------------------------------------------------------------------------
# Gold (hourly rollups of Silver)
# ---------------------------------------------------------------------------

GOLD_SCHEMA: StructType = StructType(
    [
        # Clustering & grouping keys
        StructField("device_type", StringType(), nullable=False),
        StructField("geohash_prefix", StringType(), nullable=False),
        StructField("window_start", TimestampType(), nullable=False),
        StructField("window_end", TimestampType(), nullable=False),
        # Volume & fleet health
        StructField("event_count", LongType(), nullable=False),
        StructField("distinct_device_count", LongType(), nullable=False),
        StructField("avg_battery_pct", DoubleType(), nullable=True),
        StructField("min_battery_pct", DoubleType(), nullable=True),
        StructField("avg_signal_rssi_dbm", DoubleType(), nullable=True),
        # Environmental metric rollups (matching SILVER_SCHEMA core fields)
        StructField("avg_temperature_c", DoubleType(), nullable=True),
        StructField("min_temperature_c", DoubleType(), nullable=True),
        StructField("max_temperature_c", DoubleType(), nullable=True),
        StructField("avg_humidity_pct", DoubleType(), nullable=True),
        StructField("min_humidity_pct", DoubleType(), nullable=True),
        StructField("max_humidity_pct", DoubleType(), nullable=True),
        StructField("avg_pressure_hpa", DoubleType(), nullable=True),
        StructField("avg_wind_speed_mps", DoubleType(), nullable=True),
        StructField("max_wind_speed_mps", DoubleType(), nullable=True),
        # Lineage / metadata
        StructField("max_event_timestamp", TimestampType(), nullable=False),
        StructField("updated_at", TimestampType(), nullable=False),
    ]
)

# Gold composite key (MERGE condition): one row per device type, cell and window.
GOLD_KEY: tuple[str, ...] = ("device_type", "geohash_prefix", "window_start", "window_end")

# ---------------------------------------------------------------------------
# PostGIS spatial sink (latest Silver reading per device -> PostgreSQL)
# ---------------------------------------------------------------------------

# Rows Spark hands to the PostGIS upsert, in ``telemetry_gold_spatial`` column
# order (minus ``geom``, built in SQL, and ``updated_at``, set by PostgreSQL).
# ``event_timestamp_us`` is Silver's ``event_timestamp`` as epoch microseconds,
# so the driver converts it to an aware UTC datetime exactly, independent of
# the Python process time zone.
POSTGIS_SINK_SCHEMA: StructType = StructType(
    [
        StructField("device_id", StringType(), nullable=False),
        StructField("device_type", StringType(), nullable=False),
        StructField("event_id", StringType(), nullable=False),
        StructField("event_timestamp_us", LongType(), nullable=False),
        StructField("latitude", DoubleType(), nullable=False),
        StructField("longitude", DoubleType(), nullable=False),
        StructField("battery_pct", DoubleType(), nullable=True),
        StructField("signal_rssi_dbm", IntegerType(), nullable=True),
        StructField("temperature_c", DoubleType(), nullable=True),
        StructField("humidity_pct", DoubleType(), nullable=True),
        StructField("pressure_hpa", DoubleType(), nullable=True),
        StructField("wind_speed_mps", DoubleType(), nullable=True),
        StructField("extra_metrics", StringType(), nullable=True),
    ]
)

# PostGIS sink key (``ON CONFLICT`` target): one row per device.
POSTGIS_KEY: tuple[str, ...] = ("device_id",)


def assert_columns_match(actual: StructType, expected: StructType, *, what: str) -> None:
    """Raise unless ``actual`` has exactly ``expected``'s column names, order and types.

    Nullability is not compared: Spark marks derived columns nullable, while
    the Delta table created from ``expected`` enforces NOT NULL at write time.
    """
    got = [(f.name, f.dataType) for f in actual.fields]
    want = [(f.name, f.dataType) for f in expected.fields]
    if got != want:
        raise ValueError(
            f"{what} columns do not match the contract: "
            f"{actual.simpleString()} != {expected.simpleString()}"
        )
