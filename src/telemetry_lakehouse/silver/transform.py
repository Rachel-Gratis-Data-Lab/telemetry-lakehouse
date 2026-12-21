"""Bronze -> Silver/DLQ transforms (native PySpark expressions only).

Pipeline per row:

1. ``parse_bronze``: parse ``raw_payload`` three ways in parallel:
   - typed core fields via ``from_json(raw_payload, KNOWN_TELEMETRY_SCHEMA)``;
   - all top-level keys as ``map<string,string>``;
   - all nested ``metrics`` keys as ``map<string,string>``.
   Unknown keys become ``extra_metrics`` (JSON string, NULL when empty).
2. ``classify``: assign at most one ``failure_reason`` / ``failure_stage``
   (first rule broken in ``FAILURE_PRECEDENCE`` order); NULL means valid.
3. ``to_silver`` / ``to_dlq``: project to the explicit table contracts.
4. ``dedup_latest``: one row per Silver key inside a (static) micro-batch.

No Python UDFs and no SQL strings: higher-order functions (``map_filter``,
``transform_keys``) take Python lambdas that only build Column expressions.
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import MapType, StringType, TimestampType

from telemetry_lakehouse.contracts.failures import (
    FAILURE_PRECEDENCE,
    FAILURE_STAGE_OF,
    FailureReason,
)
from telemetry_lakehouse.contracts.schemas import (
    BRONZE_SCHEMA,
    DLQ_KEY,
    DLQ_SCHEMA,
    EXTRA_METRICS_PREFIX,
    KNOWN_METRIC_KEYS,
    KNOWN_TELEMETRY_SCHEMA,
    KNOWN_TOP_LEVEL_KEYS,
    REQUIRED_STRING_FIELDS,
    SILVER_KEY,
    SILVER_SCHEMA,
    assert_columns_match,
)
from telemetry_lakehouse.contracts.telemetry import (
    MAX_FUTURE_SKEW,
    WGS84_LAT_RANGE,
    WGS84_LON_RANGE,
)

STRING_MAP = MapType(StringType(), StringType())

# Intermediate columns added by ``parse_bronze`` / ``classify``.
PARSED_COL = "_parsed"
TOP_MAP_COL = "_top_map"
METRICS_MAP_COL = "_metrics_map"
EVENT_TS_COL = "_event_ts"
EXTRA_METRICS_COL = "extra_metrics"
FAILURE_REASON_COL = "failure_reason"
FAILURE_STAGE_COL = "failure_stage"

# Typed (non-string) fields checked for INVALID_FIELD_TYPE. Latitude/longitude
# are excluded on purpose: any unusable coordinate is a WGS 84 failure.
_TYPED_TOP_LEVEL_FIELDS: tuple[str, ...] = ("battery_pct", "signal_rssi_dbm", "metrics")

_MAX_FUTURE_SKEW_MICROS = int(MAX_FUTURE_SKEW.total_seconds() * 1_000_000)


def _empty_string_map() -> Column:
    return F.create_map().cast(STRING_MAP)


def parse_bronze(bronze_df: DataFrame) -> DataFrame:
    """Add parsed payload columns and ``extra_metrics`` to a Bronze DataFrame.

    One output row per input row; Bronze columns are carried through unchanged.
    """
    assert_columns_match(bronze_df.schema, BRONZE_SCHEMA, what="Silver input (Bronze)")

    raw = F.col("raw_payload")
    parsed = F.from_json(raw, KNOWN_TELEMETRY_SCHEMA)
    # PySpark's stubs omit MapType from from_json's schema union; Spark accepts it.
    top_map = F.from_json(raw, STRING_MAP)  # type: ignore[arg-type]
    # A JSON object value under a map<string,string> schema is kept as its JSON text.
    metrics_map = F.from_json(top_map.getItem("metrics"), STRING_MAP)  # type: ignore[arg-type]

    unknown_top = F.map_filter(
        F.coalesce(top_map, _empty_string_map()),
        lambda k, _v: ~k.isin(*KNOWN_TOP_LEVEL_KEYS),
    )
    unknown_metrics = F.transform_keys(
        F.map_filter(
            F.coalesce(metrics_map, _empty_string_map()),
            lambda k, _v: ~k.isin(*KNOWN_METRIC_KEYS),
        ),
        lambda k, _v: F.concat(F.lit(EXTRA_METRICS_PREFIX), k),
    )
    extra = F.map_concat(unknown_top, unknown_metrics)

    return (
        bronze_df.withColumn(PARSED_COL, parsed)
        .withColumn(TOP_MAP_COL, top_map)
        .withColumn(METRICS_MAP_COL, metrics_map)
        .withColumn(
            EVENT_TS_COL,
            F.col(f"{PARSED_COL}.event_timestamp").cast(TimestampType()),
        )
        .withColumn(EXTRA_METRICS_COL, F.when(F.size(extra) > 0, F.to_json(extra)))
    )


def _field(name: str) -> Column:
    return F.col(PARSED_COL).getField(name)


def _type_mismatch(raw_value: Column, typed_value: Column) -> Column:
    """Key present with a non-null JSON value that did not parse to its declared type."""
    return raw_value.isNotNull() & typed_value.isNull()


def _invalid_coordinate(value: Column, bounds: tuple[float, float]) -> Column:
    low, high = bounds
    return value.isNull() | F.isnan(value) | (value < F.lit(low)) | (value > F.lit(high))


def failure_conditions() -> dict[FailureReason, Column]:
    """Boolean Column per rule; evaluated in ``FAILURE_PRECEDENCE`` order."""
    missing_required = F.lit(False)
    for name in REQUIRED_STRING_FIELDS:
        value = _field(name)
        missing_required = missing_required | value.isNull() | (F.trim(value) == F.lit(""))

    top_map = F.col(TOP_MAP_COL)
    metrics_map = F.col(METRICS_MAP_COL)
    invalid_type = F.lit(False)
    for name in _TYPED_TOP_LEVEL_FIELDS:
        invalid_type = invalid_type | _type_mismatch(top_map.getItem(name), _field(name))
    for name in KNOWN_METRIC_KEYS:
        invalid_type = invalid_type | _type_mismatch(
            metrics_map.getItem(name), _field("metrics").getField(name)
        )

    event_ts = F.col(EVENT_TS_COL)
    future_skew = F.unix_micros(event_ts) - F.unix_micros(F.col("ingested_at"))

    return {
        FailureReason.NULL_PAYLOAD: F.col("raw_payload").isNull(),
        FailureReason.INVALID_JSON: top_map.isNull(),
        FailureReason.MISSING_REQUIRED_FIELD: missing_required,
        FailureReason.INVALID_FIELD_TYPE: invalid_type,
        FailureReason.INVALID_TIMESTAMP: event_ts.isNull(),
        FailureReason.FUTURE_EVENT_TIMESTAMP: future_skew > F.lit(_MAX_FUTURE_SKEW_MICROS),
        FailureReason.INVALID_WGS84_LAT: _invalid_coordinate(_field("latitude"), WGS84_LAT_RANGE),
        FailureReason.INVALID_WGS84_LON: _invalid_coordinate(_field("longitude"), WGS84_LON_RANGE),
    }


def classify(parsed_df: DataFrame) -> DataFrame:
    """Add ``failure_reason`` / ``failure_stage`` (both NULL for valid rows)."""
    conditions = failure_conditions()
    if set(conditions) != set(FAILURE_PRECEDENCE):
        raise ValueError("failure_conditions() must cover every FailureReason exactly")

    first = FAILURE_PRECEDENCE[0]
    reason = F.when(conditions[first], F.lit(first.value))
    stage = F.when(conditions[first], F.lit(FAILURE_STAGE_OF[first].value))
    for rule in FAILURE_PRECEDENCE[1:]:
        reason = reason.when(conditions[rule], F.lit(rule.value))
        stage = stage.when(conditions[rule], F.lit(FAILURE_STAGE_OF[rule].value))
    return parsed_df.withColumn(FAILURE_REASON_COL, reason).withColumn(FAILURE_STAGE_COL, stage)


def is_valid() -> Column:
    """Predicate selecting rows that passed every rule."""
    return F.col(FAILURE_REASON_COL).isNull()


def to_silver(classified_df: DataFrame) -> DataFrame:
    """Project valid classified rows to ``SILVER_SCHEMA`` (order and types)."""
    sources: dict[str, Column] = {
        "schema_version": _field("schema_version"),
        "event_id": _field("event_id"),
        "device_id": _field("device_id"),
        "device_type": _field("device_type"),
        "event_timestamp": F.col(EVENT_TS_COL),
        "latitude": _field("latitude"),
        "longitude": _field("longitude"),
        "battery_pct": _field("battery_pct"),
        "signal_rssi_dbm": _field("signal_rssi_dbm"),
        "kafka_topic": F.col("kafka_topic"),
        "kafka_partition": F.col("kafka_partition"),
        "kafka_offset": F.col("kafka_offset"),
        "ingested_at": F.col("ingested_at"),
        "processed_at": F.current_timestamp(),
        "extra_metrics": F.col(EXTRA_METRICS_COL),
    }
    for name in KNOWN_METRIC_KEYS:
        sources[name] = _field("metrics").getField(name)

    silver = classified_df.select(
        *[sources[f.name].cast(f.dataType).alias(f.name) for f in SILVER_SCHEMA.fields]
    )
    assert_columns_match(silver.schema, SILVER_SCHEMA, what="Silver projection")
    return silver


def to_dlq(classified_df: DataFrame) -> DataFrame:
    """Project failed classified rows to ``DLQ_SCHEMA``; ``raw_payload`` untouched."""
    sources: dict[str, Column] = {
        "raw_payload": F.col("raw_payload"),
        "kafka_topic": F.col("kafka_topic"),
        "kafka_partition": F.col("kafka_partition"),
        "kafka_offset": F.col("kafka_offset"),
        "failure_stage": F.col(FAILURE_STAGE_COL),
        "failure_reason": F.col(FAILURE_REASON_COL),
        "ingested_at": F.col("ingested_at"),
        "quarantined_at": F.current_timestamp(),
    }
    dlq = classified_df.select(
        *[sources[f.name].cast(f.dataType).alias(f.name) for f in DLQ_SCHEMA.fields]
    )
    assert_columns_match(dlq.schema, DLQ_SCHEMA, what="DLQ projection")
    return dlq


def dedup_latest(silver_df: DataFrame) -> DataFrame:
    """Keep one row per Silver key: latest ``ingested_at``, then partition, then offset.

    Guarantees the MERGE source has at most one row per key, so Delta never
    fails with "multiple source rows matched". For static (micro-batch) frames.
    """
    window = Window.partitionBy(*SILVER_KEY).orderBy(
        F.col("ingested_at").desc(),
        F.col("kafka_partition").desc(),
        F.col("kafka_offset").desc(),
    )
    return (
        silver_df.withColumn("_rn", F.row_number().over(window))
        .filter(F.col("_rn") == F.lit(1))
        .drop("_rn")
    )


def dedup_dlq(dlq_df: DataFrame) -> DataFrame:
    """Keep one DLQ row per Kafka coordinate (earliest ``ingested_at``)."""
    window = Window.partitionBy(*DLQ_KEY).orderBy(F.col("ingested_at").asc())
    return (
        dlq_df.withColumn("_rn", F.row_number().over(window))
        .filter(F.col("_rn") == F.lit(1))
        .drop("_rn")
    )
