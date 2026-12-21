"""Shared data contracts: Spark schemas, DLQ failure codes, payload models."""

from telemetry_lakehouse.contracts.failures import (
    FAILURE_PRECEDENCE,
    FAILURE_STAGE_OF,
    FailureReason,
    FailureStage,
)
from telemetry_lakehouse.contracts.schemas import (
    BRONZE_SCHEMA,
    DLQ_KEY,
    DLQ_SCHEMA,
    EXTRA_METRICS_PREFIX,
    KAFKA_SOURCE_SCHEMA,
    KNOWN_METRIC_KEYS,
    KNOWN_METRICS_SCHEMA,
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
    MetricsV1,
    MetricsV2,
    TelemetryV1,
    TelemetryV2,
)

__all__ = [
    "BRONZE_SCHEMA",
    "DLQ_KEY",
    "DLQ_SCHEMA",
    "EXTRA_METRICS_PREFIX",
    "FAILURE_PRECEDENCE",
    "FAILURE_STAGE_OF",
    "KAFKA_SOURCE_SCHEMA",
    "KNOWN_METRICS_SCHEMA",
    "KNOWN_METRIC_KEYS",
    "KNOWN_TELEMETRY_SCHEMA",
    "KNOWN_TOP_LEVEL_KEYS",
    "MAX_FUTURE_SKEW",
    "REQUIRED_STRING_FIELDS",
    "SILVER_KEY",
    "SILVER_SCHEMA",
    "WGS84_LAT_RANGE",
    "WGS84_LON_RANGE",
    "FailureReason",
    "FailureStage",
    "MetricsV1",
    "MetricsV2",
    "TelemetryV1",
    "TelemetryV2",
    "assert_columns_match",
]
