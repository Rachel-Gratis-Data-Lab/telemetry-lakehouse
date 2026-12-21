"""DLQ failure stages and reason codes.

A quarantined record carries exactly one ``failure_reason``: the first rule it
breaks in ``FAILURE_PRECEDENCE`` order. ``failure_stage`` is the stage that
rule belongs to.
"""

from __future__ import annotations

from enum import StrEnum


class FailureStage(StrEnum):
    """Pipeline stage at which a record failed."""

    SILVER_PARSE = "silver_parse"
    CONTRACT_VALIDATION = "contract_validation"
    GEO_VALIDATION = "geo_validation"


class FailureReason(StrEnum):
    """Data-contract rule codes written to ``DLQ_SCHEMA.failure_reason``."""

    NULL_PAYLOAD = "NULL_PAYLOAD"
    INVALID_JSON = "INVALID_JSON"
    MISSING_REQUIRED_FIELD = "MISSING_REQUIRED_FIELD"
    INVALID_FIELD_TYPE = "INVALID_FIELD_TYPE"
    INVALID_TIMESTAMP = "INVALID_TIMESTAMP"
    FUTURE_EVENT_TIMESTAMP = "FUTURE_EVENT_TIMESTAMP"
    INVALID_WGS84_LAT = "INVALID_WGS84_LAT"
    INVALID_WGS84_LON = "INVALID_WGS84_LON"


# Evaluation order: the first matching rule wins.
FAILURE_PRECEDENCE: tuple[FailureReason, ...] = (
    FailureReason.NULL_PAYLOAD,
    FailureReason.INVALID_JSON,
    FailureReason.MISSING_REQUIRED_FIELD,
    FailureReason.INVALID_FIELD_TYPE,
    FailureReason.INVALID_TIMESTAMP,
    FailureReason.FUTURE_EVENT_TIMESTAMP,
    FailureReason.INVALID_WGS84_LAT,
    FailureReason.INVALID_WGS84_LON,
)

FAILURE_STAGE_OF: dict[FailureReason, FailureStage] = {
    FailureReason.NULL_PAYLOAD: FailureStage.SILVER_PARSE,
    FailureReason.INVALID_JSON: FailureStage.SILVER_PARSE,
    FailureReason.MISSING_REQUIRED_FIELD: FailureStage.CONTRACT_VALIDATION,
    FailureReason.INVALID_FIELD_TYPE: FailureStage.CONTRACT_VALIDATION,
    FailureReason.INVALID_TIMESTAMP: FailureStage.CONTRACT_VALIDATION,
    FailureReason.FUTURE_EVENT_TIMESTAMP: FailureStage.CONTRACT_VALIDATION,
    FailureReason.INVALID_WGS84_LAT: FailureStage.GEO_VALIDATION,
    FailureReason.INVALID_WGS84_LON: FailureStage.GEO_VALIDATION,
}
