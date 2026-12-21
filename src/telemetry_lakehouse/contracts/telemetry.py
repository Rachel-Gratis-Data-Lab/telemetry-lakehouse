"""Producer-side telemetry payload models and validation constants.

The Pydantic models document the v1/v2 JSON shapes producers send. Spark does
not use them at runtime (Silver validates with native expressions against
``KNOWN_TELEMETRY_SCHEMA``); tests use them to check fixtures and to keep the
models and the Spark schema in agreement.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from pydantic import BaseModel, ConfigDict, Field

# WGS 84 (EPSG:4326) coordinate bounds, inclusive.
WGS84_LAT_RANGE: tuple[float, float] = (-90.0, 90.0)
WGS84_LON_RANGE: tuple[float, float] = (-180.0, 180.0)

# event_timestamp may be at most this far ahead of Bronze ingested_at; beyond
# it the device clock is treated as broken (FUTURE_EVENT_TIMESTAMP).
MAX_FUTURE_SKEW: timedelta = timedelta(hours=24)


class MetricsV1(BaseModel):
    """Sensor readings in a v1 payload."""

    model_config = ConfigDict(extra="forbid")

    temperature_c: float | None = None
    humidity_pct: float | None = None
    pressure_hpa: float | None = None
    wind_speed_mps: float | None = None


class MetricsV2(MetricsV1):
    """v2 adds precipitation."""

    precipitation_mm: float | None = None


class TelemetryV1(BaseModel):
    """Telemetry payload, schema_version 1.0."""

    model_config = ConfigDict(extra="forbid")

    schema_version: str = Field(pattern=r"^1\.\d+$")
    event_id: str = Field(min_length=1)
    device_id: str = Field(min_length=1)
    device_type: str = Field(min_length=1)
    event_timestamp: datetime
    latitude: float = Field(ge=WGS84_LAT_RANGE[0], le=WGS84_LAT_RANGE[1])
    longitude: float = Field(ge=WGS84_LON_RANGE[0], le=WGS84_LON_RANGE[1])
    battery_pct: float | None = None
    signal_rssi_dbm: int | None = None
    metrics: MetricsV1 | None = None


class TelemetryV2(TelemetryV1):
    """Telemetry payload, schema_version 2.0: adds firmware_version and precipitation."""

    schema_version: str = Field(pattern=r"^2\.\d+$")
    firmware_version: str | None = None
    metrics: MetricsV2 | None = None  # type: ignore[assignment]
