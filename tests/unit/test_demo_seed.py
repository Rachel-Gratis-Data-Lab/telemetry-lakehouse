"""The demo seed batch (scripts/demo_seed.py) stays aligned with the contracts.

No Kafka: the records are checked against the Pydantic payload models and run
through the real Silver parse/classify expressions on a local Spark session.
"""

from __future__ import annotations

import importlib.util
import json
import sys
from datetime import datetime
from pathlib import Path
from types import ModuleType
from typing import Any

import pytest
from pyspark.sql import SparkSession

from telemetry_lakehouse.contracts.telemetry import TelemetryV1, TelemetryV2
from telemetry_lakehouse.silver.transform import classify, parse_bronze

from .gold_support import reference_geohash
from .silver_support import BronzeRow, bronze_df

SCRIPT = Path(__file__).resolve().parents[2] / "scripts" / "demo_seed.py"


def _load_script() -> ModuleType:
    spec = importlib.util.spec_from_file_location("demo_seed", SCRIPT)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module  # dataclasses resolve their module by name
    spec.loader.exec_module(module)
    return module


demo = _load_script()
RECORDS: tuple[Any, ...] = demo.build_records()
VALID = [r for r in RECORDS if r.expected is None]
INVALID = [r for r in RECORDS if r.expected is not None]


def _payload(name: str) -> dict[str, Any]:
    record = next(r for r in RECORDS if r.name == name)
    parsed: dict[str, Any] = json.loads(record.payload)
    return parsed


def _event_time(name: str) -> datetime:
    return datetime.fromisoformat(_payload(name)["event_timestamp"])


def test_phases_and_counts() -> None:
    assert [r.phase for r in RECORDS] == ["initial"] * 12 + ["late"] * 2
    assert len(demo.records_for("initial")) == 12
    assert len(demo.records_for("late")) == 2
    assert len({r.name for r in RECORDS}) == len(RECORDS)


def test_records_are_deterministic() -> None:
    again = demo.build_records()
    assert [(r.key, r.payload) for r in again] == [(r.key, r.payload) for r in RECORDS]


@pytest.mark.parametrize("record", VALID, ids=lambda r: r.name)
def test_valid_records_match_payload_models(record: Any) -> None:
    payload = json.loads(record.payload)
    model = TelemetryV2 if payload["schema_version"].startswith("2.") else TelemetryV1
    model.model_validate(payload)
    assert record.key == payload["device_id"]


def test_v2_record_carries_extra_metrics_fields() -> None:
    payload = _payload("bourne-v2-1505")
    assert payload["schema_version"] == "2.0"
    assert payload["firmware_version"] == "2.4.1"
    assert payload["metrics"]["precipitation_mm"] == 0.2


def test_failure_cases_cover_the_demo_codes() -> None:
    assert {r.expected.value for r in INVALID} == {
        "INVALID_JSON",
        "NULL_PAYLOAD",
        "MISSING_REQUIRED_FIELD",
        "INVALID_WGS84_LAT",
    }


def test_silver_classifies_every_record_as_expected(spark: SparkSession) -> None:
    rows = [BronzeRow(payload=r.payload, offset=i) for i, r in enumerate(RECORDS)]
    classified = classify(parse_bronze(bronze_df(spark, rows)))
    actual = {
        row["kafka_offset"]: row["failure_reason"]
        for row in classified.select("kafka_offset", "failure_reason").collect()
    }
    expected = {i: (None if r.expected is None else r.expected.value) for i, r in enumerate(RECORDS)}
    assert actual == expected


@pytest.mark.parametrize("station", demo.STATIONS, ids=lambda s: s.device_id)
def test_station_geohashes(station: Any) -> None:
    assert reference_geohash(station.latitude, station.longitude) == station.geohash


def test_bourne_and_london_known_cells() -> None:
    assert demo.BOURNE.geohash == demo.BUZZARDS_BAY.geohash == "drmv3"
    assert demo.LONDON.geohash == "gcpvj"


def test_bbox_selects_the_buzzards_bay_stations() -> None:
    lon_min, lat_min, lon_max, lat_max = demo.BUZZARDS_BAY_BBOX
    inside = {
        s.device_id
        for s in demo.STATIONS
        if lon_min <= s.longitude <= lon_max and lat_min <= s.latitude <= lat_max
    }
    assert inside == demo.IN_BBOX
    assert demo.WITHIN_15_KM_OF_BOURNE < demo.IN_BBOX


def test_late_reading_lands_in_the_initial_h14_drmv3_window() -> None:
    late = _payload("bourne-late-1455")
    h14 = ["bourne-1410", "buzzards-bay-1420", "bourne-1440"]
    cells = {reference_geohash(_payload(n)["latitude"], _payload(n)["longitude"]) for n in h14}
    assert cells == {reference_geohash(late["latitude"], late["longitude"])} == {"drmv3"}
    hours = {_event_time(n).replace(minute=0, second=0, microsecond=0) for n in h14}
    assert hours == {_event_time("bourne-late-1455").replace(minute=0, second=0, microsecond=0)}


def test_late_reading_is_stale_for_postgis() -> None:
    bourne_initial = [
        _event_time(r.name) for r in demo.records_for("initial") if r.key == demo.BOURNE.device_id
    ]
    assert _event_time("bourne-late-1455") < max(bourne_initial)


def test_duplicate_is_byte_identical() -> None:
    original = next(r for r in RECORDS if r.name == "wareham-1430")
    duplicate = next(r for r in RECORDS if r.name == "wareham-1430-duplicate")
    assert (duplicate.key, duplicate.payload) == (original.key, original.payload)
    assert (original.phase, duplicate.phase) == ("initial", "late")


def test_dry_run_needs_no_kafka(capsys: pytest.CaptureFixture[str]) -> None:
    assert demo.main(["--phase", "initial", "--dry-run"]) == 0
    out = capsys.readouterr().out
    assert "12 record(s)" in out and "dlq:NULL_PAYLOAD" in out
