#!/usr/bin/env python3
"""Publish the deterministic demo batch to the telemetry Kafka topic.

The demo runs in two phases (see docs/demo-walkthrough.md):

- ``initial``: valid v1/v2 readings around Buzzards Bay / Bourne, Woods Hole and
  Wareham, out-of-area decoys (Providence, London), and one record per DLQ case
  (malformed JSON, tombstone, missing field, out-of-range latitude).
- ``late``: sent after the first pipeline pass. A late Bourne reading in the
  earlier hour (Gold recomputes that hour; PostGIS ignores it as stale) and a
  byte-identical duplicate of the Wareham reading (no change in Silver row
  count, Gold metrics or PostGIS).

Connection settings come from ``KAFKA_BOOTSTRAP_SERVERS`` and
``KAFKA_TELEMETRY_TOPIC`` (``.env`` is loaded; variables already exported win).
The topic is created with one partition if it does not exist, so offsets are
deterministic on a fresh stack.

Usage (from the repo root, with Kafka running):

    .venv/bin/python scripts/demo_seed.py --phase initial
    .venv/bin/python scripts/demo_seed.py --phase late
    .venv/bin/python scripts/demo_seed.py --phase initial --dry-run   # print only, no Kafka
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal

from telemetry_lakehouse.contracts.failures import FailureReason

REPO_ROOT = Path(__file__).resolve().parents[1]

Phase = Literal["initial", "late"]
PHASES: tuple[Phase, ...] = ("initial", "late")

DELIVERY_TIMEOUT_S = 30.0
ADMIN_TIMEOUT_S = 15.0


@dataclass(frozen=True)
class Station:
    """A demo device and its fixed WGS 84 position."""

    device_id: str
    device_type: str
    latitude: float
    longitude: float
    geohash: str  # 5-char geohash (Gold's geohash_prefix), checked by the unit test


# Stations in and around Buzzards Bay, plus out-of-area decoys.
BOURNE = Station("stn-bourne", "weather_station", 41.7405, -70.5989, "drmv3")
BUZZARDS_BAY = Station("stn-buzzards-bay", "weather_station", 41.7454, -70.6176, "drmv3")
WAREHAM = Station("stn-wareham", "weather_station", 41.7615, -70.7198, "drmtw")
WOODS_HOLE = Station("stn-woods-hole", "tide_buoy", 41.5265, -70.6731, "drmsp")
PROVIDENCE = Station("stn-providence", "weather_station", 41.8240, -71.4128, "drmjy")
LONDON = Station("stn-london", "weather_station", 51.5074, -0.1278, "gcpvj")
STATIONS: tuple[Station, ...] = (BOURNE, BUZZARDS_BAY, WAREHAM, WOODS_HOLE, PROVIDENCE, LONDON)

# Buzzards Bay / Bourne bounding box (lon_min, lat_min, lon_max, lat_max), WGS 84.
BUZZARDS_BAY_BBOX: tuple[float, float, float, float] = (-70.75, 41.50, -70.45, 41.80)
IN_BBOX: frozenset[str] = frozenset(
    {BOURNE.device_id, BUZZARDS_BAY.device_id, WAREHAM.device_id, WOODS_HOLE.device_id}
)
WITHIN_15_KM_OF_BOURNE: frozenset[str] = frozenset(
    {BOURNE.device_id, BUZZARDS_BAY.device_id, WAREHAM.device_id}
)


@dataclass(frozen=True)
class SeedRecord:
    """One Kafka record of the demo batch and the tier it should land in."""

    name: str
    key: str
    payload: str | None  # None = Kafka tombstone
    phase: Phase
    expected: FailureReason | None  # None = valid (Silver); otherwise the DLQ code
    note: str

    @property
    def expected_tier(self) -> str:
        return "silver" if self.expected is None else f"dlq:{self.expected.value}"


def _ts(hhmm: str) -> str:
    """Fixed demo event time on 2026-12-20 (UTC), ISO-8601 with a ``Z`` suffix."""
    return f"2026-12-20T{hhmm}:00.000Z"


def _reading(
    station: Station,
    event_id: str,
    hhmm: str,
    *,
    temperature_c: float,
    battery_pct: float = 90.0,
    schema_version: str = "1.0",
    **overrides: Any,
) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "schema_version": schema_version,
        "event_id": event_id,
        "device_id": station.device_id,
        "device_type": station.device_type,
        "event_timestamp": _ts(hhmm),
        "latitude": station.latitude,
        "longitude": station.longitude,
        "battery_pct": battery_pct,
        "signal_rssi_dbm": -72,
        "metrics": {
            "temperature_c": temperature_c,
            "humidity_pct": 71.0,
            "pressure_hpa": 1016.5,
            "wind_speed_mps": 6.0,
        },
    }
    payload.update(overrides)
    return payload


def _dumps(payload: dict[str, Any]) -> str:
    return json.dumps(payload, separators=(",", ":"))


def _valid(name: str, station: Station, phase: Phase, note: str, payload: dict[str, Any]) -> SeedRecord:
    return SeedRecord(name, station.device_id, _dumps(payload), phase, None, note)


def build_records() -> tuple[SeedRecord, ...]:
    """The full demo batch, in publish order. Deterministic: same bytes on every call."""
    wareham = _valid(
        "wareham-1430", WAREHAM, "initial", "in bbox, ~10 km W of Bourne",
        _reading(WAREHAM, "evt-demo-wareham-1430", "14:30", temperature_c=4.8),
    )
    v2_metrics = {
        "temperature_c": 4.1,
        "humidity_pct": 72.0,
        "pressure_hpa": 1016.2,
        "wind_speed_mps": 6.4,
        "precipitation_mm": 0.2,
    }
    initial = (
        _valid(
            "bourne-1410", BOURNE, "initial", "H14 drmv3 window (1 of 3)",
            _reading(BOURNE, "evt-demo-bourne-1410", "14:10", temperature_c=4.2),
        ),
        _valid(
            "buzzards-bay-1420", BUZZARDS_BAY, "initial", "H14 drmv3 window (2 of 3), 2nd device",
            _reading(BUZZARDS_BAY, "evt-demo-buzzards-bay-1420", "14:20", temperature_c=4.4),
        ),
        _valid(
            "bourne-1440", BOURNE, "initial", "H14 drmv3 window (3 of 3)",
            _reading(BOURNE, "evt-demo-bourne-1440", "14:40", temperature_c=4.6),
        ),
        _valid(
            "bourne-v2-1505", BOURNE, "initial",
            "v2: firmware_version + metrics.precipitation_mm -> extra_metrics; Bourne's latest point",
            _reading(
                BOURNE, "evt-demo-bourne-v2-1505", "15:05", temperature_c=4.1,
                schema_version="2.0", firmware_version="2.4.1", metrics=v2_metrics,
            ),
        ),
        wareham,
        _valid(
            "woods-hole-1445", WOODS_HOLE, "initial", "in bbox, ~25 km S of Bourne",
            _reading(WOODS_HOLE, "evt-demo-woods-hole-1445", "14:45", temperature_c=5.3),
        ),
        _valid(
            "providence-1415", PROVIDENCE, "initial", "decoy, outside the bbox",
            _reading(PROVIDENCE, "evt-demo-providence-1415", "14:15", temperature_c=2.9),
        ),
        _valid(
            "london-1415", LONDON, "initial", "decoy, another continent",
            _reading(LONDON, "evt-demo-london-1415", "14:15", temperature_c=7.5),
        ),
        SeedRecord(
            "malformed-json", "demo-malformed-json",
            '{"schema_version":"1.0","device_id":"stn-bourne","metrics":{"temperature_c":',
            "initial", FailureReason.INVALID_JSON, "truncated JSON",
        ),
        SeedRecord(
            "tombstone", "demo-tombstone", None,
            "initial", FailureReason.NULL_PAYLOAD, "Kafka tombstone (null value)",
        ),
        SeedRecord(
            "missing-device-id", "demo-missing-device-id",
            _dumps({
                key: value
                for key, value in _reading(
                    BOURNE, "evt-demo-missing-device-id", "14:25", temperature_c=4.3
                ).items()
                if key != "device_id"
            }),
            "initial", FailureReason.MISSING_REQUIRED_FIELD, "no device_id",
        ),
        SeedRecord(
            "latitude-out-of-range", "demo-latitude-out-of-range",
            _dumps(_reading(
                BOURNE, "evt-demo-bad-latitude", "14:35", temperature_c=4.5, latitude=142.5
            )),
            "initial", FailureReason.INVALID_WGS84_LAT, "latitude 142.5 is outside [-90, 90]",
        ),
    )
    late = (
        _valid(
            "bourne-late-1455", BOURNE, "late",
            "late reading in H14: Gold drmv3 H14 count 3 -> 4; stale for PostGIS (older than 15:05)",
            _reading(BOURNE, "evt-demo-bourne-late-1455", "14:55", temperature_c=5.0),
        ),
        SeedRecord(
            "wareham-1430-duplicate", wareham.key, wareham.payload, "late", None,
            "byte-identical duplicate of wareham-1430: no change in Silver count, Gold or PostGIS",
        ),
    )
    return initial + late


def records_for(phase: Phase) -> tuple[SeedRecord, ...]:
    return tuple(r for r in build_records() if r.phase == phase)


def load_dotenv(path: Path) -> None:
    """Set ``KEY=VALUE`` lines from ``path`` into ``os.environ`` unless already set."""
    if not path.is_file():
        return
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, value = line.partition("=")
        key = key.removeprefix("export ").strip()
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in "\"'":
            value = value[1:-1]
        os.environ.setdefault(key, value)


def parse_args(argv: list[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Publish the deterministic demo batch to Kafka.")
    parser.add_argument("--phase", required=True, choices=PHASES, help="which demo batch to send")
    parser.add_argument("--bootstrap", help="Kafka bootstrap servers (default: $KAFKA_BOOTSTRAP_SERVERS)")
    parser.add_argument("--topic", help="topic to publish to (default: $KAFKA_TELEMETRY_TOPIC)")
    parser.add_argument(
        "--env-file", type=Path, default=REPO_ROOT / ".env", help="env file to load (default: <repo>/.env)"
    )
    parser.add_argument("--dry-run", action="store_true", help="print the records; do not contact Kafka")
    return parser.parse_args(argv)


def _print_summary(records: tuple[SeedRecord, ...], offsets: list[int | None]) -> None:
    for record, offset in zip(records, offsets, strict=True):
        where = "-" if offset is None else str(offset)
        print(f"  offset {where:>4}  {record.name:<24} -> {record.expected_tier:<32} {record.note}")


def ensure_topic(bootstrap: str, topic: str) -> None:
    """Create ``topic`` with one partition if it does not exist yet."""
    from confluent_kafka import KafkaError, KafkaException
    from confluent_kafka.admin import AdminClient, NewTopic

    admin = AdminClient({"bootstrap.servers": bootstrap})
    if topic in admin.list_topics(timeout=ADMIN_TIMEOUT_S).topics:
        return
    futures = admin.create_topics([NewTopic(topic, num_partitions=1, replication_factor=1)])
    try:
        futures[topic].result(timeout=ADMIN_TIMEOUT_S)
        print(f"created topic {topic} (1 partition)")
    except KafkaException as exc:
        if exc.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
            raise


def publish(bootstrap: str, topic: str, records: tuple[SeedRecord, ...]) -> list[int | None]:
    """Produce ``records`` in order with an idempotent producer; return their offsets."""
    from confluent_kafka import KafkaError, Message, Producer

    offsets: list[int | None] = [None] * len(records)
    errors: list[str] = []

    def _on_delivery(index: int) -> Any:
        def _callback(err: KafkaError | None, msg: Message) -> None:
            if err is not None:
                errors.append(f"{records[index].name}: {err}")
            else:
                offsets[index] = msg.offset()

        return _callback

    producer = Producer({"bootstrap.servers": bootstrap, "enable.idempotence": True, "acks": "all"})
    for index, record in enumerate(records):
        producer.produce(
            topic,
            key=record.key.encode("utf-8"),
            value=None if record.payload is None else record.payload.encode("utf-8"),
            on_delivery=_on_delivery(index),
        )
    remaining = producer.flush(DELIVERY_TIMEOUT_S)
    if remaining or errors:
        raise RuntimeError(f"{remaining} message(s) undelivered; delivery errors: {errors}")
    return offsets


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    records = records_for(args.phase)

    if args.dry_run:
        print(f"phase {args.phase}: {len(records)} record(s) (dry run, nothing sent)")
        for record in records:
            print(f"  {record.name:<24} key={record.key:<28} -> {record.expected_tier}")
            print(f"    {record.payload if record.payload is not None else '<tombstone: null value>'}")
        return 0

    from telemetry_lakehouse.storage import require_env

    load_dotenv(args.env_file)
    wanted = [
        name
        for name, given in (("KAFKA_BOOTSTRAP_SERVERS", args.bootstrap), ("KAFKA_TELEMETRY_TOPIC", args.topic))
        if given is None
    ]
    env = require_env(wanted, purpose="demo_seed")
    bootstrap: str = args.bootstrap or env["KAFKA_BOOTSTRAP_SERVERS"]
    topic: str = args.topic or env["KAFKA_TELEMETRY_TOPIC"]

    ensure_topic(bootstrap, topic)
    offsets = publish(bootstrap, topic, records)
    print(f"phase {args.phase}: published {len(records)} record(s) to {topic} at {bootstrap}")
    _print_summary(records, offsets)
    return 0


if __name__ == "__main__":
    sys.exit(main())
