"""PostGIS DDL migrations and the guarded upsert, rendered without a database."""

from __future__ import annotations

import re
from datetime import UTC, datetime
from typing import Any

import pytest

from telemetry_lakehouse.contracts import (
    POSTGIS_COLUMNS,
    POSTGIS_PAYLOAD_COLUMNS,
    POSTGIS_SINK_SCHEMA,
    POSTGIS_SRID,
)
from telemetry_lakehouse.gold.postgis.ddl import LATEST_VERSION, MIGRATIONS, render
from telemetry_lakehouse.gold.postgis.writer import (
    micros_to_utc,
    to_params,
    upsert_statement,
)


def _ddl(schema: str = "public") -> list[str]:
    return [
        " ".join(render(s, schema).as_string(None).split())
        for m in MIGRATIONS
        for s in m.statements
    ]


def _upsert(schema: str = "public") -> str:
    return " ".join(upsert_statement(schema).as_string(None).split())


def test_migrations_are_strictly_increasing_and_named() -> None:
    versions = [m.version for m in MIGRATIONS]
    assert versions == sorted(set(versions)) and versions[0] == 1
    assert LATEST_VERSION == versions[-1]
    assert all(m.name.strip() and m.statements for m in MIGRATIONS)


def test_every_ddl_statement_is_idempotent() -> None:
    for statement in _ddl():
        assert "IF NOT EXISTS" in statement, statement


def test_v1_creates_the_spatial_table_and_indexes() -> None:
    extension, table, geom_index, type_index = _ddl("it_demo")
    assert extension == "CREATE EXTENSION IF NOT EXISTS postgis"
    assert table.startswith('CREATE TABLE IF NOT EXISTS "it_demo"."telemetry_gold_spatial"')
    assert "device_id TEXT PRIMARY KEY" in table
    assert f"geom geometry(Point, {POSTGIS_SRID}) NOT NULL" in table
    assert "extra_metrics JSONB" in table
    assert "updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()" in table
    assert geom_index == (
        'CREATE INDEX IF NOT EXISTS "idx_telemetry_gold_spatial_geom" '
        'ON "it_demo"."telemetry_gold_spatial" USING GIST (geom)'
    )
    assert type_index == (
        'CREATE INDEX IF NOT EXISTS "idx_telemetry_gold_spatial_device_type" '
        'ON "it_demo"."telemetry_gold_spatial" (device_type)'
    )


def test_table_columns_match_the_sink_contract() -> None:
    table = _ddl()[1]
    body = table[table.index("(") + 1 : table.rindex(")")]
    declared = [part.split()[0] for part in re.split(r",\s*(?=[a-z_]+ )", body)]
    assert declared == [*POSTGIS_COLUMNS[:6], "geom", *POSTGIS_COLUMNS[6:], "updated_at"]


def test_schema_identifier_is_quoted() -> None:
    assert '"weird""schema"."telemetry_gold_spatial"' in _upsert('weird"schema')


def test_upsert_conflicts_on_device_id_with_a_newer_or_changed_guard() -> None:
    statement = _upsert()
    assert 'ON CONFLICT ("device_id") DO UPDATE SET' in statement
    guard = statement.split(" WHERE ", 1)[1]
    assert guard.startswith('EXCLUDED.event_timestamp > "t".event_timestamp OR (')
    assert 'EXCLUDED.event_timestamp = "t".event_timestamp AND (' in guard
    assert " IS DISTINCT FROM (" in guard
    for column in POSTGIS_PAYLOAD_COLUMNS:
        assert f'EXCLUDED."{column}"' in guard and f'"t"."{column}"' in guard
    assert "updated_at = NOW()" in statement
    assert '"device_id" = EXCLUDED' not in statement  # the key is never rewritten


def test_upsert_builds_a_wgs84_point_longitude_first() -> None:
    statement = _upsert()
    assert f"ST_SetSRID(ST_MakePoint(%(longitude)s, %(latitude)s), {POSTGIS_SRID})" in statement
    assert "st_transform" not in statement.lower()
    assert "%(extra_metrics)s::jsonb" in statement


def _row(**changes: Any) -> dict[str, Any]:
    row: dict[str, Any] = {name: None for name in POSTGIS_SINK_SCHEMA.fieldNames()}
    row.update(
        device_id="stn-1",
        device_type="weather_station",
        event_id="evt-1",
        event_timestamp_us=1_797_776_132_450_123,
        latitude=41.7405,
        longitude=-70.5989,
    )
    row.update(changes)
    return row


def test_micros_convert_exactly_to_aware_utc() -> None:
    converted = micros_to_utc(1_797_776_132_450_123)
    assert converted == datetime(2026, 12, 20, 14, 15, 32, 450123, tzinfo=UTC)
    assert converted.tzinfo is UTC
    assert micros_to_utc(0) == datetime(1970, 1, 1, tzinfo=UTC)


def test_to_params_maps_the_contract_row() -> None:
    params = to_params(_row(extra_metrics='{"firmware_version":"2.4.1"}'))
    assert set(params) == set(POSTGIS_COLUMNS)
    assert params["event_timestamp"] == datetime(2026, 12, 20, 14, 15, 32, 450123, tzinfo=UTC)
    assert (params["latitude"], params["longitude"]) == (41.7405, -70.5989)
    assert params["extra_metrics"] == '{"firmware_version":"2.4.1"}'


@pytest.mark.parametrize("bad", ["missing", "extra"])
def test_to_params_rejects_off_contract_rows(bad: str) -> None:
    row = _row()
    if bad == "missing":
        del row["latitude"]
    else:
        row["geom"] = "POINT(0 0)"
    with pytest.raises(ValueError, match="contract"):
        to_params(row)
