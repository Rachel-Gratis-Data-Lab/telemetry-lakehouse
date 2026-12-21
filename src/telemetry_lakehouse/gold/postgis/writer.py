"""Idempotent PostgreSQL upsert of latest-per-device points into ``telemetry_gold_spatial``.

``INSERT ... ON CONFLICT (device_id) DO UPDATE ... WHERE <guard>``:

- a new device is inserted;
- a strictly newer reading (``event_timestamp`` later than the stored one)
  replaces the row;
- a reading at the *same* ``event_timestamp`` replaces it only if any value
  differs (a Silver correction of that reading);
- anything else (an older reading, or an identical replay) changes nothing,
  so ``updated_at`` stays put and the statement affects zero rows.

The point is built in SQL as ``ST_SetSRID(ST_MakePoint(longitude, latitude),
4326)``: longitude is X, latitude is Y, and the coordinates stay WGS 84 exactly
as Silver validated them. Nothing here reprojects.
"""

from __future__ import annotations

from collections.abc import Iterable, Iterator, Mapping
from datetime import UTC, datetime, timedelta
from itertools import islice
from typing import Any

import psycopg
from psycopg import sql

from telemetry_lakehouse.contracts.postgis import (
    POSTGIS_COLUMNS,
    POSTGIS_DEFAULT_SCHEMA,
    POSTGIS_PAYLOAD_COLUMNS,
    POSTGIS_SRID,
    POSTGIS_TABLE,
)
from telemetry_lakehouse.contracts.schemas import POSTGIS_KEY, POSTGIS_SINK_SCHEMA

TARGET = "t"
DEFAULT_CHUNK_SIZE = 1000

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


def micros_to_utc(micros: int) -> datetime:
    """Epoch microseconds -> aware UTC ``datetime``, exactly (no float rounding)."""
    return _EPOCH + timedelta(microseconds=micros)


def _value(column: str) -> sql.Composable:
    placeholder = sql.Placeholder(column)
    if column == "extra_metrics":
        return sql.SQL("{}::jsonb").format(placeholder)
    return placeholder


def upsert_statement(schema: str = POSTGIS_DEFAULT_SCHEMA) -> sql.Composed:
    """The guarded ``INSERT ... ON CONFLICT`` for ``schema``.``telemetry_gold_spatial``."""
    target = sql.Identifier(TARGET)
    columns = [*POSTGIS_COLUMNS, "geom"]
    values = [_value(c) for c in POSTGIS_COLUMNS]
    values.append(
        sql.SQL("ST_SetSRID(ST_MakePoint({lon}, {lat}), {srid})").format(
            lon=sql.Placeholder("longitude"),
            lat=sql.Placeholder("latitude"),
            srid=sql.Literal(POSTGIS_SRID),
        )
    )
    updated = [c for c in columns if c not in POSTGIS_KEY]
    assignments = sql.SQL(", ").join(
        [
            *[
                sql.SQL("{col} = EXCLUDED.{col}").format(col=sql.Identifier(c))
                for c in updated
            ],
            sql.SQL("updated_at = NOW()"),
        ]
    )

    def _row(prefix: sql.Composable) -> sql.Composed:
        return sql.SQL("({})").format(
            sql.SQL(", ").join(
                sql.SQL("{}.{}").format(prefix, sql.Identifier(c)) for c in POSTGIS_PAYLOAD_COLUMNS
            )
        )

    excluded = sql.SQL("EXCLUDED")
    guard = sql.SQL(
        "EXCLUDED.event_timestamp > {t}.event_timestamp"
        " OR (EXCLUDED.event_timestamp = {t}.event_timestamp"
        " AND {new} IS DISTINCT FROM {old})"
    ).format(t=target, new=_row(excluded), old=_row(target))

    return sql.SQL(
        "INSERT INTO {schema}.{table} AS {t} ({columns}) VALUES ({values})"
        " ON CONFLICT ({key}) DO UPDATE SET {assignments}"
        " WHERE {guard}"
    ).format(
        schema=sql.Identifier(schema),
        table=sql.Identifier(POSTGIS_TABLE),
        t=target,
        columns=sql.SQL(", ").join(sql.Identifier(c) for c in columns),
        values=sql.SQL(", ").join(values),
        key=sql.SQL(", ").join(sql.Identifier(c) for c in POSTGIS_KEY),
        assignments=assignments,
        guard=guard,
    )


def to_params(row: Mapping[str, Any]) -> dict[str, Any]:
    """A ``POSTGIS_SINK_SCHEMA`` row -> named upsert parameters.

    Raises ``ValueError`` if the row's keys are not exactly the contract's columns.
    """
    expected = POSTGIS_SINK_SCHEMA.fieldNames()
    if sorted(row) != sorted(expected):
        raise ValueError(f"PostGIS sink row keys {sorted(row)} != contract {sorted(expected)}")
    params = {name: row[name] for name in expected if name != "event_timestamp_us"}
    params["event_timestamp"] = micros_to_utc(int(row["event_timestamp_us"]))
    return params


def _chunks(rows: Iterable[Mapping[str, Any]], size: int) -> Iterator[list[dict[str, Any]]]:
    iterator = iter(rows)
    while chunk := [to_params(row) for row in islice(iterator, size)]:
        yield chunk


def upsert_points(
    conn: psycopg.Connection[Any],
    rows: Iterable[Mapping[str, Any]],
    *,
    schema: str = POSTGIS_DEFAULT_SCHEMA,
    chunk_size: int = DEFAULT_CHUNK_SIZE,
) -> int:
    """Upsert ``rows`` (at most one per device) in one transaction.

    Returns the number of rows inserted or updated; an identical or stale
    replay returns 0.
    """
    if chunk_size < 1:
        raise ValueError("chunk_size must be >= 1")
    statement = upsert_statement(schema)
    changed = 0
    with conn.transaction(), conn.cursor() as cur:
        for chunk in _chunks(rows, chunk_size):
            cur.executemany(statement, chunk)
            changed += max(cur.rowcount, 0)
    return changed
