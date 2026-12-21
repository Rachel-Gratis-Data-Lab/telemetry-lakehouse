"""Versioned, idempotent DDL for the PostGIS spatial sink.

``ensure_spatial_schema`` brings a PostgreSQL schema up to the latest
``MIGRATIONS`` version:

1. In one transaction, take a transaction-scoped advisory lock for the
   target schema, so concurrent starters serialize instead of racing.
2. Create the schema and the ``telemetry_gold_schema_migrations`` ledger if
   absent.
3. Apply, in order, every migration whose version is not in the ledger, and
   record it.

Each statement is also ``IF NOT EXISTS``, so a database that already has the
objects (e.g. created by hand from the docs) converges without errors.
Running it again is a no-op. Identifiers are composed with
``psycopg.sql.Identifier``, never by string formatting.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

import psycopg
from psycopg import sql

from telemetry_lakehouse.contracts.postgis import (
    POSTGIS_DEFAULT_SCHEMA,
    POSTGIS_DEVICE_TYPE_INDEX,
    POSTGIS_GEOM_INDEX,
    POSTGIS_MIGRATIONS_TABLE,
    POSTGIS_SRID,
    POSTGIS_TABLE,
)


class SpatialSchemaVersionError(RuntimeError):
    """The database has a newer sink schema version than this code knows."""


@dataclass(frozen=True)
class Migration:
    """One schema version; ``statements`` are templates filled in by ``render``."""

    version: int
    name: str
    statements: tuple[sql.SQL, ...]


_V1_STATEMENTS: tuple[sql.SQL, ...] = (
    sql.SQL("CREATE EXTENSION IF NOT EXISTS postgis"),
    sql.SQL(
        """
        CREATE TABLE IF NOT EXISTS {schema}.{table} (
            device_id          TEXT                     PRIMARY KEY,
            device_type        TEXT                     NOT NULL,
            event_id           TEXT                     NOT NULL,
            event_timestamp    TIMESTAMPTZ              NOT NULL,
            latitude           DOUBLE PRECISION         NOT NULL,
            longitude          DOUBLE PRECISION         NOT NULL,
            geom               geometry(Point, {srid})    NOT NULL,
            battery_pct        DOUBLE PRECISION,
            signal_rssi_dbm    INTEGER,
            temperature_c      DOUBLE PRECISION,
            humidity_pct       DOUBLE PRECISION,
            pressure_hpa       DOUBLE PRECISION,
            wind_speed_mps     DOUBLE PRECISION,
            extra_metrics      JSONB,
            updated_at         TIMESTAMPTZ              NOT NULL DEFAULT NOW()
        )
        """
    ),
    sql.SQL("CREATE INDEX IF NOT EXISTS {geom_index} ON {schema}.{table} USING GIST (geom)"),
    sql.SQL(
        "CREATE INDEX IF NOT EXISTS {device_type_index} ON {schema}.{table} (device_type)"
    ),
)

MIGRATIONS: tuple[Migration, ...] = (
    Migration(version=1, name="create telemetry_gold_spatial", statements=_V1_STATEMENTS),
)

LATEST_VERSION: int = MIGRATIONS[-1].version


def _parts(schema: str) -> dict[str, sql.Composable]:
    return {
        "schema": sql.Identifier(schema),
        "table": sql.Identifier(POSTGIS_TABLE),
        "geom_index": sql.Identifier(POSTGIS_GEOM_INDEX),
        "device_type_index": sql.Identifier(POSTGIS_DEVICE_TYPE_INDEX),
        "ledger": sql.Identifier(POSTGIS_MIGRATIONS_TABLE),
        "srid": sql.Literal(POSTGIS_SRID),
    }


def render(statement: sql.SQL, schema: str = POSTGIS_DEFAULT_SCHEMA) -> sql.Composed:
    """``statement`` with the sink's identifiers (and SRID) filled in for ``schema``."""
    return statement.format(**_parts(schema))


_CREATE_SCHEMA = sql.SQL("CREATE SCHEMA IF NOT EXISTS {schema}")
_CREATE_LEDGER = sql.SQL(
    """
    CREATE TABLE IF NOT EXISTS {schema}.{ledger} (
        version     INTEGER      PRIMARY KEY,
        name        TEXT         NOT NULL,
        applied_at  TIMESTAMPTZ  NOT NULL DEFAULT NOW()
    )
    """
)
_SELECT_APPLIED = sql.SQL("SELECT version FROM {schema}.{ledger}")
_RECORD = sql.SQL("INSERT INTO {schema}.{ledger} (version, name) VALUES (%s, %s)")
_LOCK = sql.SQL("SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))")


def ensure_spatial_schema(
    conn: psycopg.Connection[Any], schema: str = POSTGIS_DEFAULT_SCHEMA
) -> int:
    """Apply missing migrations to ``schema`` and return its schema version.

    Raises ``SpatialSchemaVersionError`` if the ledger records a version newer
    than ``LATEST_VERSION`` (the database was migrated by newer code).
    """
    with conn.transaction(), conn.cursor() as cur:
        cur.execute(_LOCK, (f"{schema}.{POSTGIS_TABLE}",))
        cur.execute(render(_CREATE_SCHEMA, schema))
        cur.execute(render(_CREATE_LEDGER, schema))
        cur.execute(render(_SELECT_APPLIED, schema))
        applied = {int(row[0]) for row in cur.fetchall()}
        unknown = sorted(v for v in applied if v > LATEST_VERSION)
        if unknown:
            raise SpatialSchemaVersionError(
                f"{schema}.{POSTGIS_TABLE} is at schema version {unknown[-1]}, newer than "
                f"this code's {LATEST_VERSION}; upgrade telemetry-lakehouse"
            )
        for migration in MIGRATIONS:
            if migration.version in applied:
                continue
            for statement in migration.statements:
                cur.execute(render(statement, schema))
            cur.execute(render(_RECORD, schema), (migration.version, migration.name))
            applied.add(migration.version)
    return max(applied)
