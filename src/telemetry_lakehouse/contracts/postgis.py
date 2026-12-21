"""PostGIS spatial sink constants: table, indexes, SRID and column roles.

The sink keeps one row per device in PostgreSQL holding its latest Silver
reading as a ``geometry(Point, 4326)``. Coordinates stay in WGS 84
(EPSG:4326), exactly as Silver validated them; nothing is reprojected.
"""

from __future__ import annotations

from telemetry_lakehouse.contracts.schemas import POSTGIS_KEY, POSTGIS_SINK_SCHEMA

# WGS 84 (EPSG:4326): the only spatial reference system the sink stores.
POSTGIS_SRID = 4326

# Default PostgreSQL schema; tests pass an isolated one.
POSTGIS_DEFAULT_SCHEMA = "public"

POSTGIS_TABLE = "telemetry_gold_spatial"
POSTGIS_GEOM_INDEX = "idx_telemetry_gold_spatial_geom"
POSTGIS_DEVICE_TYPE_INDEX = "idx_telemetry_gold_spatial_device_type"
# Applied DDL versions (see ``gold/postgis/ddl.py``).
POSTGIS_MIGRATIONS_TABLE = "telemetry_gold_schema_migrations"

# Columns written from ``POSTGIS_SINK_SCHEMA`` (``event_timestamp_us`` lands as
# ``event_timestamp``); ``geom`` is derived from (longitude, latitude).
POSTGIS_COLUMNS: tuple[str, ...] = tuple(
    "event_timestamp" if name == "event_timestamp_us" else name
    for name in POSTGIS_SINK_SCHEMA.fieldNames()
)

# Columns compared to decide whether a same-timestamp reading changed the row
# (every written column except the key and the timestamp itself).
POSTGIS_PAYLOAD_COLUMNS: tuple[str, ...] = tuple(
    name for name in POSTGIS_COLUMNS if name not in POSTGIS_KEY and name != "event_timestamp"
)
