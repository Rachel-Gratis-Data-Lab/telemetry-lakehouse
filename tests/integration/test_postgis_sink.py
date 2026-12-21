"""PostGIS spatial sink against the live ``telemetry-postgres`` (postgis/postgis:16-3.5).

- DDL: SRID 4326 Point column, GiST index, idempotent versioned migrations.
- Upsert: replays change nothing; stale readings never overwrite newer ones.
- Spatial queries around Bourne / Buzzards Bay, served by the GiST index.
- End to end: Kafka -> Bronze -> Silver -> PostGIS on RustFS + PostgreSQL.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from psycopg import sql
from pyspark.sql import SparkSession

from telemetry_lakehouse.bronze.ingest import run_bronze_ingest
from telemetry_lakehouse.contracts import (
    POSTGIS_DEVICE_TYPE_INDEX,
    POSTGIS_GEOM_INDEX,
    POSTGIS_MIGRATIONS_TABLE,
    POSTGIS_SINK_SCHEMA,
    POSTGIS_TABLE,
)
from telemetry_lakehouse.gold.postgis.config import (
    POSTGIS_CHECKPOINT,
    PostgisSinkSettings,
    PostgresSettings,
    connect,
)
from telemetry_lakehouse.gold.postgis.ddl import LATEST_VERSION, ensure_spatial_schema
from telemetry_lakehouse.gold.postgis.pipeline import run_postgis_sink
from telemetry_lakehouse.gold.postgis.writer import upsert_points
from telemetry_lakehouse.silver.config import SilverSettings
from telemetry_lakehouse.silver.pipeline import run_silver_pipeline
from telemetry_lakehouse.storage import TableLayout, checkpoint_path

from .support import IntegrationRun, produce_messages

pytestmark = pytest.mark.integration

STREAM_TIMEOUT_S = 300
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
T0 = datetime(2026, 12, 20, 14, 0, 0, tzinfo=UTC)

# (device_id, latitude, longitude): stations in and around Buzzards Bay, plus decoys.
BOURNE = ("stn-bourne", 41.7405, -70.5989)
BUZZARDS_BAY = ("stn-buzzards-bay", 41.7454, -70.6176)  # ~1.6 km W of Bourne
WAREHAM = ("stn-wareham", 41.7615, -70.7198)  # ~10 km W
WOODS_HOLE = ("stn-woods-hole", 41.5265, -70.6731)  # ~25 km S
PROVIDENCE = ("stn-providence", 41.8240, -71.4128)  # ~68 km W (cell drmn5's neighbourhood)
NANTUCKET = ("stn-nantucket", 41.2835, -70.0995)
LONDON = ("stn-london", 51.5074, -0.1278)
STATIONS = [BOURNE, BUZZARDS_BAY, WAREHAM, WOODS_HOLE, PROVIDENCE, NANTUCKET, LONDON]

# Buzzards Bay / Bourne bounding box (lon_min, lat_min, lon_max, lat_max), WGS 84.
BUZZARDS_BAY_BBOX = (-70.75, 41.50, -70.45, 41.80)
IN_BBOX = {BOURNE[0], BUZZARDS_BAY[0], WAREHAM[0], WOODS_HOLE[0]}
WITHIN_15_KM_OF_BOURNE = {BOURNE[0], BUZZARDS_BAY[0], WAREHAM[0]}


def _micros(ts: datetime) -> int:
    return (ts - EPOCH) // timedelta(microseconds=1)


def point(
    station: tuple[str, float, float], ts: datetime = T0, event_id: str | None = None, **values: Any
) -> dict[str, Any]:
    """A ``POSTGIS_SINK_SCHEMA`` row for ``station`` at ``ts``."""
    device_id, lat, lon = station
    row: dict[str, Any] = {name: None for name in POSTGIS_SINK_SCHEMA.fieldNames()}
    row.update(
        device_id=device_id,
        device_type="buoy" if device_id == WOODS_HOLE[0] else "weather_station",
        event_id=event_id or f"evt-{device_id}-{_micros(ts)}",
        event_timestamp_us=_micros(ts),
        latitude=lat,
        longitude=lon,
        battery_pct=88.0,
        signal_rssi_dbm=-74,
        temperature_c=4.0,
    )
    row.update(values)
    return row


def _table(schema: str) -> sql.Composed:
    return sql.SQL("{}.{}").format(sql.Identifier(schema), sql.Identifier(POSTGIS_TABLE))


def snapshot(settings: PostgresSettings, schema: str) -> dict[str, tuple[Any, ...]]:
    """Every row (including ``updated_at`` and the geometry as WKT/SRID) keyed by device."""
    query = sql.SQL(
        "SELECT device_id, device_type, event_id, event_timestamp, latitude, longitude,"
        " ST_AsText(geom), ST_SRID(geom), battery_pct, signal_rssi_dbm, temperature_c,"
        " humidity_pct, pressure_hpa, wind_speed_mps, extra_metrics, updated_at"
        " FROM {} ORDER BY device_id"
    ).format(_table(schema))
    with connect(settings) as conn:
        return {row[0]: tuple(row) for row in conn.execute(query).fetchall()}


def upsert(settings: PostgresSettings, schema: str, rows: list[dict[str, Any]]) -> int:
    with connect(settings) as conn:
        return upsert_points(conn, rows, schema=schema)


@pytest.fixture()
def spatial(postgres_settings: PostgresSettings, pg_schema: str) -> str:
    """``pg_schema`` with the sink table created."""
    with connect(postgres_settings) as conn:
        assert ensure_spatial_schema(conn, pg_schema) == LATEST_VERSION
    return pg_schema


# ---------------------------------------------------------------------------
# DDL
# ---------------------------------------------------------------------------


def test_ddl_creates_srid_4326_points_with_gist_index(
    postgres_settings: PostgresSettings, pg_schema: str
) -> None:
    with connect(postgres_settings) as conn:
        assert ensure_spatial_schema(conn, pg_schema) == LATEST_VERSION
        assert ensure_spatial_schema(conn, pg_schema) == LATEST_VERSION  # re-run: no-op

        geometry = conn.execute(
            "SELECT srid, type, coord_dimension FROM geometry_columns"
            " WHERE f_table_schema = %s AND f_table_name = %s AND f_geometry_column = 'geom'",
            (pg_schema, POSTGIS_TABLE),
        ).fetchall()
        assert geometry == [(4326, "POINT", 2)]

        indexes = dict(
            conn.execute(
                "SELECT indexname, indexdef FROM pg_indexes"
                " WHERE schemaname = %s AND tablename = %s",
                (pg_schema, POSTGIS_TABLE),
            ).fetchall()
        )
        assert "USING gist (geom)" in indexes[POSTGIS_GEOM_INDEX]
        assert "(device_type)" in indexes[POSTGIS_DEVICE_TYPE_INDEX]
        assert "UNIQUE" in indexes[f"{POSTGIS_TABLE}_pkey"]
        assert "(device_id)" in indexes[f"{POSTGIS_TABLE}_pkey"]

        columns = dict(
            conn.execute(
                "SELECT column_name, udt_name FROM information_schema.columns"
                " WHERE table_schema = %s AND table_name = %s",
                (pg_schema, POSTGIS_TABLE),
            ).fetchall()
        )
        assert columns["geom"] == "geometry"
        assert columns["event_timestamp"] == "timestamptz"
        assert columns["updated_at"] == "timestamptz"
        assert columns["extra_metrics"] == "jsonb"
        assert columns["signal_rssi_dbm"] == "int4"

        ledger = conn.execute(
            sql.SQL("SELECT version, name FROM {}.{}").format(
                sql.Identifier(pg_schema), sql.Identifier(POSTGIS_MIGRATIONS_TABLE)
            )
        ).fetchall()
        assert [version for version, _ in ledger] == [LATEST_VERSION]


def test_ddl_refuses_a_newer_database_version(
    postgres_settings: PostgresSettings, spatial: str
) -> None:
    from telemetry_lakehouse.gold.postgis.ddl import SpatialSchemaVersionError

    ledger = sql.SQL("{}.{}").format(
        sql.Identifier(spatial), sql.Identifier(POSTGIS_MIGRATIONS_TABLE)
    )
    with connect(postgres_settings) as conn:
        conn.execute(
            sql.SQL("INSERT INTO {} (version, name) VALUES (%s, 'from the future')").format(ledger),
            (LATEST_VERSION + 1,),
        )
        conn.commit()
        with pytest.raises(SpatialSchemaVersionError):
            ensure_spatial_schema(conn, spatial)


# ---------------------------------------------------------------------------
# Upsert
# ---------------------------------------------------------------------------


def test_replaying_the_same_batch_changes_nothing(
    postgres_settings: PostgresSettings, spatial: str
) -> None:
    batch = [point(s) for s in STATIONS]
    assert upsert(postgres_settings, spatial, batch) == len(STATIONS)
    before = snapshot(postgres_settings, spatial)
    assert len(before) == len(STATIONS)

    assert upsert(postgres_settings, spatial, batch) == 0
    assert upsert(postgres_settings, spatial, list(reversed(batch))) == 0
    assert snapshot(postgres_settings, spatial) == before  # same rows, same updated_at


def test_stale_readings_never_overwrite_newer_ones(
    postgres_settings: PostgresSettings, spatial: str
) -> None:
    assert upsert(postgres_settings, spatial, [point(BOURNE, T0, temperature_c=4.0)]) == 1
    first = snapshot(postgres_settings, spatial)[BOURNE[0]]

    # Older reading (replayed or late): ignored, even though its values differ.
    older = point(BOURNE, T0 - timedelta(hours=3), temperature_c=-9.0, latitude=41.0)
    assert upsert(postgres_settings, spatial, [older]) == 0
    assert snapshot(postgres_settings, spatial)[BOURNE[0]] == first

    # Same timestamp, identical values: no write.
    assert upsert(postgres_settings, spatial, [point(BOURNE, T0, temperature_c=4.0)]) == 0

    # Same timestamp, corrected values (a Silver update): applied.
    assert upsert(postgres_settings, spatial, [point(BOURNE, T0, temperature_c=4.5)]) == 1
    corrected = snapshot(postgres_settings, spatial)[BOURNE[0]]
    assert corrected[10] == 4.5 and corrected[-1] > first[-1]

    # Newer reading with a moved position: applied, geometry follows.
    newer = point(BOURNE, T0 + timedelta(hours=1), latitude=41.7500, longitude=-70.6000)
    assert upsert(postgres_settings, spatial, [newer]) == 1
    latest = snapshot(postgres_settings, spatial)[BOURNE[0]]
    assert latest[2] == newer["event_id"]
    assert latest[3] == T0 + timedelta(hours=1)
    assert (latest[6], latest[7]) == ("POINT(-70.6 41.75)", 4326)
    assert latest[-1] > corrected[-1]


def test_extra_metrics_are_stored_as_jsonb(
    postgres_settings: PostgresSettings, spatial: str
) -> None:
    extra = '{"firmware_version":"2.4.1","metrics.precipitation_mm":"0.2"}'
    upsert(postgres_settings, spatial, [point(BOURNE, extra_metrics=extra)])
    stored = snapshot(postgres_settings, spatial)[BOURNE[0]][14]
    assert stored == json.loads(extra)
    # Same JSON with different key order and spacing is not a change.
    reordered = '{ "metrics.precipitation_mm": "0.2", "firmware_version": "2.4.1" }'
    assert upsert(postgres_settings, spatial, [point(BOURNE, extra_metrics=reordered)]) == 0


# ---------------------------------------------------------------------------
# Spatial queries
# ---------------------------------------------------------------------------


def test_spatial_queries_around_buzzards_bay_use_the_gist_index(
    postgres_settings: PostgresSettings, spatial: str
) -> None:
    upsert(postgres_settings, spatial, [point(s) for s in STATIONS])
    table = _table(spatial)
    bbox = sql.SQL("geom && ST_MakeEnvelope(%s, %s, %s, %s, 4326)")
    near = sql.SQL("ST_DWithin(geom, ST_SetSRID(ST_MakePoint(%s, %s), 4326), %s)")
    bourne_lon_lat = (BOURNE[2], BOURNE[1])

    with connect(postgres_settings) as conn:

        def devices(predicate: sql.Composable, params: tuple[Any, ...]) -> set[str]:
            query = sql.SQL("SELECT device_id FROM {} WHERE {}").format(table, predicate)
            return {row[0] for row in conn.execute(query, params).fetchall()}

        assert devices(bbox, BUZZARDS_BAY_BBOX) == IN_BBOX
        # 0.15 degrees of planar WGS 84 distance around Bourne.
        assert devices(near, (*bourne_lon_lat, 0.15)) == WITHIN_15_KM_OF_BOURNE
        # Metre-accurate check on the spheroid: same stations within 15 km.
        geography = sql.SQL(
            "ST_DWithin(geom::geography, ST_SetSRID(ST_MakePoint(%s, %s), 4326)::geography, %s)"
        )
        assert devices(geography, (*bourne_lon_lat, 15_000)) == WITHIN_15_KM_OF_BOURNE

        # X is longitude, Y is latitude, for every row.
        mismatched = conn.execute(
            sql.SQL(
                "SELECT count(*) FROM {} WHERE ST_X(geom) <> longitude OR ST_Y(geom) <> latitude"
                " OR ST_SRID(geom) <> 4326"
            ).format(table)
        ).fetchone()
        assert mismatched == (0,)

        # The planner can serve both predicates from the GiST index. With 7 rows it
        # would prefer a sequential scan, so that is disabled for this transaction.
        for predicate, params in ((bbox, BUZZARDS_BAY_BBOX), (near, (*bourne_lon_lat, 0.15))):
            with conn.transaction():
                conn.execute("SET LOCAL enable_seqscan = off")
                plan = conn.execute(
                    sql.SQL("EXPLAIN SELECT device_id FROM {} WHERE {}").format(table, predicate),
                    params,
                ).fetchall()
            text = "\n".join(row[0] for row in plan)
            assert POSTGIS_GEOM_INDEX in text, text


# ---------------------------------------------------------------------------
# End to end
# ---------------------------------------------------------------------------


def _payload(event_id: str, station: tuple[str, float, float], ts: datetime, temp: float) -> str:
    device_id, lat, lon = station
    return json.dumps(
        {
            "schema_version": "1.0",
            "event_id": event_id,
            "device_id": device_id,
            "device_type": "weather_station",
            "event_timestamp": ts.strftime("%Y-%m-%dT%H:%M:%S.000Z"),
            "latitude": lat,
            "longitude": lon,
            "metrics": {"temperature_c": temp},
        }
    )


def test_kafka_bronze_silver_postgis_end_to_end(
    spark: SparkSession,
    integration_run: IntegrationRun,
    postgres_settings: PostgresSettings,
    pg_schema: str,
) -> None:
    run = integration_run
    prefix = run.table_path.rsplit("/", 1)[0]  # s3a://<bucket>/_it/<run_id>
    silver_path, dlq_path = f"{prefix}/silver", f"{prefix}/dlq"
    silver_settings = SilverSettings.from_env()  # SPARK_CHECKPOINT_DIR patched to tmp_path
    sink_settings = PostgisSinkSettings.from_env()
    sink_checkpoint = checkpoint_path(sink_settings.gold.storage, POSTGIS_CHECKPOINT)

    def _ingest(messages: list[tuple[str, str | None]]) -> None:
        produce_messages(run.settings.kafka_bootstrap_servers, run.topic, messages)
        bronze = run_bronze_ingest(
            spark,
            run.settings,
            topic=run.topic,
            consumer_group=run.consumer_group,
            table_path=run.table_path,
            checkpoint_path=run.checkpoint_path,
            available_now=True,
        )
        assert bronze.awaitTermination(STREAM_TIMEOUT_S) and bronze.exception() is None
        silver = run_silver_pipeline(
            spark,
            silver_settings,
            bronze_path=run.table_path,
            silver_path=silver_path,
            dlq_path=dlq_path,
            checkpoint_path=checkpoint_path(silver_settings.storage, TableLayout.SILVER),
            available_now=True,
        )
        assert silver.awaitTermination(STREAM_TIMEOUT_S) and silver.exception() is None

    def _sink(checkpoint: str = sink_checkpoint) -> None:
        query = run_postgis_sink(
            spark,
            sink_settings,
            silver_path=silver_path,
            checkpoint_path=checkpoint,
            schema=pg_schema,
            available_now=True,
        )
        assert query.awaitTermination(STREAM_TIMEOUT_S), "PostGIS sink did not finish"
        assert query.exception() is None

    _ingest(
        [
            ("k0", _payload("e-bourne-1", BOURNE, T0, 1.0)),
            ("k1", _payload("e-bourne-2", BOURNE, T0 + timedelta(minutes=30), 2.0)),
            ("k2", _payload("e-wareham-1", WAREHAM, T0 + timedelta(minutes=5), 3.0)),
            ("k3", _payload("e-london-1", LONDON, T0 + timedelta(minutes=10), 9.0)),
            ("k4", '{"device_id": "broken", '),  # DLQ, never reaches PostGIS
        ]
    )
    _sink()
    rows = snapshot(postgres_settings, pg_schema)
    assert set(rows) == {BOURNE[0], WAREHAM[0], LONDON[0]}
    assert rows[BOURNE[0]][2:4] == ("e-bourne-2", T0 + timedelta(minutes=30))
    assert rows[BOURNE[0]][6:8] == (f"POINT({BOURNE[2]} {BOURNE[1]})", 4326)
    assert rows[BOURNE[0]][10] == 2.0

    # Same checkpoint, nothing new: nothing changes. Fresh checkpoint: the whole
    # Silver snapshot is replayed, and still nothing changes.
    _sink()
    assert snapshot(postgres_settings, pg_schema) == rows
    _sink(checkpoint=f"{sink_checkpoint}-fresh")
    assert snapshot(postgres_settings, pg_schema) == rows

    # A late, older Bourne reading and a newer Wareham reading arrive.
    _ingest(
        [
            ("k5", _payload("e-bourne-late", BOURNE, T0 - timedelta(hours=5), -3.0)),
            ("k6", _payload("e-wareham-2", WAREHAM, T0 + timedelta(hours=2), 5.0)),
        ]
    )
    _sink()
    after = snapshot(postgres_settings, pg_schema)
    assert after[BOURNE[0]] == rows[BOURNE[0]]  # stale reading did not overwrite
    assert after[LONDON[0]] == rows[LONDON[0]]
    assert after[WAREHAM[0]][2:4] == ("e-wareham-2", T0 + timedelta(hours=2))
    assert after[WAREHAM[0]][-1] > rows[WAREHAM[0]][-1]
