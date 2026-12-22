# PostGIS Spatial Sink — Silver → PostgreSQL `telemetry_gold_spatial`

Module: `telemetry_lakehouse.gold.postgis` · CLI: `telemetry-postgis` · Contracts:
`telemetry_lakehouse.contracts` (`POSTGIS_SINK_SCHEMA`, `contracts/postgis.py`) · Status: M2

Shared storage, configuration and dependencies are described in
[architecture.md](architecture.md) §4–§7.

The sink streams the Silver table's Change Data Feed (CDF), the same feed Gold reads, and
keeps **one row per device** in PostgreSQL + PostGIS: the device's latest reading, with
its position as a `geometry(Point, 4326)`.

- A GiST index on `geom` serves locational queries (`&&`, `ST_DWithin`, `ST_Intersects`).
- Writes are guarded `INSERT … ON CONFLICT (device_id) DO UPDATE … WHERE …` upserts.
  A replay never duplicates a row, and a stale reading never overwrites a newer one.
- Coordinates stay in WGS 84 (EPSG:4326) exactly as Silver validated them. Nothing is
  reprojected, at write time or at query time.

## 1. Pipeline

```text
Silver Delta (CDF) ──readStream(readChangeFeed, maxFilesPerTrigger)──► foreachBatch
                                                                          │
                 latest_per_device: insert / update_postimage rows only
                    → row_number() per device_id, newest event_timestamp first
                    → POSTGIS_SINK_SCHEMA (event_timestamp as epoch micros)
                                                                          │
                 toLocalIterator → upsert_points (one PostgreSQL transaction)
                                                                          ▼
                                              PostgreSQL  <schema>.telemetry_gold_spatial
```

There is one streaming query (`gold_postgis_spatial`) with one checkpoint,
`${SPARK_CHECKPOINT_DIR}/gold/postgis_spatial`. The sink is independent of the Gold
rollups: both read Silver's change feed, each with its own checkpoint.

| Function | Module | Responsibility |
|---|---|---|
| `PostgresSettings.from_env()` | `config` | `POSTGRES_HOST/PORT/DB/USER/PASSWORD`; port 1–65535; password as `SecretStr` |
| `PostgisSinkSettings.from_env()` | `config` | `gold: GoldSettings` + `postgres: PostgresSettings`; names every missing variable in one error |
| `connect()` | `config` | `psycopg.connect` with keyword arguments (no URL holding the password) |
| `ensure_spatial_schema()` | `ddl` | Versioned, idempotent migrations (§3) |
| `latest_per_device()` | `transform` | One row per device from a CDF batch, native expressions only |
| `upsert_statement()` / `upsert_points()` | `writer` | Guarded `ON CONFLICT` upsert (§4) |
| `run_postgis_sink()` | `pipeline` | Wires the above; Silver path, checkpoint and PostgreSQL schema are overridable (used by tests) |

## 2. Contract

### `telemetry_gold_spatial` (PostgreSQL)

| Column | Type | Source |
|---|---|---|
| `device_id` | `TEXT PRIMARY KEY` | Silver `device_id` (the `ON CONFLICT` key) |
| `device_type`, `event_id` | `TEXT NOT NULL` | Silver |
| `event_timestamp` | `TIMESTAMPTZ NOT NULL` | Silver `event_timestamp` (UTC) |
| `latitude`, `longitude` | `DOUBLE PRECISION NOT NULL` | Silver, WGS 84 |
| `geom` | `geometry(Point, 4326) NOT NULL` | `ST_SetSRID(ST_MakePoint(longitude, latitude), 4326)` |
| `battery_pct`, `temperature_c`, `humidity_pct`, `pressure_hpa`, `wind_speed_mps` | `DOUBLE PRECISION` | Silver |
| `signal_rssi_dbm` | `INTEGER` | Silver |
| `extra_metrics` | `JSONB` | Silver `extra_metrics` JSON text (NULL when empty) |
| `updated_at` | `TIMESTAMPTZ NOT NULL DEFAULT NOW()` | When the row last changed |

Indexes: the primary key on `device_id`, `idx_telemetry_gold_spatial_geom` (`USING GIST
(geom)`) and `idx_telemetry_gold_spatial_device_type` (B-tree on `device_type`).

### `POSTGIS_SINK_SCHEMA` (Spark → driver)

The rows Spark hands to the upsert are Silver columns in table order, minus `geom` (built
in SQL) and `updated_at` (set by PostgreSQL). `event_timestamp` travels as
`event_timestamp_us`, epoch microseconds. The driver turns it into an aware UTC
`datetime` exactly. `DataFrame.collect()` would instead return a naive datetime in the
Python process's local time zone.

Table, index, SRID and column constants live in `contracts/postgis.py`.

## 3. DDL: versioned, idempotent migrations

`ensure_spatial_schema(conn, schema)` runs in one transaction:

1. Take `pg_advisory_xact_lock` keyed on `<schema>.telemetry_gold_spatial`, so two
   starters serialize instead of racing.
2. `CREATE SCHEMA IF NOT EXISTS` and the ledger table
   `telemetry_gold_schema_migrations(version, name, applied_at)`.
3. Apply, in order, each entry of `ddl.MIGRATIONS` whose version is not in the ledger,
   and record it.

Version 1 is `CREATE EXTENSION IF NOT EXISTS postgis`, the table and both indexes.
Every statement is also `IF NOT EXISTS`, so a database whose objects were created by hand
converges without errors. Re-running is a no-op. If the ledger holds a version newer than
the code knows, the sink stops with `SpatialSchemaVersionError` instead of writing to a
table it does not understand.

A future change (for example a new column) is a new `Migration(version=2, …)` appended
to `MIGRATIONS`. Applied migrations are never edited.

## 4. Upsert semantics

```text
INSERT INTO <schema>.telemetry_gold_spatial AS t (...) VALUES (..., ST_SetSRID(ST_MakePoint(lon, lat), 4326))
ON CONFLICT (device_id) DO UPDATE SET <every column> = EXCLUDED.<column>, updated_at = NOW()
WHERE EXCLUDED.event_timestamp > t.event_timestamp
   OR (EXCLUDED.event_timestamp = t.event_timestamp
       AND (EXCLUDED.<payload columns>) IS DISTINCT FROM (t.<payload columns>))
```

| Incoming reading vs. stored row | Result |
|---|---|
| New device | Inserted |
| Later `event_timestamp` | Row replaced; `updated_at` advances |
| Same `event_timestamp`, any value differs (a Silver correction of that reading) | Row replaced; `updated_at` advances |
| Same `event_timestamp`, identical values (a replay) | Nothing written; `updated_at` unchanged |
| Earlier `event_timestamp` (a late or replayed older reading) | Nothing written |

- **Within a batch:** `latest_per_device` keeps only `insert` and `update_postimage`
  rows. An `update_preimage` is the row *before* an update, so it is never a device's
  position. It then takes `row_number() = 1` per `device_id`, ordered by
  `event_timestamp`, `_commit_version`, `ingested_at`, `kafka_partition`, `kafka_offset`
  (all descending). The upsert therefore sees at most one row per device, and a late
  reading older than the batch's newest reading for that device is dropped before it
  reaches PostgreSQL.
- **Across batches:** the `WHERE` guard decides. A late reading of any age is compared
  with the stored row and loses to it.
- `IS DISTINCT FROM` is null-safe. JSONB compares by value, so a replay with differently
  ordered keys is not a change.
- Each micro-batch is one PostgreSQL transaction, written in `executemany` chunks of 1,000.

**Delivery.** The PostgreSQL commit and the Spark checkpoint commit are separate. If the
job dies between them, Spark replays the batch, and the guard turns the replay into a
no-op. Every reading therefore takes effect once. The same holds when the checkpoint is
deleted (§7). Silver never deletes rows, so the sink never deletes either.

## 5. Spatial queries

Coordinates are WGS 84, so planar distances are in **degrees**. For metres, cast to
`geography`: that is the same coordinates on the spheroid, not a reprojection. A geography
predicate cannot use the geometry GiST index, so prefilter with `&&` when the table is
large.

```sql
-- Stations in a Buzzards Bay / Bourne bounding box (GiST index: geom && envelope)
SELECT device_id, device_type, event_timestamp, ST_AsText(geom)
FROM telemetry_gold_spatial
WHERE geom && ST_MakeEnvelope(-70.75, 41.50, -70.45, 41.80, 4326);

-- Within 0.15° of Bourne, MA (GiST index)
SELECT device_id
FROM telemetry_gold_spatial
WHERE ST_DWithin(geom, ST_SetSRID(ST_MakePoint(-70.5989, 41.7405), 4326), 0.15);

-- Within 15 km of Bourne, on the spheroid (index-assisted by the && prefilter)
SELECT device_id,
       round(ST_Distance(geom::geography,
             ST_SetSRID(ST_MakePoint(-70.5989, 41.7405), 4326)::geography)) AS metres
FROM telemetry_gold_spatial
WHERE geom && ST_Expand(ST_SetSRID(ST_MakePoint(-70.5989, 41.7405), 4326), 0.25)
  AND ST_DWithin(geom::geography,
                 ST_SetSRID(ST_MakePoint(-70.5989, 41.7405), 4326)::geography, 15000);
```

`ST_MakePoint` takes **(longitude, latitude)**. With only a handful of rows, PostgreSQL
prefers a sequential scan. `SET enable_seqscan = off` shows the index plan
(`Bitmap Index Scan on idx_telemetry_gold_spatial_geom`).

## 6. Running

```bash
set -a && source .env && set +a
docker compose up -d --wait postgres
telemetry-postgis --init-only       # create/upgrade the table + indexes, then exit (no Spark)
telemetry-postgis                   # continuous micro-batches over Silver's change feed
telemetry-postgis --available-now   # process current Silver changes, then exit
# equivalently: python -m telemetry_lakehouse.gold.postgis.pipeline [--available-now]
scripts/show_tables.py postgis      # rows, with geom as WKT + SRID (no Spark start)
```

The sink applies the DDL itself on every start, so `--init-only` is optional.

## 7. Operations

- **Deleting the checkpoint** replays the current Silver snapshot (every row arrives as an
  `insert`). This is safe: identical rows are not rewritten and `updated_at` does not
  move. It re-reads all of Silver.
- **Rebuilding Silver** (see [gold-aggregation.md §8](gold-aggregation.md#8-operations))
  also requires deleting `${SPARK_CHECKPOINT_DIR}/gold/postgis_spatial`, because Silver's
  history restarted.
- **Resetting PostgreSQL** (`DROP TABLE telemetry_gold_spatial,
  telemetry_gold_schema_migrations` or `docker compose down -v`): delete the sink
  checkpoint too, so the next run reloads every device from Silver.
- **Backpressure.** `SPARK_MAX_FILES_PER_TRIGGER` caps how many Silver change files each
  micro-batch reads.
- **Silver must have Change Data Feed**, as for Gold. Otherwise the sink stops with
  `SilverChangeFeedDisabledError`.
- **Connection settings** are `POSTGRES_*` only. `DATABASE_URL` in `.env` is not read, so
  the password is never parsed out of a URL.

## 8. Known limitations / next steps

- Each batch's rows (at most one per device) go through the Spark driver. That is fine
  for this stack's fleet sizes. A very large fleet would want a partition-parallel writer
  or a staging table with `COPY` (see
  [local-to-production.md §6](local-to-production.md#6-high-volume-scaling)).
- Connections are plaintext on localhost; production needs `sslmode=verify-full`
  ([local-to-production.md §5](local-to-production.md#5-security)).
- The table keeps only the latest point per device. A track history (for example a
  time-partitioned `telemetry_gold_spatial_history`) would be a separate table.
- Only the `public` schema is used by the CLI; tests use isolated `it_<run_id>` schemas
  through `run_postgis_sink(schema=...)`.
