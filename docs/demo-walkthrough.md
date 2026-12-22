# Demo Walkthrough — End-to-End Replay

A copy-paste runbook that seeds Kafka with a small, deterministic batch and follows it
through every tier:

- Bronze (byte-faithful landing);
- Silver + DLQ (validation, `extra_metrics`, quarantine codes);
- Gold (hourly rollups, late-reading recompute);
- the PostGIS sink (latest point per device, Buzzards Bay spatial queries);
- DuckDB zero-copy reads of Gold.

It finishes by showing that re-running Gold and PostGIS changes nothing.

Everything runs on the host: a `.venv`, JDK 17, and the Docker Compose stack. Run every
command from the repository root, in one shell, so the exported `.env` variables stay set.

Design background: [architecture.md](architecture.md). Layer details:
[silver-reconciliation.md](silver-reconciliation.md),
[gold-aggregation.md](gold-aggregation.md), [postgis-sink.md](postgis-sink.md).

## The demo batch (`scripts/demo_seed.py`)

All event times are fixed on **2026-12-20 (UTC)**, so every run produces the same bytes.
The script creates the topic with one partition if it is missing, so on a fresh stack
the offsets are 0–11, then 12–13.

**Phase** `initial`**: 12 records**

| Record | Device / cell | Lands in | Shows |
|---|---|---|---|
| `bourne-1410`, `buzzards-bay-1420`, `bourne-1440` | Bourne, Buzzards Bay → `drmv3` | Silver | One Gold window (14:00, `drmv3`) with 3 readings from 2 devices |
| `bourne-v2-1505` | Bourne → `drmv3` | Silver | v2 `firmware_version` + `metrics.precipitation_mm` → `extra_metrics`; Bourne's latest point |
| `wareham-1430` | Wareham → `drmtw` | Silver | Inside the Buzzards Bay box, ~10 km from Bourne |
| `woods-hole-1445` | Woods Hole (`tide_buoy`) → `drmsp` | Silver | Inside the box, ~25 km from Bourne |
| `providence-1415`, `london-1415` | `drmjy`, `gcpvj` | Silver | Out-of-area decoys |
| `malformed-json` | — | DLQ | `INVALID_JSON` |
| `tombstone` | — | DLQ | `NULL_PAYLOAD` (Kafka null value) |
| `missing-device-id` | — | DLQ | `MISSING_REQUIRED_FIELD` |
| `latitude-out-of-range` | latitude 142.5 | DLQ | `INVALID_WGS84_LAT` |

**Phase** `late`**: 2 records**, sent after the first pipeline pass

| Record | Shows |
|---|---|
| `bourne-late-1455` | A late reading in the earlier hour. Gold recomputes the whole 14:00 `drmv3` window: count 3 → 4. PostGIS ignores it, because it is older than Bourne's 15:05 reading. |
| `wareham-1430-duplicate` | A byte-identical re-delivery. The Silver row count, Gold metrics and the PostGIS row all stay unchanged. |

Preview any phase without Kafka:

```bash
.venv/bin/python scripts/demo_seed.py --phase initial --dry-run
```

## 0. Prerequisites and setup

You need:

- Python ≥ 3.11 and [uv](https://docs.astral.sh/uv/);
- **JDK 17** on `PATH` (`java -version` must report 17);
- Docker with Compose v2;
- Terraform, only for the optional IaC check below.

The first Spark start downloads Maven jars into `~/.ivy2`, and the first DuckDB
`INSTALL delta` downloads the extension into `~/.duckdb`, so the first run needs network
access.

```bash
uv venv && uv pip install -e '.[dev]'
source .venv/bin/activate
cp .env.example .env
java -version

# Optional: prove the LocalStack IaC (no stack needed)
terraform -chdir=terraform init -backend=false && terraform -chdir=terraform validate
```

**Start from a clean slate.** The expected counts below assume empty tables and
checkpoints. If you have run the pipeline before, reset first.

> ⚠️ This **deletes** the Kafka, RustFS and PostgreSQL volumes and the local Spark
> checkpoints.

```bash
docker compose down -v
rm -rf checkpoints
```

## 1. Start the stack

```bash
set -a && source .env && set +a
docker compose up -d --wait kafka rustfs postgres
docker compose run --rm rustfs-bucket-init
```

Expected: the three services report `Healthy`, then the init job prints
`bucket 'telemetry-lakehouse' created` (or `already exists`).

## 2. Seed phase `initial`

```bash
python scripts/demo_seed.py --phase initial
```

Expected: `created topic telemetry.raw (1 partition)`, then 12 lines from
`offset 0 bourne-1410 -> silver` to `offset 11 latitude-out-of-range -> dlq:INVALID_WGS84_LAT`.

## 3. Run the pipeline

Each job drains what is available, then exits.

```bash
telemetry-bronze --available-now    # Kafka → Bronze
telemetry-silver --available-now    # Bronze → Silver + DLQ
telemetry-gold --available-now      # Silver change feed → Gold hourly rollups
telemetry-postgis --available-now   # Silver change feed → PostGIS latest point per device
```

## 4. Inspect every tier

```bash
python scripts/show_tables.py --limit 0                     # bronze, silver, dlq, gold, postgis
python scripts/show_tables.py dlq --horizontal              # failure codes at a glance
python scripts/show_tables.py gold postgis --horizontal
```

Expected row counts:

| Table | Rows | What to look for |
|---|---|---|
| bronze | 12 | Every record, verbatim; the tombstone's `raw_payload` is `NULL` |
| silver | 8 | Bourne 15:05: `extra_metrics = {"firmware_version":"2.4.1","metrics.precipitation_mm":"0.2"}`; the other rows have `NULL` |
| dlq | 4 | `INVALID_JSON`, `NULL_PAYLOAD` (`silver_parse`); `MISSING_REQUIRED_FIELD` (`contract_validation`); `INVALID_WGS84_LAT` (`geo_validation`) |
| gold | 6 | See below |
| postgis | 6 | One row per device; `geom_wkt` is `POINT(lon lat)` with `geom_srid` 4326; Bourne is the 15:05 v2 reading |

Gold (all on 2026-12-20, UTC):

| `device_type` | `geohash_prefix` | `window_start` | `event_count` | `distinct_device_count` | Temperature (avg / min / max) |
|---|---|---|---|---|---|
| `tide_buoy` | `drmsp` | 14:00 | 1 | 1 | 5.3 |
| `weather_station` | `drmjy` | 14:00 | 1 | 1 | 2.9 |
| `weather_station` | `drmtw` | 14:00 | 1 | 1 | 4.8 |
| `weather_station` | `drmv3` | 14:00 | **3** | **2** | **4.4 / 4.2 / 4.6** |
| `weather_station` | `drmv3` | 15:00 | 1 | 1 | 4.1 |
| `weather_station` | `gcpvj` | 14:00 | 1 | 1 | 7.5 |

Zero silent loss: Silver (8) + DLQ (4) = Bronze (12).

## 5. Spatial queries on PostGIS

`ST_MakePoint` takes **(longitude, latitude)**. Distances on `geometry` are in degrees;
the `geography` cast gives metres on the spheroid, with no reprojection.

```bash
docker compose exec -T postgres psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" <<'SQL'
-- 1. Buzzards Bay / Bourne bounding box (GiST: geom && envelope) → 4 stations
SELECT device_id, device_type, event_timestamp, ST_AsText(geom) AS geom
FROM telemetry_gold_spatial
WHERE geom && ST_MakeEnvelope(-70.75, 41.50, -70.45, 41.80, 4326)
ORDER BY device_id;

-- 2. Within 0.15° of Bourne (GiST) → 3 stations
SELECT device_id
FROM telemetry_gold_spatial
WHERE ST_DWithin(geom, ST_SetSRID(ST_MakePoint(-70.5989, 41.7405), 4326), 0.15)
ORDER BY device_id;

-- 3. Within 15 km of Bourne on the spheroid (&& prefilter keeps it index-assisted)
SELECT device_id,
       round(ST_Distance(geom::geography,
             ST_SetSRID(ST_MakePoint(-70.5989, 41.7405), 4326)::geography)) AS metres
FROM telemetry_gold_spatial
WHERE geom && ST_Expand(ST_SetSRID(ST_MakePoint(-70.5989, 41.7405), 4326), 0.25)
  AND ST_DWithin(geom::geography,
                 ST_SetSRID(ST_MakePoint(-70.5989, 41.7405), 4326)::geography, 15000)
ORDER BY metres;

-- 4. Optional: the GiST index serves the bounding-box predicate
SET enable_seqscan = off;
EXPLAIN SELECT device_id FROM telemetry_gold_spatial
WHERE geom && ST_MakeEnvelope(-70.75, 41.50, -70.45, 41.80, 4326);
SQL
```

Expected:

1. `stn-bourne`, `stn-buzzards-bay`, `stn-wareham`, `stn-woods-hole`. Providence and
London are filtered out.
2. `stn-bourne`, `stn-buzzards-bay`, `stn-wareham`.
3. The same three, with distances of roughly 0, 1,600 and 10,500 metres.
4. The plan shows `Bitmap Index Scan on idx_telemetry_gold_spatial_geom`. With only 6
rows, PostgreSQL would otherwise choose a sequential scan.

## 6. DuckDB zero-copy read of Gold

DuckDB's `delta` extension reads Gold's `_delta_log` and Parquet files in place in
RustFS and resolves name-mode column mapping. Nothing is exported or copied.

First, define a small shell helper. It opens an in-memory DuckDB, configures S3 access
to RustFS from the exported `RUSTFS_*` / `AWS_REGION` values, and runs one query, with
`{gold}` standing for the Gold table's `delta_scan`. It does the same setup as
`tests/unit/duckdb_support.create_rustfs_secret`.

```bash
gold_sql() {
  .venv/bin/python - "$1" <<'PY'
import os
import sys
from urllib.parse import urlparse

import duckdb


def lit(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


endpoint = urlparse(os.environ["RUSTFS_ENDPOINT"])
con = duckdb.connect()
con.sql("INSTALL delta; LOAD delta; SET TimeZone = 'UTC';")
con.sql(
    "CREATE SECRET rustfs (TYPE s3,"
    f" KEY_ID {lit(os.environ['RUSTFS_ACCESS_KEY'])},"
    f" SECRET {lit(os.environ['RUSTFS_SECRET_KEY'])},"
    f" REGION {lit(os.environ['AWS_REGION'])},"
    f" ENDPOINT {lit(endpoint.netloc)}, URL_STYLE 'path',"
    f" USE_SSL {'true' if endpoint.scheme == 'https' else 'false'})"
)
gold = f"delta_scan('s3://{os.environ['RUSTFS_BUCKET']}/gold/telemetry_hourly')"
con.sql(sys.argv[1].replace("{gold}", gold)).show(max_rows=100)
PY
}
```

Then read Gold in place:

```bash
gold_sql "SELECT column_name, column_type FROM (DESCRIBE SELECT * FROM {gold})"
gold_sql "SELECT device_type, geohash_prefix, window_start, event_count, distinct_device_count,
                 round(avg_temperature_c, 3) AS avg_temperature_c, max_temperature_c, updated_at
          FROM {gold} ORDER BY window_start, device_type, geohash_prefix"
```

Expected:

- `DESCRIBE` lists the 20 logical `GOLD_SCHEMA` columns (`device_type`, …,
`updated_at`), not the physical `col-<uuid>` Parquet names.
- The 6 rows match the Gold table in step 4.

## 7. Seed phase `late` and re-run

First, note the PostGIS rows as they are now:

```bash
docker compose exec -T postgres psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c \
  "SELECT device_id, event_timestamp, updated_at FROM telemetry_gold_spatial ORDER BY device_id;"
```

Then send the late batch and run the whole pipeline again:

```bash
python scripts/demo_seed.py --phase late    # offsets 12-13
telemetry-bronze --available-now
telemetry-silver --available-now
telemetry-gold --available-now
telemetry-postgis --available-now
python scripts/show_tables.py --limit 0 # add --horizontal if desired
```

Expected:

| Table   | Rows | Change                                                                                                                                                                                                                                                                                                  |
| ------- | ---- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| bronze  | 14   | +2: Bronze keeps the duplicate as well                                                                                                                                                                                                                                                                  |
| silver  | 9    | +1: the late Bourne reading. The Wareham duplicate matched its existing row: still one row per (`device_id`, `event_timestamp`), and only lineage columns (`ingested_at`, `kafka_offset`, `processed_at`) moved.                                                                                        |
| dlq     | 4    | Unchanged                                                                                                                                                                                                                                                                                               |
| gold    | 6    | Same windows. `weather_station / drmv3 / 14:00` **is now** `event_count` **4**: avg ≈ 4.55, max 5.0, recomputed over all four Silver readings, not just the late one. Only that row's `updated_at` moved. Wareham's window was recomputed too, but its metrics were identical, so it was not rewritten. |
| postgis | 6    | Unchanged. Bourne is still the 15:05 v2 point: the 14:55 reading is stale. Wareham's duplicate wrote nothing. Re-run the `psql` query above: every `updated_at` is the same.                                                                                                                            |

## 8. Idempotency: re-run Gold and PostGIS with no new data

Take a snapshot, re-run both jobs on their existing checkpoints, then take another
snapshot. `snapshot` uses `gold_sql` from step 6, so define that first if this is a new
shell.

```bash
snapshot() {
  docker compose exec -T postgres psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -At -c \
    "SELECT device_id, event_timestamp, updated_at FROM telemetry_gold_spatial ORDER BY device_id;"
  gold_sql "SELECT device_type, geohash_prefix, window_start, event_count, updated_at
            FROM {gold} ORDER BY window_start, device_type, geohash_prefix"
}

before="$(snapshot)"
telemetry-gold --available-now
telemetry-postgis --available-now
after="$(snapshot)"
diff <(echo "$before") <(echo "$after") && echo "no change: Gold and PostGIS are idempotent"
```

Expected: `diff` prints nothing, then `no change: …`.

- With the same checkpoint and no new Silver changes, Gold processes nothing and commits
nothing.
- The PostGIS guard rejects identical rows, so `updated_at` never moves on a replay.

For a stronger check, delete a checkpoint so the job replays the whole Silver snapshot.
The result is still no change. Gold MERGEs 0 updated / 0 inserted / 0 deleted, and
PostGIS leaves every `updated_at` alone:

```bash
rm -rf checkpoints/gold/telemetry_hourly checkpoints/gold/postgis_spatial
telemetry-gold --available-now
telemetry-postgis --available-now
replay="$(snapshot)"
diff <(echo "$before") <(echo "$replay") && echo "fresh-checkpoint replay: no change"
```

## 9. Teardown

```bash
docker compose down                     # stop the stack; keeps volumes (tables, topic, PostGIS)
```

For a full reset before another demo run:

```bash
docker compose down -v && rm -rf checkpoints
```

**Re-seeding without a reset.** Sending a phase again adds new Kafka records at new
offsets, so the tiers react differently:

- Bronze grows, because it is byte-faithful.
- The DLQ grows, because it is insert-only on Kafka coordinates.
- Silver row counts, Gold metrics and PostGIS rows stay the same.

That is itself a demonstration of idempotent reconciliation, but the counts in steps 4
and 7 will no longer match.

## Troubleshooting

| Symptom | Fix |
|---|---|
| `Missing required environment variable(s) for demo_seed` | `cp .env.example .env`, or export `KAFKA_BOOTSTRAP_SERVERS` / `KAFKA_TELEMETRY_TOPIC` |
| Seeding hangs, then fails with undelivered messages | Kafka is not up: `docker compose up -d --wait kafka` |
| Counts are higher than the tables above | Data from earlier runs: reset as in step 0 |
| `SilverChangeFeedDisabledError` | Silver predates M2; reset as in step 0 |

For other failures, see [testing.md § Troubleshooting](testing.md#troubleshooting).
