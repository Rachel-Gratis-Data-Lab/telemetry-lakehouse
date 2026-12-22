# Gold Hourly Rollups — Silver → Gold (Liquid Clustering, Iceberg-compatible)

Module: `telemetry_lakehouse.gold` · CLI: `telemetry-gold` · Contracts:
`telemetry_lakehouse.contracts` (`GOLD_SCHEMA`, `contracts/gold.py`) · Status: M2

Shared storage, configuration and dependencies are described in
[architecture.md](architecture.md) §4–§7.

Gold streams the Silver table's Change Data Feed (CDF) and keeps one row per
(`device_type`, `geohash_prefix`, hourly window) with count, min, max and average
metrics:

- Each micro-batch recomputes **only the windows it touched**.
- A recomputed window always covers **every** Silver row in it, so a late reading is
  folded into its hour instead of replacing the hour's rollup.
- Writes are `MERGE INTO` only. The table uses Liquid Clustering and an
  Iceberg-compatible layout.
- DuckDB reads the table zero-copy through its `delta` extension (§6).

## 1. Pipeline

```text
Silver Delta (CDF) ──readStream(readChangeFeed, maxFilesPerTrigger)──► foreachBatch
                                                                          │
                     affected_windows: distinct GOLD_KEY of insert / update_pre / update_post / delete rows
                                                                          │
                     recompute_affected: current Silver snapshot
                        → literal event_timestamp bounds (file skipping)
                        → to_gold_input (geohash_prefix, window_start/end)
                        → left-semi join on affected keys → aggregate_windows
                        → affected LEFT JOIN rollups   (NULL metrics = window now empty)
                                                                          │
                     merge_gold on (device_type, geohash_prefix, window_start, window_end)
                                                                          ▼
                                                                 Gold Delta table
```

There is one streaming query with one checkpoint (`TableLayout.GOLD`).

| Function | Module | Responsibility |
|---|---|---|
| `GoldSettings.from_env()` | `config` | `storage: StorageSettings` plus `SPARK_MASTER` and `SPARK_MAX_FILES_PER_TRIGGER` |
| `build_gold_spark_conf()` | `config` | Shared `delta_s3a_spark_conf()` + UTC session zone (windows are UTC hours) |
| `silver_cdf_source_options()` | `config` | `readChangeFeed=true`, `maxFilesPerTrigger` ← `SPARK_MAX_FILES_PER_TRIGGER` |
| `geohash_prefix()` | `transform` | 5-char base32 geohash from native expressions (§3) |
| `to_gold_input()` | `transform` | Silver rows + `geohash_prefix`, `window_start`, `window_end` |
| `affected_windows()` | `transform` | Distinct `GOLD_KEY` values touched by a CDF batch |
| `aggregate_windows()` | `transform` | `groupBy(GOLD_KEY)` rollup, projected to `GOLD_SCHEMA` (order + types asserted) |
| `recompute_affected()` | `transform` | Full rollups of the affected windows over the current Silver snapshot |
| `ensure_gold_table()` | `merge` | `createIfNotExists` with `GOLD_SCHEMA`, `clusterBy`, `GOLD_TABLE_PROPERTIES` |
| `assert_silver_cdf_enabled()` | `merge` | Fails fast if Silver has no change feed (§7) |
| `merge_gold()` | `merge` | Delta `MERGE INTO` (see §4) |
| `run_gold_pipeline()` | `pipeline` | Wires the above; every path is overridable (used by tests) |

### Defaults
The source is `TableLayout.SILVER` and the target is `TableLayout.GOLD`
(`s3a://${RUSTFS_BUCKET}/gold/telemetry_hourly/`, checkpoint
`${SPARK_CHECKPOINT_DIR}/gold/telemetry_hourly`).

## 2. Contract

### `GOLD_SCHEMA` (`contracts/schemas.py`)

| Column | Type | Nullable | Value over the window's Silver rows |
|---|---|---|---|
| `device_type` | string | no | grouping key |
| `geohash_prefix` | string | no | grouping key: 5-char geohash of (`latitude`, `longitude`) |
| `window_start` / `window_end` | timestamp | no | `F.window(event_timestamp, "1 hour")`: `[start, end)` |
| `event_count` | long | no | `count(*)` |
| `distinct_device_count` | long | no | exact `count(DISTINCT device_id)` |
| `avg_battery_pct`, `min_battery_pct` | double | yes | `avg` / `min` of `battery_pct` |
| `avg_signal_rssi_dbm` | double | yes | `avg` of `signal_rssi_dbm` |
| `avg/min/max_temperature_c` | double | yes | over `temperature_c` |
| `avg/min/max_humidity_pct` | double | yes | over `humidity_pct` |
| `avg_pressure_hpa` | double | yes | `avg` of `pressure_hpa` |
| `avg_wind_speed_mps`, `max_wind_speed_mps` | double | yes | over `wind_speed_mps` |
| `max_event_timestamp` | timestamp | no | latest `event_timestamp` in the window |
| `updated_at` | timestamp | no | when the row's metrics last changed |

- Aggregates ignore NULLs. A metric is NULL only when every reading in the window lacks it.
- `GOLD_KEY = (device_type, geohash_prefix, window_start, window_end)` is the MERGE key.
- `GOLD_METRIC_COLUMNS` (every column except the key and `updated_at`) decides whether
  a recomputed window changed.
- Window and geohash constants live in `contracts/gold.py`: `GOLD_WINDOW_DURATION`,
  `GEOHASH_PRECISION`, `GEOHASH_BASE32`.

## 3. Geohash (`geohash_prefix`)

Standard geohash, built from native expressions only (no Python UDF):

1. **Quantize.** With 5 characters = 25 bits, longitude gets 13 bits and latitude 12.
   - `lon_idx = floor((lon + 180) / 360 · 2^13)` and
     `lat_idx = floor((lat + 90) / 180 · 2^12)`.
   - Each index is clamped to its last cell, so `+180` / `+90` behave like bisection's
     `value >= mid → 1`.
2. **Interleave.** Bit `k` of the hash (MSB first) is a longitude bit when `k` is even
   and a latitude bit when `k` is odd, read with `shiftright(...) & 1`.
3. **Encode.** Each 5-bit group indexes the base32 alphabet
   `0123456789bcdefghjkmnpqrstuvwxyz` via `element_at(array(...), i + 1)`, then
   `concat`.

Inputs are the WGS 84 (EPSG:4326) coordinates Silver has already validated. The tests
compare the Spark expression with a textbook bisection encoder on 500 random points and
on the corners. Known values:

| Point | Geohash |
|---|---|
| 41.7405, -70.5989 (Bourne, MA) | `drmv3` |
| 51.5074, -0.1278 (London) | `gcpvj` |
| 0, 0 | `s0000` |

> `drmn5`, sometimes quoted for the Bourne example, is the cell at lat 41.84–41.88,
> lon -71.59 – -71.54 (near Providence, RI), about 80 km west. The point is in `drmv3`.

## 4. Incremental recompute and MERGE semantics

**Which windows.** `affected_windows` takes every CDF row of type `insert`,
`update_preimage`, `update_postimage` or `delete`:

- It maps each row to its `GOLD_KEY`.
- The preimage matters. If an update changes a reading's coordinates or device type,
  the window it **left** must be recomputed too.

**How they are recomputed.**

- Each affected window is rebuilt from the **current Silver snapshot**, never from the
  batch alone. A late reading for 14:00 therefore yields a 14:00 rollup over all of
  14:00's readings.
- Silver is first filtered with literal `event_timestamp` bounds `[min window_start,
  max window_end)`, so Delta skips Parquet files outside the affected range.
- If Silver has moved on since the CDF batch, a later batch recomputes the same window
  again, so Gold converges.

**`merge_gold`:**

```text
ON   t.device_type = s.device_type AND t.geohash_prefix = s.geohash_prefix
     AND t.window_start = s.window_start AND t.window_end = s.window_end
     AND t.window_start BETWEEN <batch min> AND <batch max>      -- literal bounds
WHEN MATCHED AND s.event_count IS NULL           THEN DELETE     -- window now empty
WHEN MATCHED AND <any metric differs, null-safe> THEN UPDATE SET *
WHEN NOT MATCHED AND s.event_count IS NOT NULL   THEN INSERT *
```

- **Only affected windows.** The MERGE source has one row per affected window. Other
  windows are never read, rewritten or re-timestamped.
- **Update only on change.** A window whose recomputed metrics are identical stays as
  it is: same `updated_at`, no rewrite. A replay therefore commits a MERGE that updates
  zero rows.
- **Empty windows are removed.** This happens when, for example, the window's only
  reading was corrected into another cell.
- **No schema evolution.** The source must match `GOLD_SCHEMA` exactly.

**Idempotency.**

- Re-running with the same checkpoint and no Silver changes processes nothing and
  commits nothing.
- A fresh checkpoint replays the Silver snapshot (every row arrives as an `insert`).
  Every window is recomputed, but none changes. The tests check both.

## 5. Table layout: Liquid Clustering and Iceberg compatibility

`ensure_gold_table` creates the table with:

- `clusterBy("device_type", "geohash_prefix")` and no `partitionedBy`.
  `DESCRIBE DETAIL` / `DeltaTable.detail()` shows
  `clusteringColumns = [device_type, geohash_prefix]` and `partitionColumns = []`.
- `GOLD_TABLE_PROPERTIES`:

| Property | Value | Why |
|---|---|---|
| `delta.columnMapping.mode` | `name` | Required by IcebergCompatV2 |
| `delta.enableIcebergCompatV2` | `true` | Data files and schema stay Iceberg-compatible; enforced on every write |
| `delta.enableDeletionVectors` | `false` | IcebergCompatV2 forbids them, and MERGE would otherwise write them |

Delta raises the protocol to reader 2 / writer 7 by itself. The table features are
`clustering`, `columnMapping`, `icebergCompatV2` and `domainMetadata`.

### Why `delta.universalFormat.enabledFormats=iceberg` is not set
*Approved decision (2026-12-21), based on probes against Delta 3.3.3.*

- **The property needs the `delta-iceberg` jar.** Without it, `CREATE` fails with
  `DELTA_MISSING_ICEBERG_CLASS`. `delta-iceberg` is published only up to 3.3.2, not 3.3.3.
- **Metadata is generated only for metastore-registered tables.** Delta 3.3 OSS writes
  UniForm Iceberg metadata only for tables in a Hive metastore. For path-based tables,
  which every table here is, the converter logs `CatalogTable … is empty … Skip iceberg
  conversion` on each commit. No `metadata/` is produced, and `CREATE` needs a working
  metastore connection.
- **The Derby workaround failed.** A local embedded Derby metastore got further, but
  failed on Hive's ACID lock tables.

So Gold stays path-based, like Bronze and Silver, and **Iceberg-ready**: turning on
UniForm later is one table property, once a metastore exists.

**OSS path-based UniForm limitation.** On Delta 3.3 OSS, a path-based table has no
Iceberg `metadata/` directory, so no reader can use an Iceberg path to it. That covers
DuckDB's `iceberg` extension too. Serving therefore reads **the Delta table itself**
through DuckDB's `delta` extension (§6). IcebergCompatV2 still pays off: the data files
are already Iceberg-compatible, so enabling UniForm later rewrites no data.

## 6. Serving: zero-copy DuckDB reads

DuckDB reads Gold **in place** with its `delta` extension (`delta_scan`, built on
delta-kernel-rs). Nothing is exported, copied or converted.

```text
DuckDB delta_scan('s3://<bucket>/gold/telemetry_hourly')
   → reads _delta_log (protocol reader 2 / writer 7, columnMapping=name)
   → resolves physical Parquet names (col-<uuid>) to the logical GOLD_SCHEMA names
   → scans only the snapshot's active Parquet files, where Spark wrote them
```

### Column mapping
- Gold uses `delta.columnMapping.mode=name`, so its Parquet footers contain only physical
  `col-<uuid>` column names.
- The `delta` extension maps them back through the `_delta_log` schema.
- `DESCRIBE SELECT * FROM delta_scan(...)` returns the 20 `GOLD_SCHEMA` columns, in
  contract order:

| `GOLD_SCHEMA` (Spark) | DuckDB |
|---|---|
| `string` | `VARCHAR` |
| `bigint` | `BIGINT` |
| `double` | `DOUBLE` |
| `timestamp` | `TIMESTAMP WITH TIME ZONE` (UTC instants) |

- A plain `read_parquet` of a Gold data file shows only the physical names.
- A glob over `**/*.parquet` also counts files that a MERGE has removed from the snapshot,
  until `VACUUM` deletes them.
- So always read Gold through `delta_scan`.

| Component | Version tested |
|---|---|
| `duckdb` (Python, dev extra) | 2.0.1 (`>=2.0,<3`) |
| DuckDB `delta` extension | `f41762b37b` (installed with `INSTALL delta`) |

`INSTALL delta` downloads the extension into `~/.duckdb/extensions` on first use, so it
needs network access once, like Spark's Maven jars.

### Reading Gold on RustFS
Configure DuckDB with the same `RUSTFS_*` / `AWS_REGION` values the pipeline uses.

- `ENDPOINT` is `host:port`, with no scheme.
- `USE_SSL` follows the scheme of `RUSTFS_ENDPOINT`.
- The URI is `s3://`, not `s3a://`.

```sql
INSTALL delta; LOAD delta;
SET TimeZone = 'UTC';
CREATE SECRET rustfs (
    TYPE s3, KEY_ID '<RUSTFS_ACCESS_KEY>', SECRET '<RUSTFS_SECRET_KEY>',
    REGION '<AWS_REGION>', ENDPOINT 'localhost:9000', URL_STYLE 'path', USE_SSL false
);
SELECT device_type, geohash_prefix, window_start, event_count, avg_temperature_c
FROM delta_scan('s3://telemetry-lakehouse/gold/telemetry_hourly')
ORDER BY window_start, device_type, geohash_prefix;
```

The tests build this secret with `tests/unit/duckdb_support.create_rustfs_secret`
from `StorageSettings` and never print it.

### What is verified
| Check | Local (`test_gold_duckdb_read.py`) | RustFS (`test_gold_duckdb_rustfs.py`) |
|---|---|---|
| `delta` extension loaded; logical names, order and types match the `GOLD_SCHEMA` mapping | ✅ | ✅ |
| Parquet footers hold only physical `col-…` names (the mapping is real) | ✅ | — |
| Every row and column equal to Spark's Delta read, timestamps compared as epoch µs, doubles exact | ✅ | ✅ |
| Aggregates equal: count, `sum` of the bigint columns, `min`/`max` of every column, non-NULL and distinct counts | ✅ | ✅ |
| Files DuckDB scanned = Spark's `inputFiles()` for the snapshot | ✅ | ✅ |
| Zero copy: no file or object added, changed or removed (local: size, mtime, sha256; RustFS: key, size, ETag); no `metadata/` | ✅ | ✅ |
| After a late-reading MERGE, DuckDB follows the new snapshot, while a raw Parquet glob over-counts | ✅ | — |

## 7. Running

```bash
set -a && source .env && set +a
telemetry-gold                   # continuous micro-batches over Silver's change feed
telemetry-gold --available-now   # process current Silver changes, then exit
# equivalently: python -m telemetry_lakehouse.gold.pipeline [--available-now]
scripts/show_tables.py gold
```

## 8. Operations

- **Silver must have Change Data Feed.** New Silver tables are created with
  `delta.enableChangeDataFeed=true`. A Silver table created before M2 lacks it, so Gold
  stops with `SilverChangeFeedDisabledError`. To fix it, rebuild Silver from Bronze:
  1. Stop `telemetry-silver`.
  2. Delete the Silver and DLQ tables (`silver/telemetry/`, `dlq/telemetry/` in the
     bucket) and `${SPARK_CHECKPOINT_DIR}/silver/telemetry`.
  3. Run `telemetry-silver --available-now`. This replays Bronze, which is safe because
     both MERGEs are idempotent.
  4. Delete `${SPARK_CHECKPOINT_DIR}/gold/telemetry_hourly` and run `telemetry-gold`.
     Gold must start over because Silver's history restarted.
  5. Likewise delete `${SPARK_CHECKPOINT_DIR}/gold/postgis_spatial` and run
     `telemetry-postgis` ([postgis-sink.md §7](postgis-sink.md#7-operations)).
- **Deleting the Gold checkpoint** replays the Silver snapshot. This is safe: nothing
  changes. It re-reads all of Silver.
- **Backpressure.** `SPARK_MAX_FILES_PER_TRIGGER` caps how many Silver change files each
  micro-batch reads.
- **Silver schema evolution.** If Silver gains a column, Gold's change stream stops on
  the schema change. Restart `telemetry-gold` to pick it up.

## 9. Known limitations / next steps

- UniForm Iceberg metadata is not generated (see §5). Zero-copy serving uses DuckDB's
  `delta` extension instead (§6), not an Iceberg reader.
- The PostGIS spatial sink is a separate query over the same Silver change feed, not a
  consumer of these rollups. It keeps the latest point per device; see
  [postgis-sink.md](postgis-sink.md).
- Windows are fixed one-hour tumbling windows (`GOLD_WINDOW_DURATION`). Other
  granularities would be separate tables.
- `OPTIMIZE`, which rewrites files into clustered order, is not scheduled. Until it runs,
  file skipping on `device_type` and `geohash_prefix` relies on plain per-file stats.
- `VACUUM` is not scheduled either. Files removed by a MERGE stay in the bucket, which is
  harmless for `delta_scan` but not for raw Parquet globs (§6).
- Scheduling both, and the multi-writer log store they need next to a streaming MERGE,
  are covered in
  [local-to-production.md](local-to-production.md#4-concurrent-consumers-and-jobs).
