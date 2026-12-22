# Testing & Verification

## Quick reference

| Command | Runs | Needs |
|---|---|---|
| `scripts/verify.sh` | pytest (fast tiers) + ruff + mypy | `.venv`, JDK 17 |
| `scripts/verify.sh --integration` | the above, then starts kafka + rustfs + postgres, creates the bucket, loads `.env`, runs `pytest -m integration` | + Docker, `.env` |
| `.venv/bin/pytest` | tiers 1–3 (integration deselected) | `.venv`, JDK 17 |
| `.venv/bin/pytest -m integration` | tier 4 only | running stack, `.env` exported |

Setup once:

```bash
uv venv && uv pip install -e '.[dev]'   # pyspark, delta-spark, confluent-kafka, boto3, duckdb, ...
java -version                            # must report 17
cp .env.example .env                     # only needed for --integration
```

`--integration` leaves kafka, rustfs and postgres running. Stop them with
`docker compose stop kafka rustfs postgres`.

### Inspecting tables

`scripts/show_tables.py` loads `.env`, reads the Delta tables in RustFS and the PostGIS
sink table in PostgreSQL, and prints each table's row count and rows, in a stable key
order.

```bash
scripts/show_tables.py                     # bronze, silver, dlq, gold (default TableLayout paths) + postgis
scripts/show_tables.py silver dlq --limit 0
scripts/show_tables.py postgis             # PostGIS only: geom as WKT + SRID, ordered by device_id; no Spark
scripts/show_tables.py --horizontal        # one line per row instead of one block per row
scripts/show_tables.py --path s3a://telemetry-lakehouse/_it/<run_id>/silver
scripts/show_tables.py postgis --pg-schema it_<run_id>
```

If PostgreSQL is not configured or not reachable, the `postgis` section says so and the
Delta tables still print.

Integration tests delete their `_it/<run_id>/` tables and drop their `it_<run_id>`
PostgreSQL schemas on teardown. To inspect them, use `--path` / `--pg-schema` while a test
is still running (for example, from a debugger breakpoint).

`verify.sh` also runs ruff and mypy over `scripts/`.

## Continuous Integration (`.github/workflows/ci.yml`)

GitHub Actions runs on every `pull_request` and on `push` to `main`. The token is
read-only (`permissions: contents: read`). A newer push to the same PR or branch cancels
the run in progress (`concurrency`).

| Job | Steps | Needs |
|---|---|---|
| **Static / IaC checks** | `docker compose config --quiet`; `terraform -chdir=terraform fmt -check -recursive`; `terraform init -backend=false -lockfile=readonly` + `validate` | Terraform 1.17.3; no `.env` (every Compose variable has a default); no LocalStack |
| **Python & Spark (`verify.sh`)** | Python from `.python-version`, Temurin JDK 17, `uv pip install -e '.[dev]'` into `.venv`, prefetch, then `bash scripts/verify.sh` (tiers 1–3 + ruff + mypy) | Network for the first download of jars and the extension |

- **The integration tier (4) is not run in CI.** It needs the live Compose stack, and
  running it in CI would need a LocalStack Hobby token stored as a secret. Run
  `scripts/verify.sh --integration` locally before merging pipeline changes.
- **Prefetch.** Before the tests, one step downloads the `delta-spark` jars (into
  `~/.ivy2`) and DuckDB's `delta` extension (into `~/.duckdb/extensions`). It retries up
  to 3 times. A network failure then fails this step with a clear name, not a test halfway
  through.
- **Caches:**
  - uv's package cache, keyed on `pyproject.toml`;
  - `~/.ivy2` + `~/.duckdb/extensions`, keyed on `pyproject.toml` with a prefix restore
    key;
  - Terraform providers (`TF_PLUGIN_CACHE_DIR`), keyed on `terraform/.terraform.lock.hcl`.

  A warm run skips every download.
- **Unpinned Python dependencies.** There is no `uv.lock`, so CI installs the newest
  versions that `pyproject.toml` allows. A new ruff, mypy or library release can fail CI
  even if the code did not change.

## Tiers and markers

`pyproject.toml` sets `addopts = "-ra --strict-markers -m 'not integration'"`, so a plain
`pytest` never touches containers. Passing `-m integration` on the command line
overrides the default marker filter.

Shared helpers:

- `tests/unit/sentinels.py`: fake env values (`STORAGE_ENV`, `BRONZE_ENV`, `SILVER_ENV`,
  `GOLD_ENV`, `POSTGRES_ENV`, `POSTGIS_ENV`).
- `tests/unit/conftest.py`: the local Spark session and the example payloads.
- `tests/unit/silver_support.py`: payload builders, Bronze table seeding, and Silver
  stream runs.
- `tests/unit/gold_support.py`:
  - a `Reading` builder for Silver rows;
  - `seed_silver`, which uses the real Silver MERGE, so the change feed is real;
  - Gold stream runs and MERGE-metric helpers;
  - a textbook bisection geohash encoder, used only as a test reference.
- `tests/unit/contract_support.py`:
  - `schema_drift` / `assert_schema_matches`: a strict comparison of names, order,
    types **and** nullability, reporting every difference per column. It ignores
    `delta.columnMapping.*` metadata.
  - `delta_log_schema`: the schema as persisted in `_delta_log` (`metaData.schemaString`).
- `tests/unit/duckdb_support.py`:
  - an in-memory DuckDB with `delta` loaded;
  - `create_rustfs_secret` (from `StorageSettings`) and the `GOLD_SCHEMA` → DuckDB type map;
  - exact Spark/DuckDB row and aggregate projections: timestamps as epoch µs, no
    floating-point `sum`;
  - scanned-file and zero-copy snapshot helpers.
  - The integration tests import it, and `contract_support`, as `unit.*`.

### 1. Config and contracts (no Spark)
- **`test_storage.py`**
  - Sentinel values flow into the shared S3A/Delta conf: endpoint, region, keys,
    path-style access, and SSL derived from the endpoint scheme; session autoMerge is
    off.
  - `TableLayout` table and checkpoint paths are correct.
  - `require_env` names every missing or blank variable.
  - Secrets don't appear in `repr()`.
  - An AST scan of the **whole package** finds no hardcoded credentials, endpoints,
    bucket or topic names.
- **`test_bronze_config.py`**
  - `BronzeSettings` composes `StorageSettings`.
  - Kafka options are wired correctly (`maxOffsetsPerTrigger`, group id, topic,
    `failOnDataLoss=true`).
  - Each missing variable is named; `KAFKA_MAX_OFFSETS_PER_TRIGGER=0` is rejected.
- **`test_silver_config.py`**
  - `SilverSettings` composes `StorageSettings`.
  - `SPARK_MAX_FILES_PER_TRIGGER` becomes `maxFilesPerTrigger`; invalid values are
    rejected.
  - The Silver conf adds UTC and `LAST_WIN` on top of the shared conf, with no
    state-store settings.
- **`test_contracts.py`**
  - No schema is imported from anywhere but `telemetry_lakehouse.contracts`.
  - **Every** schema is pinned to a spec: names, order, types, nullability.
    - `BRONZE`, `KAFKA_SOURCE`, `KNOWN_TELEMETRY` / `KNOWN_METRICS`;
    - `SILVER`, `DLQ`, `GOLD`, `POSTGIS_SINK`.
  - `SILVER_KEY` / `DLQ_KEY` / `GOLD_KEY` are pinned and NOT NULL.
  - **Drift detection:** every schema × {rename, swap, retype, flip nullability, drop,
    add} must fail with a message that names the column.
  - **Lineage:**
    - Kafka lineage columns have the same types in Bronze, Silver and DLQ.
    - Silver's core columns are `KNOWN_TELEMETRY_SCHEMA`, flattened, with
      `event_timestamp` as a timestamp.
    - Every Gold `avg_/min_/max_<x>` comes from a numeric Silver `<x>`.
  - **Pydantic `TelemetryV1` / `TelemetryV2`:**
    - field types map exactly to `KNOWN_TELEMETRY_SCHEMA`;
    - required model fields are exactly Silver's NOT NULL payload columns;
    - v2 is v1 plus only `firmware_version` / `precipitation_mm`;
    - the `schema_version` patterns separate v1 from v2;
    - the models accept the example payloads and reject the bad-geo example.
  - Every `FailureReason` has a stage and a place in the precedence order.
  - `GOLD_SCHEMA` matches the specification. `GOLD_KEY`, the clustering columns, the
    table properties, the geohash alphabet and the window agree with it.
- **`test_gold_config.py`**
  - `GoldSettings` composes `StorageSettings`; each missing variable is named; invalid
    `SPARK_MAX_FILES_PER_TRIGGER` values are rejected.
  - The source options read the change feed (`readChangeFeed=true`) with
    `maxFilesPerTrigger`.
  - The Gold conf adds UTC on top of the shared conf.
- **`test_postgis_config.py`**
  - `PostgresSettings` reads the `POSTGRES_*` sentinels; `PostgisSinkSettings` composes
    `GoldSettings` + `PostgresSettings`; the checkpoint is `gold/postgis_spatial`.
  - Each missing variable is named, and several missing ones are named in one error.
  - Ports `0`, `70000`, `-1`, `abc`, `54.32` and unknown fields are rejected.
  - Connection settings are keywords, not a URL; the password is absent from `repr()`.
- **`test_postgis_sql.py`** (rendered with `as_string(None)`, no database)
  - Migration versions are unique and increasing; every DDL statement is `IF NOT EXISTS`.
  - v1 matches the table spec: `device_id` primary key, `geometry(Point, 4326)`, the GiST
    and `device_type` indexes; declared columns follow `POSTGIS_COLUMNS`.
  - The upsert conflicts on `device_id`, carries the `>` / `IS DISTINCT FROM` guard over
    every payload column, never rewrites the key, builds
    `ST_SetSRID(ST_MakePoint(lon, lat), 4326)` and never calls `ST_Transform`.
  - Epoch microseconds convert exactly to aware UTC; off-contract rows are rejected.
- **`test_static_rules.py`**: an AST scan of the **whole package**:
  - no Python UDFs and no `repartition(1)` anywhere;
  - no `expr` / `selectExpr` / `sql`, no direct writes (`write`, `save`, `mode`, …)
    and no `overwrite` in `gold/`, including `gold/postgis/`;
  - no `ST_Transform` in `gold/postgis/` (coordinates stay WGS 84);
  - every `createIfNotExists` passes `addColumns(<*_SCHEMA>)`;
  - every function that runs a MERGE calls `assert_columns_match`.

### 2. Transforms (local Spark, in-memory)
- **`test_bronze_transform.py`**, using v1, v2, malformed JSON, multi-byte UTF-8 and a
  tombstone:
  - the output schema is `BRONZE_SCHEMA` verbatim;
  - `raw_payload` is byte-identical, the tombstone stays `NULL`, and rows in = rows out;
  - Kafka metadata and `ingested_at` are carried through.
- **`test_silver_transform.py`**
  - v1 projects to `SILVER_SCHEMA` with `extra_metrics = NULL`; v2 gives
    `{"firmware_version":"2.4.1","metrics.precipitation_mm":"0.2"}`; `ingested_at` is
    unchanged and `processed_at` is set.
  - One parametrized case per failure code, covering:
    - tombstone; malformed JSON, `""`, array, scalar, `null`;
    - each required field missing, null or blank, plus the combined missing cases;
    - type mismatches, a bad timestamp, a future timestamp;
    - lat/lon out of range, null, absent, NaN or quoted.
  - Boundary values are valid: ±90, ±180, exactly +24h skew, 30 days late.
  - Precedence picks a single primary code.
  - Duplicate JSON keys and `extra_metrics` key collisions don't throw.
  - `dedup_latest` breaks ties by `ingested_at`, then partition, then offset.
- **`test_gold_transform.py`**
  - Known geohashes: Bourne `drmv3`, London `gcpvj` and the WGS 84 corners. 500 random
    points match the reference encoder.
  - Hourly windows: start inclusive, end exclusive.
  - **Aggregation math**: a multi-device batch with overlapping timestamps and NULL
    metrics equals a separately written PySpark rollup, column by column. One window is
    also checked by hand.
  - An affected window with no Silver rows comes back with NULL metrics, which means
    delete.
  - No Python UDF markers in the plans.
- **`test_postgis_transform.py`** (Silver seeded with the real Silver MERGE, so the change
  feed is real)
  - The newest reading per device wins, and a later commit carrying an older reading
    doesn't.
  - An `update_preimage` is never chosen, and a batch holding only pre-images yields no
    rows.
  - Same-timestamp ties break by commit version, then ingestion, partition and offset.
  - The output is `POSTGIS_SINK_SCHEMA` and carries `extra_metrics`; non-Silver input is
    rejected; no Python UDF markers in the plans.
- **`test_demo_seed.py`** (loads `scripts/demo_seed.py` by path; no Kafka)
  - The 12 `initial` + 2 `late` records are deterministic. Valid ones validate against
    `TelemetryV1` / `TelemetryV2`, and the v2 record carries `firmware_version` +
    `metrics.precipitation_mm`.
  - Every record goes through the real `parse_bronze` → `classify`: valid records give
    no failure, and the failure cases give exactly `INVALID_JSON`, `NULL_PAYLOAD`,
    `MISSING_REQUIRED_FIELD` and `INVALID_WGS84_LAT`.
  - Station geohashes match the reference encoder (Bourne and Buzzards Bay `drmv3`,
    London `gcpvj`). The Buzzards Bay bounding box selects exactly the 4 local stations.
  - The late Bourne reading falls in the initial 14:00 `drmv3` window and is older than
    Bourne's newest reading. The duplicate is byte-identical to the original.
  - `--dry-run` needs no Kafka.
  - The live replay is the runbook in [demo-walkthrough.md](demo-walkthrough.md).
- **Both Bronze and Silver files** check for no Python UDF markers in the analyzed,
  optimized or executed plans. They also AST-ban UDF registration in `bronze/`, and `udf` / `expr` /
  `selectExpr` / `sql` in `silver/` and `contracts/`.

### 3. Local Delta streaming (`tmp_path`, `trigger(availableNow=True)`)
- **`test_bronze_delta_smoke.py`**: a Parquet directory of Kafka-shaped rows stands in
  for the broker.
  - `_delta_log/` exists, the row count matches, and the schema is `BRONZE_SCHEMA`.
  - History shows `STREAMING UPDATE` with `outputMode=Append`, never `Overwrite`.
  - A v2 payload adds no columns.
- **`test_silver_delta_stream.py`**: Bronze tables are seeded directly, with controlled
  `ingested_at`, partition and offset.
  - **Mixed batch** (v1, v2, malformed, tombstone, bad lat, bad lon, missing fields):
    - the stream ends with no exception;
    - DLQ rows carry exact reasons and stages, with byte-identical raw payloads;
    - Silver + DLQ = rows sent.
  - **Idempotency:**
    - a re-run with the same checkpoint makes no new Delta versions;
    - a fresh-checkpoint replay leaves both tables identical.
  - **Late and out-of-order events:**
    - a new event more than 24h late is inserted;
    - a late duplicate with a newer `ingested_at` updates the row;
    - a stale duplicate with an older `ingested_at` is ignored;
    - same-batch duplicates collapse.
  - **`_delta_log`:**
    - commits are only `CREATE TABLE` + `MERGE`, never `Overwrite`;
    - the Silver MERGE predicate carries literal `event_timestamp` bounds.
  - **Schema evolution:**
    - a new nullable column is added and old rows read NULL;
    - existing Parquet files are not rewritten;
    - session autoMerge stays `false`.
  - **Backpressure:** `maxFilesPerTrigger=1` over 3 Bronze commits gives 3 micro-batches.
  - Silver has `delta.enableChangeDataFeed=true`.
- **`test_gold_delta_stream.py`**: Silver is seeded with the real Silver MERGE, and the
  real Gold query reads its change feed.
  - **Layout:** `detail()` shows `clusteringColumns == [device_type, geohash_prefix]`,
    no partition columns, the Iceberg-compat properties, and the features
    `clustering` / `columnMapping` / `icebergCompatV2` without `deletionVectors`.
  - **Idempotency:**
    - a re-run with the same checkpoint makes no new Gold version;
    - a fresh-checkpoint replay leaves every row's metrics and `updated_at` unchanged,
      with MERGE metrics of 0 updated, 0 inserted and 0 deleted.
  - **Only affected windows:**
    - a new hour inserts one row from a one-row MERGE source; existing rows are
      byte-identical;
    - a late reading recomputes its whole hour (count 3 → 4; avg, min and max over all 4
      readings; equal to a manual rollup of Silver), and the other hour is untouched;
    - an update that moves a reading recomputes both windows and deletes the one left
      empty.
  - **`_delta_log`:** only `CREATE TABLE` + `MERGE`, never `Overwrite`; MERGE predicates
    carry literal `window_start` bounds.
  - A Silver table without a change feed fails fast with `SilverChangeFeedDisabledError`.
  - **End to end:** Bronze → Silver → Gold with the v1, v2 and tombstone examples.
- **`test_written_table_contracts.py`**
  - One run writes the tables through the real paths, with v1, v2, malformed JSON and a
    tombstone:
    - Bronze: append stream;
    - Silver + DLQ: MERGEs;
    - Gold: change-feed MERGE.
  - For each table, `assert_schema_matches` checks the contract against both the Spark
    read schema and the `_delta_log` persisted schema.
  - Only Gold persists `delta.columnMapping.id` / `physicalName` (`col-…`) on every field.
- **`test_gold_duckdb_read.py`** (DuckDB `delta` extension; the first run downloads it)
  - The extension is loaded.
  - `DESCRIBE` returns the logical `GOLD_SCHEMA` names in order, with mapped types. The
    Parquet footers hold only `col-…` names.
  - Rows and aggregates equal Spark's exactly.
  - DuckDB scans exactly Spark's `inputFiles()`.
  - The table tree (size, mtime, sha256) is unchanged, and no `metadata/` exists.
  - After a late-reading MERGE, DuckDB follows the new snapshot, while a raw Parquet glob
    over-counts.

### 4. Integration (`tests/integration/`, `@pytest.mark.integration`)
These tests run against the live Compose `kafka` + `rustfs` + `postgres`
(`telemetry-postgres`, `postgis/postgis:16-3.5`).

**Isolation.** Every test gets its own resources:

- topic `telemetry.it.<run_id>` (2 partitions);
- consumer group `bronze-it-<run_id>`;
- tables under `s3a://$RUSTFS_BUCKET/_it/<run_id>/`;
- checkpoints under `tmp_path`, via a patched `SPARK_CHECKPOINT_DIR`;
- PostgreSQL schema `it_<run_id>` (the `pg_schema` fixture) for PostGIS tests.

**Teardown** always stops streams, deletes the topic, deletes the `_it/<run_id>/`
prefix, and drops the `it_<run_id>` schema with `CASCADE`. The fixture creates the bucket
if it is missing, so `rustfs-bucket-init` is optional for tests. The `postgres_settings`
fixture fails with a hint if PostgreSQL is unreachable or lacks PostGIS.

**`test_bronze_kafka_rustfs.py`**

1. Produces 10 messages (9 v1 + 1 malformed) with an idempotent producer.
2. Asserts:
   - schema, row count, topic and key set;
   - a byte-exact payload multiset;
   - unique `(partition, offset)` pairs, contiguous from 0 in each partition.
3. Re-runs with the same checkpoint and checks that the row count and table version are
   unchanged.

**`test_silver_rustfs.py`**

1. Produces valid events, one duplicate, malformed JSON, a tombstone, bad geo and a
   missing field.
2. Runs Bronze, then Silver.
3. Asserts:
   - the schemas;
   - one Silver row per key;
   - exact DLQ reasons by payload;
   - zero silent loss.
4. Re-runs with the same checkpoint and checks that no commits are added.

**`test_gold_rustfs.py`**

1. Produces readings for two device types across two hours.
2. Runs Bronze, then Silver, then Gold on RustFS.
3. Asserts:
   - Liquid Clustering in `detail()`, with no partition columns;
   - `GOLD_SCHEMA`, the windows, the Bourne geohash, and the rollup values.
4. Re-runs Gold with the same checkpoint and checks that no commit is added.

**`test_gold_duckdb_rustfs.py`**

1. Produces readings for two device types, two cells (Bourne, London) and three hours,
   plus one malformed message. Some metrics are left NULL.
2. Runs Bronze, then Silver + DLQ, then Gold on RustFS.
3. Checks Bronze, Silver, DLQ and Gold against their contracts with
   `assert_schema_matches`, on both the Spark read and the `_delta_log` read from S3.
4. Reads Gold from DuckDB:
   - `CREATE SECRET` from `RUSTFS_*` / `AWS_REGION`, then `delta_scan('s3://…')`;
   - the same `DESCRIBE`, exact row, aggregate and scanned-file checks as the local test.
5. Asserts zero copy: the run prefix's object listing (key, size, ETag) is identical
   before and after, and there is no `gold/metadata/`.

**`test_postgis_sink.py`**

- **DDL:** `geometry_columns` reports `srid = 4326`, `type = POINT`, 2 dimensions.
  `pg_indexes` shows `USING gist (geom)` on `idx_telemetry_gold_spatial_geom`, the
  `device_type` index and the `device_id` primary key. `information_schema.columns`
  shows `geometry`, `timestamptz` and `jsonb`. A second `ensure_spatial_schema` is a
  no-op, with one ledger row. A ledger version newer than the code fails with
  `SpatialSchemaVersionError`.
- **Idempotent upsert:** the same batch upserted again (also reversed) affects 0 rows,
  and every row, including `updated_at`, is unchanged.
- **Stale-replay guard:**
  - an older reading is ignored;
  - a same-timestamp identical reading writes nothing;
  - a same-timestamp correction and a newer reading are applied, with `updated_at` and
    `geom` following.
  - JSONB with reordered keys is not a change.
- **Spatial query:** seven stations (Bourne, Buzzards Bay, Wareham, Woods Hole, plus
  Providence, Nantucket, London as decoys).
  - `geom && ST_MakeEnvelope(-70.75, 41.50, -70.45, 41.80, 4326)` returns exactly the
    four Buzzards Bay stations.
  - `ST_DWithin` 0.15° of Bourne, and `ST_DWithin` on `geography` within 15 km, return
    Bourne, Buzzards Bay and Wareham.
  - `ST_X = longitude`, `ST_Y = latitude` and SRID 4326 hold for every row.
  - `EXPLAIN` with `enable_seqscan = off` uses `idx_telemetry_gold_spatial_geom` for
    both predicates.
- **End to end:** Kafka → Bronze → Silver → `run_postgis_sink` on RustFS + PostgreSQL.
  - One row per device with its latest reading; a malformed message never arrives.
  - A re-run on the same checkpoint and a fresh-checkpoint replay leave every row
    unchanged.
  - A later late, older Bourne reading leaves Bourne unchanged, while a newer Wareham
    reading updates it.

## Troubleshooting

| Symptom | Cause / fix |
|---|---|
| `JAVA_GATEWAY_EXITED` | No JDK on `PATH`; install JDK 17 |
| Slow first Spark test | One-time Maven download into `~/.ivy2` |
| `Missing required environment variable(s)…` in integration | Export `.env`: `set -a && source .env && set +a` (the `--integration` flag does this) |
| `Kafka unreachable` / `RustFS unreachable` | Start the stack: `docker compose up -d --wait kafka rustfs` |
| `PostgreSQL unreachable` | Start it: `docker compose up -d --wait postgres` |
| `-m integration` selects 0 tests | Run from the repo root so `pyproject.toml` is picked up |
| `telemetry-silver` / `telemetry-gold` / `telemetry-postgis: command not found`, or `No module named 'psycopg'` | Re-run `uv pip install -e '.[dev]'` to register new console scripts and dependencies |
| `SpatialSchemaVersionError` | The PostgreSQL table was migrated by newer code; upgrade the checkout |
| `SilverChangeFeedDisabledError` | Silver was created before M2; rebuild it ([gold-aggregation.md §8](gold-aggregation.md#8-operations)) |
| `IO Error: Failed to download extension "delta"` | First `INSTALL delta` needs network access; run once online, then the extension is cached in `~/.duckdb/extensions` |
| CI fails at *Prefetch Delta jars and DuckDB delta extension* | Maven Central or the DuckDB extension repository was unreachable for all 3 attempts; re-run the job |
| CI *terraform init* fails with a lock-file error | `-lockfile=readonly` refuses to change the lock file: run `terraform -chdir=terraform init -upgrade` locally and commit `.terraform.lock.hcl` |
| `connection has an unfinished result from execute()` | DuckDB 2.x keeps a result open after `fetchone()`; use `fetchall()` (see `duckdb_support.fetch_single_row`) |
| `… schema drifted from its contract:` followed by a list | A written table or contract no longer matches its spec; each line names the column and the name/position/type/nullability difference |
