# Testing & Verification

## Quick reference

| Command | Runs | Needs |
|---|---|---|
| `scripts/verify.sh` | pytest (fast tiers) + ruff + mypy | `.venv`, JDK 17 |
| `scripts/verify.sh --integration` | the above, then starts kafka + rustfs, creates the bucket, loads `.env`, runs `pytest -m integration` | + Docker, `.env` |
| `.venv/bin/pytest` | tiers 1–3 (integration deselected) | `.venv`, JDK 17 |
| `.venv/bin/pytest -m integration` | tier 4 only | running stack, `.env` exported |

Setup once:

```bash
uv venv && uv pip install -e '.[dev]'   # pyspark, delta-spark, confluent-kafka, boto3, ...
java -version                            # must report 17
cp .env.example .env                     # only needed for --integration
```

`--integration` leaves kafka and rustfs running. Stop them with
`docker compose stop kafka rustfs`.

### Inspecting tables

`scripts/show_tables.py` loads `.env`, reads the Delta tables in RustFS and prints each
table's row count and rows, in a stable key order.

```bash
scripts/show_tables.py                     # bronze, silver, dlq (default TableLayout paths)
scripts/show_tables.py silver dlq --limit 0
scripts/show_tables.py --horizontal        # one line per row instead of one block per row
scripts/show_tables.py --path s3a://telemetry-lakehouse/_it/<run_id>/silver
```

Integration tests delete their `_it/<run_id>/` tables on teardown. To inspect them, use
`--path` while a test is still running (for example, from a debugger breakpoint).

`verify.sh` also runs ruff and mypy over `scripts/`.

## Tiers and markers

`pyproject.toml` sets `addopts = "-ra --strict-markers -m 'not integration'"`, so a plain
`pytest` never touches containers. Passing `-m integration` on the command line
overrides the default marker filter.

Shared helpers:

- `tests/unit/sentinels.py`: fake env values (`STORAGE_ENV`, `BRONZE_ENV`, `SILVER_ENV`).
- `tests/unit/conftest.py`: the local Spark session and the example payloads.
- `tests/unit/silver_support.py`: payload builders, Bronze table seeding, and Silver
  stream runs.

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
  - `SILVER_SCHEMA` and `DLQ_SCHEMA` match the specification.
  - The Pydantic v1/v2 models accept the example payloads, reject the bad-geo example,
    and agree with the `KNOWN_*` Spark schema keys.
  - Every `FailureReason` has a stage and a place in the precedence order.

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
- **Both files** check for no Python UDF markers in the analyzed, optimized or executed
  plans. They also AST-ban UDF registration in `bronze/`, and `udf` / `expr` /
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

### 4. Integration (`tests/integration/`, `@pytest.mark.integration`)
These tests run against the live Compose `kafka` + `rustfs`.

**Isolation.** Every test gets its own resources:

- topic `telemetry.it.<run_id>` (2 partitions);
- consumer group `bronze-it-<run_id>`;
- tables under `s3a://$RUSTFS_BUCKET/_it/<run_id>/`;
- checkpoints under `tmp_path`, via a patched `SPARK_CHECKPOINT_DIR`.

**Teardown** always stops streams, deletes the topic and deletes the `_it/<run_id>/`
prefix. The fixture creates the bucket if it is missing, so `rustfs-bucket-init` is
optional for tests.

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

## Troubleshooting

| Symptom | Cause / fix |
|---|---|
| `JAVA_GATEWAY_EXITED` | No JDK on `PATH`; install JDK 17 |
| Slow first Spark test | One-time Maven download into `~/.ivy2` |
| `Missing required environment variable(s)…` in integration | Export `.env`: `set -a && source .env && set +a` (the `--integration` flag does this) |
| `Kafka unreachable` / `RustFS unreachable` | Start the stack: `docker compose up -d --wait kafka rustfs` |
| `-m integration` selects 0 tests | Run from the repo root so `pyproject.toml` is picked up |
| `telemetry-silver: command not found` | Re-run `uv pip install -e '.[dev]'` to register new console scripts |
