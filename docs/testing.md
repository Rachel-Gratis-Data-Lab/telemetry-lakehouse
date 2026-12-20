# Testing & Verification

## Quick reference

| Command | Runs | Needs |
|---|---|---|
| `scripts/verify.sh` | pytest (fast tiers) + ruff + mypy | `.venv`, JDK 17 |
| `scripts/verify.sh --integration` | the above, then starts kafka + rustfs, creates the bucket, loads `.env`, runs `pytest -m integration` | + Docker, `.env` |
| `.venv/bin/pytest` | unit + local Delta smoke (integration deselected) | `.venv`, JDK 17 |
| `.venv/bin/pytest -m integration` | live-stack tests only | running stack, `.env` exported |

Setup once:

```bash
uv venv && uv pip install -e '.[dev]'   # pyspark, delta-spark, confluent-kafka, boto3, ...
java -version                            # must report 17
cp .env.example .env                     # only needed for --integration
```

`--integration` leaves kafka and rustfs running. Stop them with
`docker compose stop kafka rustfs`.

## Tiers and markers

`pyproject.toml` sets `addopts = "-ra --strict-markers -m 'not integration'"`, so a plain
`pytest` never touches containers. Passing `-m integration` on the command line
overrides the default marker filter.

### 1. Unit — `tests/unit/test_bronze_config.py` (no Spark)
- Sentinel env values flow into the S3A conf (endpoint, region, keys, `path.style.access=true`,
  SSL derived from the endpoint scheme) and into the Kafka options (`maxOffsetsPerTrigger`,
  group id, topic, `failOnDataLoss=true`).
- The checkpoint path is rooted at `SPARK_CHECKPOINT_DIR`.
- Each missing variable produces an error naming it; `KAFKA_MAX_OFFSETS_PER_TRIGGER=0` is rejected.
- Secrets don't appear in `repr()`.
- An AST scan of `bronze/*.py` finds no hardcoded credentials, endpoints, bucket or topic names.

### 2. Unit — `tests/unit/test_bronze_transform.py` (local Spark, in-memory)
Uses in-memory DataFrames shaped like Kafka records: v1, v2, malformed JSON, multi-byte
UTF-8, and a tombstone.
- `transform_to_bronze(df).schema == BRONZE_SCHEMA` verbatim.
- `raw_payload.encode("utf-8")` equals the original bytes; the tombstone stays `NULL`;
  the output row count equals the input count.
- Kafka metadata is carried through, and `ingested_at` is non-null.
- No `PythonUDF` / `BatchEvalPython` / `ArrowEvalPython` in the analyzed, optimized or
  executed plans; no `udf` / `pandas_udf` / `.udf.register` in the bronze source.

### 3. Local Delta smoke — `tests/unit/test_bronze_delta_smoke.py`
A Parquet directory of Kafka-shaped rows under `tmp_path` acts as the stream source, so
the real Bronze transform and Delta streaming sink run with `trigger(availableNow=True)`
and no broker.
- `_delta_log/00000000000000000000.json` exists; the row count equals the input count;
  the table schema equals `BRONZE_SCHEMA`.
- History contains `STREAMING UPDATE` with `outputMode=Append` and no `WRITE`/`Overwrite`.
- A v2 payload adds no columns; `firmware_version` stays inside `raw_payload`.

### 4. Integration — `tests/integration/` (`@pytest.mark.integration`)
Runs against the live Compose `kafka` + `rustfs`.
- Every test run gets its own resources:
  - topic `telemetry.it.<run_id>` (2 partitions)
  - consumer group `bronze-it-<run_id>`
  - table `s3a://$RUSTFS_BUCKET/_it/<run_id>/bronze`
  - checkpoint under `tmp_path`, via a patched `SPARK_CHECKPOINT_DIR`
- Produces 10 deterministic messages (9 v1 + 1 malformed) with an idempotent producer,
  then runs `run_bronze_ingest(..., available_now=True)`.
- Asserts:
  - schema, row count, topic, and the key set
  - byte-exact payload multiset
  - unique `(partition, offset)` pairs, contiguous from 0 in each partition
  - non-null timestamps
- **Re-run:** the same job with the same checkpoint and no new messages leaves the row
  count and the Delta table version unchanged (no duplicate appends).
- **Teardown** always stops any running streams, deletes the topic and deletes the
  `_it/<run_id>/` prefix. The fixture also creates the bucket if it is missing, so
  `rustfs-bucket-init` is optional for tests.

## Troubleshooting

| Symptom | Cause / fix |
|---|---|
| `JAVA_GATEWAY_EXITED` | No JDK on `PATH`; install JDK 17 |
| Slow first Spark test | One-time Maven download into `~/.ivy2` |
| `Missing required environment variable(s)…` in integration | Export `.env`: `set -a && source .env && set +a` (the `--integration` flag does this) |
| `Kafka unreachable` / `RustFS unreachable` | Start the stack: `docker compose up -d --wait kafka rustfs` |
| `-m integration` selects 0 tests | Run from the repo root so `pyproject.toml` is picked up |
