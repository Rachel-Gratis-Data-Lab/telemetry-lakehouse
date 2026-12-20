# Bronze Raw Ingest — Kafka → Delta Lake on RustFS

Module: `telemetry_lakehouse.bronze` · CLI: `telemetry-bronze` · Status: M1 first slice

Bronze lands every Kafka record from `KAFKA_TELEMETRY_TOPIC` into an append-only Delta
Lake 3.x table, keeping the record exactly as it arrived. It never parses, validates,
filters or reshapes the payload; that is Silver's job.

## 1. Contract

### `BRONZE_SCHEMA` (`bronze/schema.py`)

| Column | Type | Nullable | Source |
|---|---|---|---|
| `kafka_key` | string | yes | Kafka `key` bytes cast to UTF-8 string |
| `raw_payload` | string | **yes** | Kafka `value` bytes cast to UTF-8 string, unchanged |
| `kafka_topic` | string | no | Kafka `topic` |
| `kafka_partition` | int | no | Kafka `partition` |
| `kafka_offset` | long | no | Kafka `offset` |
| `kafka_timestamp` | timestamp | yes | Kafka record timestamp |
| `ingested_at` | timestamp | no | `current_timestamp()` at micro-batch time |

`(kafka_topic, kafka_partition, kafka_offset)` uniquely identifies a Bronze row and is
the natural deduplication key for Silver.

### Guarantees

- **No schema drift.** The streaming DataFrame must equal `BRONZE_SCHEMA` exactly (names,
  order, types, nullability), or `write_bronze_stream` raises before starting. The table
  is created with that schema and written with `mergeSchema=false`, and
  `spark.databricks.delta.schema.autoMerge.enabled=false`. A v2 payload with new fields
  (e.g. `firmware_version`) adds **no** columns; the fields stay inside `raw_payload`.
- **Byte fidelity.** Casting binary to string reinterprets the bytes as UTF-8 without
  changing them. Valid JSON, malformed JSON and multi-byte UTF-8 are stored unchanged.
- **Tombstones kept.** A Kafka record with a null value is stored with
  `raw_payload = NULL`. This is why `raw_payload` is nullable: replacing the null with
  a placeholder like `""` would make a tombstone look like an empty message.
- **Nothing dropped.** The transform is a single `select` with no filter: one output
  row per input row.
- **Native expressions only.** No Python UDFs and no SQL strings. Tests check both the
  query plans and the module source.

### Non-null Kafka metadata
Spark's Kafka source declares `topic`, `partition` and `offset` as nullable, even though
Kafka always sets them. To match the non-nullable `BRONZE_SCHEMA` fields, the transform
uses `coalesce(col, sentinel)` with sentinels `""` / `-1` / `-1`. This is the only
PySpark-native way to make a column non-nullable. Real Kafka records never trigger a
sentinel, and an offset of `-1` would stand out as an anomaly if one ever did.

## 2. Pipeline

```text
read_kafka_stream ──► transform_to_bronze ──► write_bronze_stream
       ▲                                        │  (append, checkpointed)
kafka_source_options                  ensure_bronze_table (createIfNotExists, explicit schema)
```

| Function | Responsibility |
|---|---|
| `BronzeSettings.from_env()` | Read + validate env vars; error names every missing variable |
| `build_spark_conf(settings)` | Delta extensions/catalog, schema auto-merge off, S3A → RustFS (path-style, SigV4 creds, SSL from endpoint scheme) |
| `kafka_source_options(settings, …)` | `subscribe`, `kafka.bootstrap.servers`, `kafka.group.id`, `maxOffsetsPerTrigger`, `startingOffsets=earliest`, `failOnDataLoss=true` |
| `build_spark_session(settings, …)` | `SparkSession` via `configure_spark_with_delta_pip`, adding the Kafka and `hadoop-aws` packages |
| `transform_to_bronze(df)` | Kafka-shaped DataFrame → `BRONZE_SCHEMA` |
| `ensure_bronze_table(spark, path)` | `DeltaTable.createIfNotExists(...).addColumns(BRONZE_SCHEMA)` |
| `write_bronze_stream(df, path, ckpt, …)` | Schema assertion; `format("delta")`, `outputMode("append")`, checkpoint, optional `availableNow` trigger |
| `run_bronze_ingest(spark, settings, …)` | Wires the above; `topic`, `consumer_group`, `table_path`, `checkpoint_path` are overridable (tests use this) |

### Defaults
- Table: `s3a://${RUSTFS_BUCKET}/bronze/telemetry_raw`
- Checkpoint: `${SPARK_CHECKPOINT_DIR}/bronze/telemetry_raw`
- Starting offsets for a new checkpoint: `earliest`

## 3. Delivery Semantics

- **Exactly-once into Bronze.** Offsets are committed to the Spark checkpoint, and each
  micro-batch is committed to Delta in one transaction. Delta skips a batch that is
  re-delivered after a crash. If the same job is re-run with the same checkpoint and no
  new messages, it appends nothing; the integration test checks this.
- **Fail loudly instead of losing data.** With `failOnDataLoss=true`, the query fails if
  Kafka retention deleted offsets the checkpoint expected to read.
- **Backpressure.** At most `KAFKA_MAX_OFFSETS_PER_TRIGGER` offsets per micro-batch,
  spread across partitions.
- **Consumer group.** `KAFKA_CONSUMER_GROUP` is set as `kafka.group.id` so the
  consumer can be identified (and authorized via ACLs) on the broker. Spark doesn't commit
  offsets to Kafka, so broker-side group lag is **not** a measure of Bronze progress;
  use the checkpoint or the stream's progress metrics instead. Don't run two
  queries with the same group id at once.

## 4. Running

```bash
set -a && source .env && set +a
docker compose up -d --wait kafka rustfs && docker compose run --rm rustfs-bucket-init

telemetry-bronze                   # continuous micro-batches (Ctrl-C to stop)
telemetry-bronze --available-now   # drain everything currently in Kafka, then exit
# equivalently: python -m telemetry_lakehouse.bronze.ingest [--available-now]
```

## 5. Operations

- **The checkpoint is the source of truth for progress.** It is local
  (`./checkpoints/`), while the table lives in RustFS. If you delete the checkpoint and
  keep the table, the next run replays from `earliest` and **appends duplicates** to
  Bronze. Silver must therefore deduplicate on
  `(kafka_topic, kafka_partition, kafka_offset)`. To start fresh, delete the checkpoint
  and the table prefix together.
- **Schema changes are deliberate.** Changing `BRONZE_SCHEMA` needs a new table, or
  an explicit Delta `ALTER`, plus a new checkpoint. Auto-merge is off on purpose.
- **Jars.** The first session start downloads Delta, `spark-sql-kafka-0-10` and
  `hadoop-aws` from Maven Central into `~/.ivy2`.

## 6. Known Limitations / Next Steps

- No DLQ at Bronze by design: malformed payloads and tombstones go to the DLQ during
  Silver promotion.
- No in-repo continuous-run supervision (restart on failure, metrics export) yet.
- `BRONZE_SCHEMA` may move to `contracts/` once Silver contracts exist.
- The Delta log store is Delta's default for `s3a` (safe for a single driver). That is
  correct for this local stack; multi-writer setups would need a coordinated log store.
