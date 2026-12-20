# Architecture Overview — `telemetry-lakehouse`

## 1. Objective
Showcase Project #1 implements a zero-data-loss streaming telemetry lakehouse on a
**$0 local container stack**, demonstrating exact-once processing, late-arriving event
reconciliation, ACID transaction guarantees, open-format interoperability, and local
Infrastructure-as-Code.

## 2. Implementation Status

| Layer | Status | Docs |
|---|---|---|
| Local stack (Compose, Terraform/LocalStack) | ✅ M0 | this page, §4 |
| Bronze raw ingest (Kafka → Delta on RustFS) | ✅ M1 (first slice) | [bronze-ingest.md](bronze-ingest.md) |
| Silver reconciliation + DLQ | ⏳ M1 (planned) | — |
| Gold serving, PostGIS sink, DuckDB UniForm | ⏳ M2 (planned) | — |
| Test tiers and `scripts/verify.sh` | ✅ | [testing.md](testing.md) |

## 3. Data Flow (Medallion Architecture)

```text
[Kafka Topic: telemetry.raw]
            │
            ▼
  Bronze Raw Ingest (PySpark Structured Streaming)              ✅ implemented
  - Strict Kafka-envelope schema (BRONZE_SCHEMA); payload kept verbatim
    as a UTF-8 string in raw_payload (never parsed, nothing dropped)
  - Backpressure guard: Kafka maxOffsetsPerTrigger
  - Exactly-once: Spark checkpoint + Delta transactional streaming sink
  - Append-only Delta Lake 3.x table on RustFS; no schema evolution
            │
            ▼
  Silver Promotion & Reconciliation (Delta Lake MERGE INTO)     ⏳ planned
  - Parse raw_payload; contract + WGS 84 (EPSG:4326) coordinate validation
  - Invalid / malformed / tombstone records ──► Dead Letter Queue (DLQ) Delta table
  - withWatermark() + RocksDB state store for late/out-of-order events
  - Idempotent upsert/deduplication
  - Controlled schema evolution (mergeSchema) isolated to Silver promotion
            │
            ▼
  Gold Serving & Interoperability                               ⏳ planned
  - Liquid Clustering (clusterBy) for high-cardinality layouts
  - Delta UniForm (Iceberg metadata) for zero-copy DuckDB reads
  - Lightweight PostgreSQL + PostGIS spatial Gold sink
```

### Why validation moved out of Bronze
*Approved design decision (2026-12-20).*

Bronze is a byte-faithful landing zone. Validating coordinates or routing malformed
records at Bronze would mean parsing the payload there, so a bad parse or contract bug
could lose data before it is durably stored. Instead, Bronze stores every Kafka record,
including malformed JSON and tombstones. Silver decides what is valid and routes
everything else to the DLQ. Because every record is kept in Bronze, Silver can always be
re-run against the original data.

Stateful backpressure (`withWatermark()`, RocksDB) belongs where state exists: Silver
deduplication. Bronze is a stateless projection whose only guard is
`maxOffsetsPerTrigger`. (`maxFilesPerTrigger` applies to file sources, not Kafka.)

## 4. Local Infrastructure & Storage Topology

All services run via `docker-compose.yml`; credentials come from `.env` (see `.env.example`).

| Service | Port(s) | Role |
|---|---|---|
| Kafka (KRaft) | 9092 | Streaming broker (`telemetry.raw`, `telemetry.dlq`) |
| `rustfs-init` (one-shot) | — | Chowns the RustFS data volume to UID 10001 |
| RustFS | 9000 (S3), 9001 (console) | Local S3-compatible storage for Delta Lake tables; file inspection |
| `rustfs-bucket-init` (one-shot) | — | Idempotently creates `${RUSTFS_BUCKET:-telemetry-lakehouse}` in RustFS |
| LocalStack | 4566 | Terraform/IaC validation target (S3 only); LocalStack Hobby auth token |
| PostgreSQL + PostGIS | 5432 | Spatial Gold sink |

**LocalStack vs RustFS:** `terraform/` targets LocalStack only, to prove the IaC.
Pipeline data lives in RustFS, which Terraform does not manage. The bucket name
`telemetry-lakehouse` exists in both: created by Terraform in LocalStack, and by the
`rustfs-bucket-init` Compose service in RustFS.

**RustFS bucket bootstrap:** `rustfs-bucket-init` waits for RustFS to be healthy, then
uses the RustFS image's own `curl` with AWS SigV4. It sends `HEAD` to the bucket and
`PUT`s it only if it is missing; a `409` from a concurrent create also counts as
success. It is safe to run repeatedly:

```bash
docker compose run --rm rustfs-bucket-init
```

### Storage layout (RustFS)

| Path | Contents |
|---|---|
| `s3a://${RUSTFS_BUCKET}/bronze/telemetry_raw/` | Bronze Delta table (`_delta_log/` + Parquet) |
| `s3a://${RUSTFS_BUCKET}/_it/<run_id>/` | Integration-test tables; deleted after each test |

Streaming checkpoints live on the local filesystem under `SPARK_CHECKPOINT_DIR`
(default `./checkpoints/`, git-ignored). See
[bronze-ingest.md § Operations](bronze-ingest.md#operations) for what that implies.

## 5. Configuration

All runtime configuration is read from environment variables; there are no defaults in
code for endpoints or credentials. A missing variable fails fast with an error naming it.

| Variable | Used by | Purpose |
|---|---|---|
| `RUSTFS_ENDPOINT` | Spark S3A | RustFS S3 endpoint; `https` enables S3A SSL |
| `RUSTFS_ACCESS_KEY` / `RUSTFS_SECRET_KEY` | Spark S3A, compose | Credentials (held as `SecretStr`) |
| `RUSTFS_BUCKET` | Bronze paths, compose | Bucket holding Delta tables |
| `AWS_REGION` | Spark S3A, compose | SigV4 signing region |
| `KAFKA_BOOTSTRAP_SERVERS` | Kafka source | Broker list |
| `KAFKA_TELEMETRY_TOPIC` | Kafka source | Topic to subscribe to |
| `KAFKA_CONSUMER_GROUP` | Kafka source | `kafka.group.id` (identification only; offsets live in the checkpoint) |
| `KAFKA_MAX_OFFSETS_PER_TRIGGER` | Kafka source | Backpressure cap per micro-batch (must be > 0) |
| `SPARK_MASTER` | SparkSession | e.g. `local[*]` |
| `SPARK_CHECKPOINT_DIR` | Bronze writer | Root of streaming checkpoints |

`.env` also carries LocalStack, PostgreSQL, `KAFKA_DLQ_TOPIC`, `DELTA_WAREHOUSE_DIR` and
`SPARK_MAX_FILES_PER_TRIGGER`; Bronze does not use these yet.

## 6. Code Layout

```text
src/telemetry_lakehouse/
├── bronze/
│   ├── schema.py    BRONZE_SCHEMA, KAFKA_SOURCE_SCHEMA
│   ├── config.py    BronzeSettings (env → validated settings), Spark/S3A conf, Kafka options, paths
│   ├── session.py   Delta-enabled SparkSession factory (+ Kafka & hadoop-aws Maven packages)
│   └── ingest.py    read → transform → ensure table → append stream; `telemetry-bronze` CLI
├── silver/          (planned)
├── gold/            (planned)
└── contracts/       (planned; BRONZE_SCHEMA may move here)
tests/
├── unit/            fast, container-free: config, transform, local Delta streaming smoke
└── integration/     live Kafka + RustFS (`pytest -m integration`)
```

## 7. Runtime Dependencies

| Component | Version | Notes |
|---|---|---|
| Python | ≥ 3.11 (dev: 3.12) | |
| JDK | 17 | Required by PySpark; not a pip dependency |
| PySpark | `>=3.5.3,<3.6` | Spark 3.5 / Scala 2.12 |
| delta-spark | `>=3.3,<3.4` | Delta Lake 3.x |
| `spark-sql-kafka-0-10_2.12` | = installed PySpark version | Pulled from Maven at session start |
| `hadoop-aws` | 3.3.4 | Matches PySpark 3.5's bundled Hadoop |
| confluent-kafka, boto3 | dev extra | Integration-test producer/admin and RustFS cleanup |

The first Spark start downloads the Maven jars into `~/.ivy2`, so it needs network access
once.
