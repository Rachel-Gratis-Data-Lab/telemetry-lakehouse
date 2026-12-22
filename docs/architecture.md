# Architecture Overview — `telemetry-lakehouse`

This page is the home for the system-wide view: data flow, cross-layer design decisions,
infrastructure, storage, configuration, code layout and dependencies. Layer contracts and
operations live in the layer docs:

- [bronze-ingest.md](bronze-ingest.md)
- [silver-reconciliation.md](silver-reconciliation.md)
- [gold-aggregation.md](gold-aggregation.md)
- [postgis-sink.md](postgis-sink.md)

Tests are described in [testing.md](testing.md). An end-to-end replay with a deterministic
seed batch is in [demo-walkthrough.md](demo-walkthrough.md). What changes for a production
deployment is in [local-to-production.md](local-to-production.md) (§8 below).

## 1. Objective
Showcase Project #1 implements a zero-data-loss streaming telemetry lakehouse on a
**$0 local container stack**. It demonstrates:

- exactly-once processing;
- late-arriving event reconciliation;
- ACID transaction guarantees;
- open-format interoperability;
- local Infrastructure-as-Code.

## 2. Implementation Status

| Layer | Status | Docs |
|---|---|---|
| Local stack (Compose, Terraform/LocalStack) | ✅ M0 | §4 |
| Bronze raw ingest (Kafka → Delta on RustFS) | ✅ M1 | [bronze-ingest.md](bronze-ingest.md) |
| Silver reconciliation + DLQ (Bronze Delta → Silver/DLQ Delta) | ✅ M1 | [silver-reconciliation.md](silver-reconciliation.md) |
| Gold hourly rollups (Silver CDF → Gold Delta, Liquid Clustering, Iceberg-compatible) | ✅ M2 | [gold-aggregation.md](gold-aggregation.md) |
| PostGIS spatial sink (Silver CDF → latest point per device, `geometry(Point, 4326)`, GiST) | ✅ M2 | [postgis-sink.md](postgis-sink.md) |
| DuckDB zero-copy read check (`delta` extension over Gold; column mapping resolved) | ✅ M2 | [gold-aggregation.md §6](gold-aggregation.md#6-serving-zero-copy-duckdb-reads) |
| Schema/contract suite (every schema pinned; written tables checked against contracts) | ✅ M2 | [testing.md](testing.md) |
| Test tiers and `scripts/verify.sh` | ✅ | [testing.md](testing.md) |
| CI: GitHub Actions static/IaC checks + `verify.sh` (no containers) | ✅ | [testing.md §CI](testing.md#continuous-integration-githubworkflowsciyml) |
| Demo walkthrough (`scripts/demo_seed.py` + runbook) | ✅ | [demo-walkthrough.md](demo-walkthrough.md) |
| v1.0.0 release | ✅ | [CHANGELOG.md](../CHANGELOG.md) |

## 3. Data Flow (Medallion Architecture)

```text
[Kafka topic: telemetry.raw]
            │  maxOffsetsPerTrigger
            ▼
  Bronze: append-only Delta, strict Kafka envelope, raw_payload verbatim   ✅
            │  Delta readStream, maxFilesPerTrigger
            ▼
  Silver: parse + validate ─┬─► Silver Delta  (MERGE INTO, one row per          ✅
                            │                  device_id + event_timestamp)
                            └─► DLQ Delta     (one failure code, raw payload intact)
            │  Change Data Feed readStream, maxFilesPerTrigger (two independent queries)
            ├──────────────────────────────────────────────────────────────┐
            ▼                                                              ▼
  Gold: hourly rollups by device_type × geohash_prefix  ✅   PostGIS sink: latest point per   ✅
        (MERGE INTO, affected windows only),                 device → PostgreSQL
        Liquid Clustering, IcebergCompatV2                   telemetry_gold_spatial
            │                                                (ON CONFLICT upsert, GiST)
            ▼
  DuckDB zero-copy read (delta_scan: _delta_log + Parquet in place)          ✅
```

Exactly-once at every hop comes from the same three pieces: a Spark checkpoint per
streaming query, Delta's transactional commits, and (at Silver and Gold) idempotent
MERGEs. The PostGIS sink writes outside Delta, so its PostgreSQL commit and its
checkpoint commit are separate. A guarded upsert makes a replayed batch a no-op (see
[postgis-sink.md §4](postgis-sink.md#4-upsert-semantics)).

### Design decisions
*The first two approved 2026-12-20; the rest 2026-12-21 (DuckDB serving included).*

- **Validation happens at Silver, not Bronze.** Bronze is a byte-faithful landing zone.
  - Parsing at Bronze would let a bad parse or contract bug lose data before it is
    durably stored.
  - Instead, Bronze stores every Kafka record, including malformed JSON and tombstones.
    Silver decides what is valid and quarantines the rest.
  - Because Bronze holds every record, Silver can always be re-run against the original
    data.
- **Silver is stateless: no `withWatermark()` and no RocksDB state.** In Spark 3.5 a
  watermark silently drops new events that arrive later than its delay, and one device
  with a future clock would push it ahead for every device.
  - Silver uses per-batch `row_number()` dedup plus `MERGE INTO`.
  - A `FUTURE_EVENT_TIMESTAMP` rule quarantines broken clocks.
  - Full rationale:
    [silver-reconciliation.md §4](silver-reconciliation.md#why-there-is-no-watermark-or-rocksdb-state-at-silver).
- **Gold recomputes affected windows from Silver's Change Data Feed.** Silver is
  MERGE-updated, so a plain Delta stream of it would fail on update commits, and
  `skipChangeCommits` would skip whole MERGEs, inserts included.
  - Silver has `delta.enableChangeDataFeed=true`. Gold streams the feed and recomputes
    every window touched by an insert, an update pre-image or an update post-image, using
    all Silver rows in that window.
  - Like Silver, Gold is stateless: no watermark, so late readings of any age update
    their hour.
  - Details: [gold-aggregation.md §4](gold-aggregation.md#4-incremental-recompute-and-merge-semantics).
- **Gold is Iceberg-compatible but UniForm is off.** In Delta 3.3 OSS, UniForm Iceberg
  metadata is generated only for metastore-registered tables, and every table here is
  path-based.
  - Gold sets `delta.enableIcebergCompatV2` and name column mapping, but not
    `delta.universalFormat.enabledFormats`.
  - Details: [gold-aggregation.md §5](gold-aggregation.md#5-table-layout-liquid-clustering-and-iceberg-compatibility).
- **Serving reads Delta natively in DuckDB, not Iceberg.** Because path-based Gold has
  no Iceberg metadata, DuckDB reads it with its `delta` extension.
  - The extension reads `_delta_log`, resolves name-mode column mapping, and scans the
    snapshot's Parquet files in place. Nothing is copied or converted.
  - Spark and DuckDB results are tested for exact equality, locally and on RustFS.
  - Details: [gold-aggregation.md §6](gold-aggregation.md#6-serving-zero-copy-duckdb-reads).
- **The PostGIS sink streams Silver's change feed and skips unchanged rows.**
  - It is its own query and checkpoint, next to Gold, and keeps the latest point per
    device.
  - Its `ON CONFLICT` guard accepts only a later `event_timestamp`, or the same one with
    different values. Replays and stale readings write nothing, so `updated_at` moves only
    when a row really changes.
  - Coordinates stay WGS 84 (`geometry(Point, 4326)`), with no reprojection.
  - Details: [postgis-sink.md §4](postgis-sink.md#4-upsert-semantics).

## 4. Local Infrastructure & Storage

All services run via `docker-compose.yml`; credentials come from `.env` (see `.env.example`).

| Service | Port(s) | Role |
|---|---|---|
| Kafka (KRaft) | 9092 | Streaming broker (`telemetry.raw`) |
| `rustfs-init` (one-shot) | — | Chowns the RustFS data volume to UID 10001 |
| RustFS | 9000 (S3), 9001 (console) | Local S3-compatible storage for Delta Lake tables; file inspection |
| `rustfs-bucket-init` (one-shot) | — | Idempotently creates `${RUSTFS_BUCKET:-telemetry-lakehouse}` in RustFS |
| LocalStack | 4566 | Terraform/IaC validation target (S3 only); LocalStack Hobby auth token |
| PostgreSQL + PostGIS (`postgis/postgis:16-3.5`) | 5432 | Spatial Gold sink (`telemetry_gold_spatial`) |

**LocalStack vs RustFS:**

- `terraform/` targets LocalStack only, to prove the IaC.
- Pipeline data lives in RustFS, which Terraform does not manage.
- The bucket name `telemetry-lakehouse` exists in both: Terraform creates it in
  LocalStack, and the `rustfs-bucket-init` Compose service creates it in RustFS.

**RustFS bucket bootstrap:**

1. `rustfs-bucket-init` waits for RustFS to be healthy.
2. It uses the RustFS image's own `curl` with AWS SigV4 to send `HEAD` to the bucket.
3. It `PUT`s the bucket only if it is missing. A `409` from a concurrent create also
   counts as success.

It is safe to run repeatedly:

```bash
docker compose run --rm rustfs-bucket-init
```

### Storage layout and shared settings (`telemetry_lakehouse.storage`)

`storage.TableLayout` is the single source for table prefixes. Each streaming query's
checkpoint subdirectory reuses the prefix of the table it owns.

| `TableLayout` | Delta table | Checkpoint |
|---|---|---|
| `BRONZE` | `s3a://${RUSTFS_BUCKET}/bronze/telemetry_raw/` | `${SPARK_CHECKPOINT_DIR}/bronze/telemetry_raw` |
| `SILVER` | `s3a://${RUSTFS_BUCKET}/silver/telemetry/` | `${SPARK_CHECKPOINT_DIR}/silver/telemetry` (the one Silver+DLQ query) |
| `DLQ` | `s3a://${RUSTFS_BUCKET}/dlq/telemetry/` | — (written by the Silver query) |
| `GOLD` | `s3a://${RUSTFS_BUCKET}/gold/telemetry_hourly/` | `${SPARK_CHECKPOINT_DIR}/gold/telemetry_hourly` |
| — (PostgreSQL, not RustFS) | `public.telemetry_gold_spatial` | `${SPARK_CHECKPOINT_DIR}/gold/postgis_spatial` (`gold.postgis.config.POSTGIS_CHECKPOINT`) |
| — | `s3a://${RUSTFS_BUCKET}/_it/<run_id>/` | Integration-test tables; deleted after each test |

Every layer's settings class composes `StorageSettings`, which holds:

- the RustFS endpoint, keys and bucket (keys held as `SecretStr`);
- the region;
- the checkpoint root.

The layers build their Spark conf on `delta_s3a_spark_conf()`:

- Delta extensions/catalog, with session schema auto-merge **off**;
- S3A → RustFS, with path-style access, SigV4 credentials, and SSL derived from the
  endpoint scheme.

The `hadoop-aws` package coordinate (`s3a_packages()`) is defined here too.

Operational notes that apply to every layer:

- **Local checkpoints.** Checkpoints live on the local filesystem (default
  `./checkpoints/`, git-ignored) while the tables live in RustFS. The checkpoint is each
  query's source of truth for progress; the layer docs explain what deleting one does.
- **Single writer.** Tables use Delta's default S3A log store, which is safe for one
  driver. That is correct for this local stack; multi-writer setups would need a
  coordinated log store (see
  [local-to-production.md §4](local-to-production.md#4-concurrent-consumers-and-jobs)).

## 5. Configuration

All runtime configuration is read from environment variables, and there are no defaults
in code for endpoints or credentials. Each settings class reads its variables with
`storage.require_env`, which fails fast with an error naming every missing variable.

| Variable | Read by | Purpose |
|---|---|---|
| `RUSTFS_ENDPOINT` | `StorageSettings` | RustFS S3 endpoint; `https` enables S3A SSL |
| `RUSTFS_ACCESS_KEY` / `RUSTFS_SECRET_KEY` | `StorageSettings`, compose | Credentials (held as `SecretStr`) |
| `RUSTFS_BUCKET` | `StorageSettings`, compose | Bucket holding Delta tables |
| `AWS_REGION` | `StorageSettings`, compose | SigV4 signing region |
| `SPARK_CHECKPOINT_DIR` | `StorageSettings` | Root of streaming checkpoints |
| `SPARK_MASTER` | `BronzeSettings`, `SilverSettings`, `GoldSettings` (also via `PostgisSinkSettings.gold`) | e.g. `local[*]` |
| `KAFKA_BOOTSTRAP_SERVERS` | `BronzeSettings` | Broker list |
| `KAFKA_TELEMETRY_TOPIC` | `BronzeSettings` | Topic to subscribe to |
| `KAFKA_CONSUMER_GROUP` | `BronzeSettings` | `kafka.group.id` (identification only; offsets live in the checkpoint) |
| `KAFKA_MAX_OFFSETS_PER_TRIGGER` | `BronzeSettings` | Kafka backpressure cap per micro-batch (> 0) |
| `SPARK_MAX_FILES_PER_TRIGGER` | `SilverSettings`, `GoldSettings` | `maxFilesPerTrigger` cap per micro-batch (> 0) on the Bronze source (Silver) and on the Silver change feed (Gold, PostGIS sink) |
| `POSTGRES_HOST` / `POSTGRES_PORT` | `PostgresSettings` | PostgreSQL host and port (1–65535) |
| `POSTGRES_DB` / `POSTGRES_USER` | `PostgresSettings`, compose | Database and role |
| `POSTGRES_PASSWORD` | `PostgresSettings`, compose | Password (held as `SecretStr`; passed to psycopg as a keyword, never in a URL) |

`.env` also carries LocalStack, `DATABASE_URL`, `KAFKA_DLQ_TOPIC` and
`DELTA_WAREHOUSE_DIR`, which the pipeline does not use. The PostGIS sink reads the
`POSTGRES_*` variables rather than parsing `DATABASE_URL`. The DLQ is a Delta table, not
a Kafka topic.

## 6. Code Layout

```text
src/telemetry_lakehouse/
├── storage.py       StorageSettings, require_env, delta_s3a_spark_conf, s3a_packages,
│                    TableLayout, table_path, checkpoint_path
├── contracts/
│   ├── schemas.py   BRONZE_SCHEMA, KAFKA_SOURCE_SCHEMA, KNOWN_TELEMETRY_SCHEMA, SILVER_SCHEMA,
│   │                DLQ_SCHEMA, GOLD_SCHEMA (+ SILVER_KEY, DLQ_KEY, GOLD_KEY)
│   │                POSTGIS_SINK_SCHEMA (+ POSTGIS_KEY)
│   ├── gold.py      Gold clustering columns, table properties, window, geohash constants
│   ├── postgis.py   PostGIS table/index names, SRID 4326, column roles
│   ├── failures.py  FailureStage / FailureReason codes + precedence
│   └── telemetry.py Pydantic v1/v2 payload models, WGS 84 bounds, future-skew limit
├── bronze/
│   ├── config.py    BronzeSettings (storage + Kafka + master), Kafka source options
│   ├── session.py   SparkSession factory (+ Kafka & hadoop-aws packages)
│   └── ingest.py    read → transform → ensure table → append stream; `telemetry-bronze` CLI
├── silver/
│   ├── config.py    SilverSettings (storage + master + maxFilesPerTrigger), Silver SQL conf
│   ├── session.py   SparkSession factory (+ hadoop-aws package)
│   ├── transform.py parse_bronze, classify, to_silver, to_dlq, dedup_latest
│   ├── merge.py     Silver upsert MERGE, DLQ insert-only MERGE, foreachBatch handler
│   └── pipeline.py  Bronze readStream → foreachBatch; `telemetry-silver` CLI
└── gold/
    ├── config.py    GoldSettings (storage + master + maxFilesPerTrigger), CDF source options
    ├── session.py   SparkSession factory (+ hadoop-aws package)
    ├── transform.py geohash_prefix, to_gold_input, affected_windows, aggregate_windows,
    │                recompute_affected
    ├── merge.py     ensure_gold_table (clusterBy + Iceberg compat), merge_gold,
    │                Silver CDF guard, foreachBatch handler
    ├── pipeline.py  Silver CDF readStream → foreachBatch; `telemetry-gold` CLI
    └── postgis/     PostGIS spatial sink (see postgis-sink.md)
        ├── config.py    PostgresSettings (POSTGRES_*), PostgisSinkSettings (gold + postgres), connect
        ├── ddl.py       versioned, idempotent migrations; ensure_spatial_schema
        ├── transform.py latest_per_device (CDF batch → one row per device)
        ├── writer.py    guarded ON CONFLICT upsert; upsert_points
        └── pipeline.py  Silver CDF readStream → foreachBatch upsert; `telemetry-postgis` CLI
tests/
├── unit/            fast, container-free (see testing.md)
└── integration/     live Kafka + RustFS + PostgreSQL (`pytest -m integration`)
```

## 7. Runtime Dependencies

| Component | Version | Notes |
|---|---|---|
| Python | ≥ 3.11 (dev: 3.12) | |
| JDK | 17 | Required by PySpark; not a pip dependency |
| PySpark | `>=3.5.3,<3.6` | Spark 3.5 / Scala 2.12 |
| delta-spark | `>=3.3,<3.4` | Delta Lake 3.x (≥ 3.2 needed for `withSchemaEvolution()` and `DeltaTableBuilder.clusterBy()`); `delta-iceberg` is deliberately not used (see [gold-aggregation.md §5](gold-aggregation.md#5-table-layout-liquid-clustering-and-iceberg-compatibility)) |
| `spark-sql-kafka-0-10_2.12` | = installed PySpark version | Bronze only; pulled from Maven at session start |
| `hadoop-aws` | 3.3.4 | Matches PySpark 3.5's bundled Hadoop |
| psycopg (`psycopg[binary]`) | `>=3.2,<4` | PostGIS sink: `ON CONFLICT` upserts, geometry SQL, safe identifier composition (`psycopg.sql`) |
| PostgreSQL + PostGIS | 16 + 3.5 (`postgis/postgis:16-3.5`) | Compose service; not a pip dependency |
| confluent-kafka, boto3 | dev extra | Integration-test producer/admin and RustFS cleanup |
| duckdb | dev extra, `>=2.0,<3` (tested 2.0.1) | Zero-copy Gold reads via the `delta` extension (`f41762b37b`), which `INSTALL delta` downloads once into `~/.duckdb` |

The first Spark start downloads the Maven jars into `~/.ivy2`, so it needs network access
once.

## 8. From Local to Production

v1.0.0 is built and verified on a single-host, $0 stack. The design guarantees carry over
to a production deployment unchanged:

- byte-faithful Bronze;
- stateless MERGE reconciliation, with no watermark;
- DLQ quarantine;
- affected-window Gold recompute;
- guarded PostGIS upserts.

What changes is the platform around them:

- managed Kafka, S3 and PostgreSQL;
- a Spark cluster with checkpoints on object storage;
- a coordinated Delta log store once a table has more than one writer;
- workload identity and TLS instead of `.env` keys and plaintext;
- scheduled `OPTIMIZE` / `VACUUM`;
- scaling by partitions and executors rather than by more writer queries.

The full guide covers deployment, concurrent consumers and jobs, security, high-volume
scaling, and a readiness checklist:
[local-to-production.md](local-to-production.md).
