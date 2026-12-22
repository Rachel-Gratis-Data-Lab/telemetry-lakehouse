# From Local Stack to Production

This guide explains what changes when `telemetry-lakehouse` moves from the $0 local stack
to a production deployment. It covers deployment, concurrent consumers and jobs,
security, and high-volume scaling.

It is guidance, not shipped code. v1.0.0 is built and verified for the single-host local
stack only. Every item below marked **code change** needs work in `src/` before it applies.

Background: [architecture.md](architecture.md). Layer details:
[bronze-ingest.md](bronze-ingest.md), [silver-reconciliation.md](silver-reconciliation.md),
[gold-aggregation.md](gold-aggregation.md), [postgis-sink.md](postgis-sink.md).

## 1. What carries over unchanged

These guarantees come from the design, not from the local stack, so they carry over as-is:

- **Byte-faithful Bronze.** Bronze has a strict schema, and every record is kept,
tombstones included.
- **Stateless reconciliation.** Silver reconciles with `MERGE INTO` and no watermark, so
late data of any age is reconciled rather than dropped.
- **DLQ quarantine.** Every invalid record lands in the DLQ with exactly one failure code
and its raw payload.
- **Gold recomputes affected windows only.** It recomputes each hour a change touches,
from Silver's Change Data Feed, and leaves identical windows untouched.
- **Guarded PostGIS upserts.** Replays and stale readings write nothing.
- **Exactly-once per hop.** Each query has a checkpoint, Delta commits are
transactional, and the MERGEs and upserts are idempotent.

Most production work is configuration: endpoints, credentials, the log store, and cluster
size. The DataFrame logic does not change.

## 2. Component mapping

| Local (v1.0.0) | Production equivalent | Notes |
|---|---|---|
| Kafka (KRaft, single broker, Compose) | Managed Kafka (Amazon MSK, Confluent Cloud) or a multi-broker cluster | Replication factor ≥ 3, `min.insync.replicas=2`, retention longer than the longest planned Bronze outage (`failOnDataLoss=true` fails the query if offsets expire) |
| RustFS (S3-compatible) | Amazon S3, or another S3-compatible store | `RUSTFS_ENDPOINT` becomes the store's endpoint; an `https` scheme already turns on S3A SSL |
| `local[*]` Spark, one process per job | Spark on Kubernetes (Spark Operator), Amazon EMR, or a managed platform (e.g., Databricks Jobs / Lakeflow) | One long-running driver per streaming query |
| Local checkpoints (`./checkpoints`) | Checkpoints on durable, versioned object storage next to the tables | Losing a checkpoint is safe (every hop is idempotent) but forces a full re-read |
| Path-based Delta tables | Unity Catalog, AWS Glue Data Catalog, or Hive Metastore-registered tables | Enables centralized governance, lineage, and UniForm Iceberg metadata (§6) |
| PostgreSQL + PostGIS container | Managed PostgreSQL with PostGIS (e.g., Amazon RDS or Aurora PostgreSQL) | `ensure_spatial_schema` runs the versioned migrations unchanged |
| DuckDB `delta_scan` from a laptop | DuckDB in a serving service or analyst notebooks, with read-only credentials | Still zero-copy; reads the snapshot in place |
| Terraform → LocalStack (S3 only) | Terraform → real cloud accounts | See §3 |
| GitHub Actions: static checks + `verify.sh` | Add the integration tier against an ephemeral environment, plus deploy jobs | See §3 |

## 3. Production deployment

### Packaging

- **Pin dependencies.** v1.0.0 has no `uv.lock`, so installs take the newest versions
`pyproject.toml` allows. Production builds should install from a lock file.
- **Bake jars into the image.** Locally, Spark downloads the Kafka, `hadoop-aws`, and Delta
jars from Maven at session start. A production image should contain them, so a driver
restart does not depend on Maven Central.
- **One image, four entry points.** The image runs `telemetry-bronze`, `telemetry-silver`,
`telemetry-gold`, and `telemetry-postgis` as separate workloads.

### Run modes

- **Continuous.** Each CLI without `--available-now` is a long-running micro-batch
query. Run each as its own supervised workload (a Kubernetes Deployment or a
SparkApplication with a restart policy). Restarts are safe: every query resumes from
its checkpoint.
- **Scheduled.** `--available-now` drains what is pending and exits. An orchestrator
(Airflow, Dagster, Lakeflow Jobs, or cron) can run the chain Bronze → Silver → Gold/PostGIS
for hourly or daily freshness at lower cost.
- **Supervision and metrics (code change).** v1.0.0 has no in-repo restart supervision or
metrics export. Add a `StreamingQueryListener` that exports input rate, batch duration,
and source lag, and alert on a stalled query. Add structured JSON logging for driver/executor
diagnostics.

### Table maintenance & operations

Neither maintenance job is scheduled in v1.0.0:

- `OPTIMIZE` **on Gold (and Silver if clustered)** rewrites files into Liquid Clustering
order. Until it runs, file skipping on clustering keys relies on plain per-file stats.
- `VACUUM` **on every table** deletes files that MERGEs have removed from the snapshot.
Set its retention longer than the oldest checkpoint you might replay from, and longer
than any time-travel window readers depend on.
- **DLQ replay workflow.** Define an operational procedure to inspect quarantined records
by `failure_reason`, fix upstream producer bugs, and replay corrected payloads to Kafka
(or directly through Silver's reconciliation path) without duplicating existing rows.

Run `OPTIMIZE` and `VACUUM` as separate scheduled jobs, outside the streaming queries.

### Infrastructure as Code

`terraform/` targets LocalStack only. It creates the lakehouse bucket with versioning,
SSE, and a public-access block, using fixed `test` credentials. For a real account:

- **Remote state.** Use a remote backend with state locking (for example, S3 with
lockfile support), and keep one state per environment.
- **Credentials.** Remove the hard-coded LocalStack credentials and endpoint override.
Authenticate through the CI runner's OIDC role or an SSO profile.
- **New resources.** Add the IAM roles, the KMS key, the DynamoDB log-store table (§4),
managed Kafka, managed PostgreSQL, and VPC networking.
- **Run** `plan` **in CI**, and gate `apply` on review.

### CI/CD

- Keep the current container-free checks on every PR. (If the fast Spark test suite grows
slow, profile with `pytest --durations=15`, split pure-Python unit tests behind a `spark`
marker, and reuse a session-scoped `SparkSession` fixture.)
- Run the integration tier (`pytest -m integration`) against an ephemeral environment
before deploys. The tests already isolate their resources per run: their own topic,
`_it/<run_id>/` prefix, PostgreSQL schema, and checkpoints.
- Pin third-party GitHub Actions to commit SHAs. Deploy with short-lived OIDC credentials,
never stored keys.

## 4. Concurrent consumers and jobs

### Delta writers on S3 need a coordinated log store

Every table uses Delta's default S3A log store. That store is safe only when **a single
driver** writes to a table, because S3 does not provide the mutual exclusion that two
drivers committing the same version would need.

To let more than one cluster write to a table, configure Delta's DynamoDB-backed log
store (**code change** in `storage.delta_s3a_spark_conf()`):

- add the `io.delta:delta-storage-s3-dynamodb` package;
- set `spark.delta.logStore.s3a.impl=io.delta.storage.S3DynamoDBLogStore`;
- set the DynamoDB table and region options.

Use it once any table can have two writers, including a maintenance job running next to a
streaming query.

### One writer query per table, one checkpoint per query

The v1.0.0 topology already follows this rule, and production should keep it:

| Query | Reads | Writes | Checkpoint |
|---|---|---|---|
| Bronze | Kafka topic | Bronze | `bronze/telemetry_raw` |
| Silver | Bronze | Silver + DLQ | `silver/telemetry` |
| Gold | Silver CDF | Gold | `gold/telemetry_hourly` |
| PostGIS sink | Silver CDF | `telemetry_gold_spatial` | `gold/postgis_spatial` |

- **Do not share a checkpoint** between two running queries, and do not run two copies of
the same query. Spark rejects a duplicate only inside one Spark session; across
drivers nothing stops it, and the results are undefined.
- **Scale inside the query, not by adding queries.** Add Kafka partitions and executors.
Two Silver queries would both MERGE into Silver; Delta's optimistic concurrency would
fail one with a `ConcurrentAppendException` whenever their files overlap.
- **Add readers freely.** Gold and the PostGIS sink are two independent consumers of
Silver's Change Data Feed. A new downstream product (an alerting stream, a second rollup
granularity) is one more query with its own checkpoint, and it does not block the others.
- **Maintenance concurrency.** `OPTIMIZE` and `VACUUM` running next to a streaming MERGE
are concurrent writers. They need the coordinated log store above. Expect occasional
conflicts; Delta reports them, and a retried batch is idempotent.

### Kafka offsets & crash recovery

Spark keeps Kafka offsets in its checkpoint Write-Ahead Log (WAL) rather than committing
them back to the Kafka consumer group:

- **Crash before Delta commit:** uncommitted Parquet files are ignored by `_delta_log`.
On restart, Spark re-reads the exact offset range from the checkpoint and commits cleanly.
- **Crash after Delta commit, before checkpoint commit:** on restart, Spark replays the
batch, Delta checks the committed `batchId` transaction metadata in `_delta_log`, and
skips the duplicate append.
- **Monitoring:** broker-side consumer-group lag does **not** measure Bronze progress.
Monitor the Structured Streaming progress metrics instead. Use a distinct
`KAFKA_CONSUMER_GROUP` per environment so ACLs and broker dashboards can tell them apart.

### PostgreSQL

- `ensure_spatial_schema` already takes a `pg_advisory_xact_lock`, so several starters
serialize their migrations safely.
- The guarded `ON CONFLICT` upsert stays correct under two writers, because a row
only ever moves forward. Still run one sink query per PostgreSQL schema to avoid
unnecessary row-level lock contention.
- Readers (spatial queries, dashboards) should use a read replica, or at least a separate
read-only role.

## 5. Security

| Area | v1.0.0 local stack | Production |
|---|---|---|
| Secrets | `.env` file (git-ignored; settings hold keys and passwords as `SecretStr`) | A secrets manager (AWS Secrets Manager, Vault, or Kubernetes Secrets from an external store) injected as environment variables. The env-only settings classes need no change |
| Object-store credentials | Static RustFS keys | Workload identity (IRSA or EKS Pod Identity, EMR instance roles); no static keys. **Code change**: S3A credential-provider settings in `delta_s3a_spark_conf()` |
| Least privilege | One key for everything | One role per job: Bronze writes only `bronze/`; Silver reads `bronze/` and writes `silver/` + `dlq/`; Gold and PostGIS read `silver/`; Gold writes `gold/`; serving reads `gold/` only |
| Encryption at rest | Terraform sets SSE-S3 (AES256) on the LocalStack bucket | SSE-KMS with a customer-managed key; encrypted PostgreSQL storage and Kafka volumes |
| Encryption in transit | Plain HTTP and plaintext Kafka/PostgreSQL on localhost | HTTPS to the object store (already automatic for an `https` endpoint); **code change**: Kafka `kafka.security.protocol=SASL_SSL` (or mTLS) options in `kafka_source_options`, and `sslmode=verify-full` in the PostGIS `connect()` |
| Network | Ports published on localhost | Private subnets, VPC endpoints for S3, no public broker or database endpoints |
| Sensitive data | Synthetic telemetry | The DLQ stores raw payloads byte-for-byte, so it may hold whatever producers sent. Restrict DLQ access more tightly than Silver, and set a retention policy. Bucket versioning (already in Terraform) keeps deleted objects, so align lifecycle rules with any erasure duties |
| Supply chain | Unpinned Python deps; actions pinned by tag | Lock files, pinned action SHAs, image scanning, and a private Maven/PyPI mirror |
| CI token | Read-only (`contents: read`) | Keep it read-only; deploy jobs get scoped, short-lived OIDC roles |

## 6. High-volume scaling

| Pressure point | v1.0.0 behaviour | How to scale |
|---|---|---|
| Kafka ingest | `KAFKA_MAX_OFFSETS_PER_TRIGGER` caps each micro-batch | Add topic partitions; Spark reads one task per partition by default. Raise the cap together with executor count, and size batches for a steady micro-batch duration |
| Bronze small files | One commit per micro-batch | Turn on Delta optimized writes and auto compaction (`spark.databricks.delta.optimizeWrite.enabled`, `spark.databricks.delta.autoCompact.enabled`), and compact on a schedule. Set a Bronze retention policy only if replaying Silver from older Bronze data is no longer needed |
| Silver MERGE cost | Literal `event_timestamp` bounds give file skipping; Silver is not clustered | Combine Liquid Clustering on `(device_id, event_timestamp)`, **Deletion Vectors** (merge-on-read Roaring bitmaps that avoid rewriting whole Parquet files for small updates), and scheduled `OPTIMIZE`/`REORG`. Keep the `WHEN MATCHED AND source.ingested_at > target.ingested_at` guard so pure duplicates skip rewrites |
| Very late events | Reconciled by MERGE; the bounds widen to cover the batch | A batch that mixes current and months-old events scans a wider range. Keep `maxFilesPerTrigger` moderate during backfills, or replay backfills in a separate run |
| Shuffle | Spark defaults (`spark.sql.shuffle.partitions=200`) | Keep Adaptive Query Execution enabled (default in Spark 3.5), and tune shuffle partitions to match cluster cores and batch size |
| Gold recompute | Rebuilds each affected window from the current Silver snapshot | Cost grows with affected windows × rows per window, not with table size. At high event rates, hourly windows still work; finer granularities would be separate tables |
| Change Data Feed retention | CDF files follow Silver's log and `VACUUM` retention | Keep retention longer than the longest a downstream query can be down, or that query must restart from a fresh checkpoint (safe, but a full re-read) |
| PostGIS sink | Each batch's latest-per-device rows go through the driver, in one transaction with `executemany` chunks of 1,000 | For large fleets: write partitions in parallel, or bulk-load a staging table with `COPY` and run one set-based upsert with the same guard. Use a connection pooler (PgBouncer), and monitor GiST index bloat |
| Spatial history | Latest point per device only | Add a time-partitioned history table if tracks are needed, keeping the same WGS 84 `geometry(Point, 4326)` contract |
| Serving reads | DuckDB `delta_scan` from one process | Many concurrent readers are fine because snapshots are immutable. Use a shared DuckDB service or a query engine for dashboards, and cache hot aggregates. Scheduled `OPTIMIZE` keeps the file count low |
| Iceberg readers | Gold is IcebergCompatV2 but path-based, so no Iceberg metadata is generated | Register the tables in a metastore or catalog, then turn on UniForm (`delta.universalFormat.enabledFormats=iceberg`, which needs the `delta-iceberg` jar). No data is rewritten ([gold-aggregation.md §5](gold-aggregation.md#5-table-layout-liquid-clustering-and-iceberg-compatibility)) |

## 7. Readiness checklist

Before the first production run:

- [ ] Dependencies installed from a lock file; jars baked into the image.
- [ ] Tables and checkpoints on durable object storage with versioning and SSE-KMS.
- [ ] DynamoDB log store configured if any table can have two writers (§4).
- [ ] Exactly one running query per checkpoint; each query supervised and alerting.
- [ ] Workload identity and per-job least-privilege roles; no static keys.
- [ ] TLS to Kafka and PostgreSQL (**code change**); private networking.
- [ ] DLQ access restricted, replay procedure documented, and retention policy set.
- [ ] `OPTIMIZE` and `VACUUM` scheduled, with retention longer than the checkpoint replay window.
- [ ] Deletion Vectors and Liquid Clustering enabled on Silver if update amplification grows.
- [ ] Terraform with remote, locked state per environment; `plan` in CI, reviewed `apply`.
- [ ] Integration tier run against an ephemeral environment before each deploy.