# Changelog

All notable changes to `telemetry-lakehouse` are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project uses
[Semantic Versioning](https://semver.org/).

## [1.0.0] — 2026-12-22

First showcase release: a zero-data-loss streaming telemetry lakehouse that runs on a
**$0 local stack**: Docker Compose, Kafka, RustFS, Delta Lake 3.3, DuckDB, PostgreSQL +
PostGIS, and Terraform against LocalStack.

**Try it:** [docs/demo-walkthrough.md](docs/demo-walkthrough.md) replays the whole
lakehouse from a deterministic seed batch, in copy-paste steps. It runs every tier, then
spatial queries, a DuckDB zero-copy read, a late-reading recompute and idempotent re-runs.

### Architecture

```text
Kafka ─► Bronze (append-only Delta, raw bytes) ─► Silver (MERGE INTO) ─┬─► Gold hourly rollups ─► DuckDB delta_scan
                                                   └─► DLQ (Delta)      └─► PostGIS latest point per device
```

- **Bronze:** Kafka → an append-only Delta table on RustFS, with a strict schema. It
  keeps every record byte-for-byte, malformed JSON and tombstones included.
- **Silver + DLQ:**
  - Silver parses and validates each record, then upserts it with `MERGE INTO` on
    (`device_id`, `event_timestamp`).
  - Silver is stateless (no watermark), so late events of any age reconcile.
  - Every invalid record lands in a DLQ Delta table, with one of 8 failure codes and its
    raw payload.
  - Schema evolution is confined to Silver (`withSchemaEvolution()`).
- **Gold:** hourly rollups by `device_type` × 5-char geohash, recomputed from Silver's
  Change Data Feed for affected windows only, with `MERGE INTO`. The table uses Liquid
  Clustering (`clusterBy`) and IcebergCompatV2, and has no Hive partitions.
- **PostGIS sink:** Silver CDF → the latest point per device as
  `geometry(Point, 4326)`, with a GiST index. Writes are guarded `ON CONFLICT` upserts,
  and DDL comes from versioned, idempotent migrations.
- **Serving:** DuckDB reads Gold zero-copy through its native `delta` extension and
  resolves name-mode column mapping.
- **Infrastructure:** Docker Compose for the local stack. Terraform targets LocalStack
  for the IaC proof, and RustFS holds the pipeline data.

Design: [docs/architecture.md](docs/architecture.md).

### Verified guarantees

The test suite checks each guarantee (fast tiers in CI, the live tier with
`scripts/verify.sh --integration`). Details: [docs/testing.md](docs/testing.md).

- **Zero silent loss:** Silver + DLQ + collapsed duplicates = Bronze.
- **Late data, no duplicates:**
  - an event more than 24 h late is inserted;
  - a stale duplicate never overwrites a newer row;
  - Gold recomputes the late reading's whole hour over all of its Silver rows.
- **Exactly-once and idempotent:**
  - a same-checkpoint re-run adds no Delta commits;
  - a fresh-checkpoint replay changes no table;
  - Gold's MERGE reports 0 updated / 0 inserted / 0 deleted;
  - PostGIS `updated_at` does not move.
- **Clean write history:** `_delta_log` holds only `CREATE TABLE` plus append (Bronze)
  or `MERGE` commits, never `Overwrite`. Static rules ban Python UDFs and
  `repartition(1)`.
- **Contracts:**
  - every schema is pinned (names, order, types, nullability);
  - written tables are checked against both the Spark schema and the `_delta_log` schema.
- **Zero-copy serving:**
  - DuckDB rows, aggregates and scanned files equal Spark's;
  - no object is added or changed, locally and on RustFS.
- **Spatial:**
  - SRID 4326 with no reprojection;
  - `EXPLAIN` shows the GiST index serving `&&` and `ST_DWithin`.

### Added
- `telemetry-bronze`, `telemetry-silver`, `telemetry-gold` and `telemetry-postgis` CLIs
  (`--available-now` for drain-and-exit runs).
- `scripts/verify.sh [--integration]`, `scripts/show_tables.py` and
  `scripts/demo_seed.py`.
- GitHub Actions CI (`.github/workflows/ci.yml`):
  - `docker compose config`;
  - `terraform fmt` / `init` / `validate`;
  - `verify.sh` (pytest fast tiers, ruff, mypy).

  It runs with a read-only token and cached downloads.
- Docs:
  - layer contracts: [Bronze](docs/bronze-ingest.md),
    [Silver/DLQ](docs/silver-reconciliation.md), [Gold](docs/gold-aggregation.md),
    [PostGIS](docs/postgis-sink.md);
  - [testing](docs/testing.md) and the [demo walkthrough](docs/demo-walkthrough.md);
  - [Local → Production](docs/local-to-production.md): deployment, concurrent jobs,
    security, scaling.

### Known limitations
- Single writer per table: the default S3A log store is used, with no multi-writer
  coordination.
- UniForm Iceberg metadata is not generated (Delta 3.3 OSS supports it only for
  metastore tables). Gold is IcebergCompatV2-ready.
- `OPTIMIZE` / `VACUUM` are not scheduled. There is no in-repo supervision or metrics
  export.
- The live integration tier runs locally, not in CI. Python dependencies are not locked.

[1.0.0]: https://github.com/Rachel-Gratis-Data-Lab/telemetry-lakehouse/releases/tag/v1.0.0
