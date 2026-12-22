# Telemetry Lakehouse (`telemetry-lakehouse`)

[![CI](https://github.com/Rachel-Gratis-Data-Lab/telemetry-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/Rachel-Gratis-Data-Lab/telemetry-lakehouse/actions/workflows/ci.yml)

Zero-data-loss streaming telemetry lakehouse built as Showcase Project #1 in the
`Rachel-Gratis-Data-Lab` portfolio. Designed to run on a **$0 local container stack**
while demonstrating exact-once processing, late-arriving event reconciliation, ACID
transactions, open-format interoperability, and local Infrastructure-as-Code.

## Architecture Overview

- **Bronze (implemented):** Kafka → append-only Delta table on RustFS.
  - Every record lands byte-for-byte, including malformed JSON and tombstones.
  - Exactly-once delivery comes from the checkpoint plus Delta's transactional sink.
  - → [docs/bronze-ingest.md](docs/bronze-ingest.md)
- **Silver + DLQ (implemented):** Bronze Delta → validated, deduplicated Silver Delta via
  `MERGE INTO`.
  - Late events of any age reconcile without duplicates or stale overwrites.
  - Every invalid record lands in a DLQ Delta table with a failure code and its raw
    payload.
  - Silver is deliberately stateless (no watermark), so late data is never dropped.
  - → [docs/silver-reconciliation.md](docs/silver-reconciliation.md)
- **Gold (implemented):** Silver Change Data Feed → hourly rollups by `device_type` ×
  5-char `geohash_prefix`, written with `MERGE INTO`.
  - Each batch recomputes only the windows it touched, over all Silver rows in them, so a
    late reading updates its hour without shrinking it.
  - Liquid Clustering (`clusterBy("device_type", "geohash_prefix")`), no Hive
    partitions, and an Iceberg-compatible layout (IcebergCompatV2).
  - → [docs/gold-aggregation.md](docs/gold-aggregation.md)
- **PostGIS spatial sink (implemented):** Silver Change Data Feed → latest point per
  device in PostgreSQL `telemetry_gold_spatial`.
  - `geometry(Point, 4326)` with a GiST index, kept in WGS 84 with no reprojection.
  - Guarded `ON CONFLICT (device_id)` upserts: replays write nothing, and stale readings
    never overwrite newer ones.
  - → [docs/postgis-sink.md](docs/postgis-sink.md)
- **Serving (implemented):** DuckDB reads Gold zero-copy with its `delta` extension
  (`delta_scan`).
  - It reads `_delta_log` and the Parquet files in place, and resolves name-mode column
    mapping.
  - Rows and aggregates match Spark exactly, locally and on RustFS.
  - It reads Delta natively, because UniForm Iceberg metadata needs a metastore in Delta
    3.3 OSS and Gold is path-based.
  - → [docs/gold-aggregation.md §6](docs/gold-aggregation.md#6-serving-zero-copy-duckdb-reads)
- **Local stack:** Docker Compose (Kafka, RustFS, LocalStack, PostgreSQL + PostGIS) plus
  `terraform/`.
  - RustFS stores the Delta tables.
  - LocalStack is only the Terraform validation target.

Full details: [docs/architecture.md](docs/architecture.md). Moving beyond the local
stack (deployment, concurrent jobs, security, scaling):
[docs/local-to-production.md](docs/local-to-production.md). Release notes:
[CHANGELOG.md](CHANGELOG.md).

## Verified Guarantees (`v1.0.0`)

Each item is checked by the test suite ([docs/testing.md](docs/testing.md)) and shown live
in the [demo walkthrough](docs/demo-walkthrough.md).

- **Late-arriving events reconcile without duplicates.** Silver inserts a new event more
  than 24 h late, and a stale duplicate never overwrites a newer row. Gold recomputes the
  late reading's whole hour (count 3 → 4).
- **Zero silent loss.** Silver + DLQ + collapsed duplicates = Bronze. Every DLQ row has
  one failure code and its byte-identical raw payload.
- **Exactly-once, idempotent re-runs.** A same-checkpoint re-run adds no Delta commits.
  A fresh-checkpoint replay leaves Silver, DLQ, Gold (0 updated / 0 inserted / 0 deleted)
  and PostGIS (`updated_at` unchanged) as they were.
- **Safe write history.** `_delta_log` checks show only `CREATE TABLE` plus append
  (Bronze) or `MERGE` (Silver, DLQ, Gold) commits, never `Overwrite`. Each table has
  exactly one writer query and checkpoint. Gold and PostGIS are independent concurrent
  consumers of Silver's Change Data Feed. Multi-writer setups:
  [local-to-production.md §4](docs/local-to-production.md#4-concurrent-consumers-and-jobs).
- **Gold layout.** Liquid Clustering on (`device_type`, `geohash_prefix`), no partition
  columns, IcebergCompatV2 with name column mapping.
- **Zero-copy DuckDB reads** of Gold through the native `delta` extension:
  - name-mode column mapping is resolved;
  - rows and aggregates equal Spark's exactly;
  - no object is added or changed.

  UniForm Iceberg metadata is not generated for OSS path-based Delta 3.3 tables; see
  [gold-aggregation.md §5](docs/gold-aggregation.md#5-table-layout-liquid-clustering-and-iceberg-compatibility).
- **PostGIS spatial sink:**
  - `geometry(Point, 4326)` with no reprojection;
  - `EXPLAIN` shows the GiST index serving `&&` and `ST_DWithin`;
  - guarded upserts ignore stale readings.
- **IaC and stack config:** `terraform fmt -check`, `terraform validate` (LocalStack
  provider) and `docker compose config` pass in CI on every PR.

## Demo walkthrough

[docs/demo-walkthrough.md](docs/demo-walkthrough.md) is a copy-paste runbook that replays
the whole lakehouse on the local stack with a deterministic batch from
`scripts/demo_seed.py`.

- **Phase `initial`:** v1/v2 readings around Buzzards Bay / Bourne, Woods Hole and
  Wareham, out-of-area decoys, and one record per DLQ case.
- **Phase `late`:** a late reading and a duplicate, sent after the first pass.

It walks through:

- every tier with `scripts/show_tables.py`;
- PostGIS `&&` / `ST_DWithin` spatial queries;
- a DuckDB zero-copy `delta_scan` of Gold;
- Gold recomputing an hour when a late reading arrives;
- re-runs of Gold and PostGIS that change nothing.

```bash
.venv/bin/python scripts/demo_seed.py --phase initial --dry-run   # preview the batch, no Kafka
```

## Verification (`scripts/verify.sh`)

Prerequisites: Python ≥ 3.11, **JDK 17** (required by PySpark), Docker (for
`--integration` only). The first run needs network access, to download Spark's Maven jars
and DuckDB's `delta` extension.

```bash
uv venv && uv pip install -e '.[dev]'
cp .env.example .env                      # needed for --integration

scripts/verify.sh                         # fast, container-free: pytest (incl. contracts + local DuckDB reads) + ruff + mypy
scripts/verify.sh --integration           # + live Kafka/RustFS/PostGIS end-to-end tests (incl. DuckDB on RustFS)
scripts/verify.sh --help
```

Run the pipeline locally:

```bash
set -a && source .env && set +a
docker compose up -d --wait kafka rustfs postgres && docker compose run --rm rustfs-bucket-init
telemetry-bronze --available-now   # Kafka → Bronze
telemetry-silver --available-now   # Bronze → Silver + DLQ
telemetry-gold --available-now     # Silver change feed → Gold hourly rollups
telemetry-postgis --available-now  # Silver change feed → PostGIS latest point per device
scripts/show_tables.py             # row counts + rows of bronze, silver, dlq, gold, postgis (--help for options)
```

Test tiers, isolation and troubleshooting: [docs/testing.md](docs/testing.md).

### Continuous Integration

[`.github/workflows/ci.yml`](.github/workflows/ci.yml) runs on every pull request and on
pushes to `main`. It has a read-only token and cancels runs that a newer push replaces.

- **Static / IaC:** `docker compose config --quiet`, `terraform fmt -check -recursive`,
  `terraform init -backend=false` + `validate`.
- **Python & Spark:** Python 3.12, JDK 17 and `.[dev]` via uv, then `scripts/verify.sh`
  (pytest fast tiers, ruff, mypy). The uv, Ivy, DuckDB-extension and Terraform-provider
  caches keep reruns fast.

The live integration suite (`--integration`) stays local. That keeps CI fast and free,
and no LocalStack token secret is needed. Details:
[docs/testing.md](docs/testing.md#continuous-integration-githubworkflowsciyml).

## Repository Layout

- `AGENTS.md` — Concise project rules, commands, and non-negotiable invariants (linked from `CLAUDE.md`)
- `CHANGELOG.md` — Release notes (v1.0.0)
- `docker-compose.yml` — Local stack: Kafka, RustFS (+ `rustfs-init`, `rustfs-bucket-init`), LocalStack, PostgreSQL + PostGIS
- `terraform/` — Modular LocalStack IaC definitions
- `src/telemetry_lakehouse/`:
  - `storage.py`: shared RustFS/S3A settings, Delta conf and table layout;
  - `contracts/`: schemas, DLQ failure codes, payload models;
  - `bronze/`, `silver/`, `gold/`: one package per layer; `gold/postgis/` is the
    PostGIS spatial sink.

  File-level layout: [docs/architecture.md §6](docs/architecture.md#6-code-layout).
- `tests/`: `unit/` (container-free) and `integration/` (live Kafka + RustFS + PostGIS).
- `scripts/verify.sh`: fast checks by default; `--integration` adds the live-stack tests.
- `scripts/show_tables.py`: row counts and rows of every tier (Delta in RustFS + PostGIS).
- `scripts/demo_seed.py`: deterministic two-phase demo batch for Kafka
  ([docs/demo-walkthrough.md](docs/demo-walkthrough.md)).
- `.github/workflows/ci.yml`: GitHub Actions; static/IaC checks + `scripts/verify.sh` on
  PRs and on pushes to `main`.
- `docs/`:
  - `architecture.md`: data flow, design decisions, storage, configuration, dependencies;
  - `bronze-ingest.md`, `silver-reconciliation.md`, `gold-aggregation.md`,
    `postgis-sink.md`: layer contracts and operations;
  - `testing.md`: test tiers and troubleshooting;
  - `demo-walkthrough.md`: end-to-end demo runbook (seed → every tier → idempotent
    re-runs → teardown);
  - `local-to-production.md`: production deployment, concurrent consumers/jobs,
    security, high-volume scaling.

## Milestones & Roadmap

Delivery was tracked with GitHub Milestones (`M0`–`M2`), leading to the `v1.0.0` showcase
release. All four are complete; see [CHANGELOG.md](CHANGELOG.md).

| Milestone | Scope | Target | Exit Criteria |
| :--- | :--- | :--- | :--- |
| ✅ **M0 — Foundation & IaC Contract** | Docker Compose runtime (Kafka, RustFS, LocalStack, PostgreSQL/PostGIS), Terraform skeleton (`terraform/`), dual-store docs | Dec 18, 2026<br>✅ Done (Dec 19, 2026) | `docker compose config --quiet`, `terraform fmt -check -recursive`, `terraform validate` pass; smoke check verified |
| ✅ **M1 — Ingestion & Curation** | Kafka consumer, PySpark Bronze ingestion, Silver cleaning/deduplication (`MERGE INTO`), DLQ quarantine | Dec 22, 2026<br>✅ Done (Dec 20, 2026) | End-to-end streaming batch writes Delta tables & routes malformed tuples to DLQ |
| ✅ **M2 — Serving & Verification** | Gold aggregations, PostGIS spatial sink, `pytest` schema/contract tests, DuckDB zero-copy read check (native `delta` extension) | Dec 23, 2026<br>✅ Done (Dec 21, 2026) | Contract suite green; zero-copy DuckDB reads and spatial queries verified |
| ✅ **v1.0.0 — Tagged Release** | Release polish, CI checks, reproducible demo runbook, Local → Production guide, tagged GitHub Release | Mid-Jan 2027<br>✅ Done (Dec 22, 2026) | Tagged `v1.0.0` with clean local reproduction steps ([demo-walkthrough.md](docs/demo-walkthrough.md)) |

## Development Notes

Built using an AI-assisted workflow.  Gemini was used for conceptualizing the showcase, carrying out research, and managing project context and implementation plans. Claude Code in Grok Build (Cursor) was used for scaffolding and test implementation, governed by this repository's AGENTS.md invariants and manual review. All architectural decisions, verification gates, git operations, and end-to-end runs were directed and verified directly by a human. 🤖
