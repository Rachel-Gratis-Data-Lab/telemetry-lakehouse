# Telemetry Lakehouse (`telemetry-lakehouse`)

Zero-data-loss streaming telemetry lakehouse built as Showcase Project #1 in the
`Rachel-Gratis-Data-Lab` portfolio. Designed to run on a **$0 local container stack**
while demonstrating exact-once processing, late-arriving event reconciliation, ACID
transactions, open-format interoperability, and local Infrastructure-as-Code.

## Architecture Overview

- **Raw Ingestion & Backpressure (Bronze, implemented):** Kafka -> PySpark Structured
  Streaming into an append-only Bronze table (Delta Lake 3.x on RustFS).
  - **Strict envelope schema:** every Kafka record is kept with its payload unchanged in
    `raw_payload`, including malformed JSON and tombstones. Nothing is parsed or dropped,
    and the schema never evolves at Bronze.
  - **Backpressure:** Kafka `maxOffsetsPerTrigger` caps each micro-batch.
  - **Exactly-once:** the Spark checkpoint plus Delta's transactional streaming sink.
- **Reconciliation & Quarantine (Silver, planned):**
  - Parses `raw_payload` and validates the contract, including WGS 84 coordinates.
  - Uses `withWatermark()` bounds with a RocksDB state store for late and out-of-order
    events.
  - Delta Lake `MERGE INTO` handles deduplication. Schema evolution (`mergeSchema`) is
    allowed only during Silver promotion.
  - Malformed, contract-failing and tombstone records go to a Dead-Letter Queue (DLQ)
    Delta table.
- **Serving & Interoperability:** Gold aggregations with Liquid Clustering (`clusterBy`),
  a lightweight PostgreSQL + PostGIS spatial sink, and zero-copy Iceberg reads via
  DuckDB UniForm.
- **Local Infrastructure-as-Code (IaC):** Modular `/terraform` alongside Docker Compose
  (Kafka, RustFS, LocalStack, PostgreSQL + PostGIS), with two local S3 targets:
  - **LocalStack** (`:4566`, LocalStack Hobby auth token via `.env`) — Terraform/IaC
    validation target only.
  - **RustFS** (`:9000` S3 API, `:9001` console) — local S3-compatible storage for
    Delta Lake tables and file inspection; the bucket is created idempotently by the
    one-shot `rustfs-bucket-init` Compose service.

Full details: [docs/architecture.md](docs/architecture.md).

## Verification (`scripts/verify.sh`)

Prerequisites: Python ≥ 3.11, **JDK 17** (required by PySpark), Docker (for
`--integration` only).

```bash
uv venv && uv pip install -e '.[dev]'
cp .env.example .env                      # needed for --integration

scripts/verify.sh                         # fast, container-free: pytest + ruff + mypy
scripts/verify.sh --integration           # + live Kafka/RustFS end-to-end tests
scripts/verify.sh --help
```

- **Default:** runs unit tests and local Delta streaming smoke tests (in `tmp_path`),
  then `ruff check` and `mypy`. Needs no containers.
- **`--integration`:**
  1. Runs the default checks first.
  2. Starts `kafka` + `rustfs` with `docker compose up -d --wait`.
  3. Runs the idempotent `rustfs-bucket-init`.
  4. Exports `.env` and runs `pytest -m integration`.

  The containers are left running; stop them with `docker compose stop kafka rustfs`.
- The first Spark run downloads the Delta/Kafka/S3A jars from Maven Central into `~/.ivy2`.

Details: [docs/testing.md](docs/testing.md) · Bronze ingest: [docs/bronze-ingest.md](docs/bronze-ingest.md)

## Repository Layout

- `AGENTS.md` — Concise project rules, commands, and non-negotiable invariants (linked from `CLAUDE.md`)
- `docker-compose.yml` — Local stack: Kafka, RustFS (+ `rustfs-init`, `rustfs-bucket-init`), LocalStack, PostgreSQL + PostGIS
- `terraform/` — Modular LocalStack IaC definitions
- `src/telemetry_lakehouse/`
  - `bronze/` — Kafka → Bronze Delta raw ingest (`schema.py`, `config.py`, `session.py`,
    `ingest.py`); CLI `telemetry-bronze [--available-now]`
  - `silver/`, `gold/`, `contracts/` — planned
- `tests/`
  - `unit/` — fast, container-free config, transform, and local Delta streaming smoke tests
  - `integration/` — live Kafka + RustFS end-to-end tests (`pytest -m integration`)
- `scripts/verify.sh` — Fast checks by default; `--integration` adds live-stack tests
- `docs/`
  - `architecture.md` — Architecture, storage topology, configuration, and dependencies
  - `bronze-ingest.md` — Bronze contract, delivery semantics, running, and operations
  - `testing.md` — Test tiers, markers, isolation/cleanup, and troubleshooting

## Milestones & Roadmap

This project tracks delivery using GitHub Milestones (`M0`–`M2`) leading to a `v1.0.0` showcase release.

| Milestone | Scope | Target | Exit Criteria |
| :--- | :--- | :--- | :--- |
| ✅ **M0 — Foundation & IaC Contract** | Docker Compose runtime (Kafka, RustFS, LocalStack, PostgreSQL/PostGIS), Terraform skeleton (`terraform/`), dual-store docs | Dec 18, 2026<br>✅ Done (Dec 19, 2026) | `docker compose config --quiet`, `terraform fmt -check -recursive`, `terraform validate` pass; smoke check verified |
| 🔄 **M1 — Ingestion & Curation** | Kafka consumer, PySpark Bronze ingestion, Silver cleaning/deduplication (`MERGE INTO`, watermarking), DLQ quarantine | Dec 22, 2026<br>🔄 in progress | End-to-end streaming batch writes Delta tables & routes malformed tuples to DLQ |
| **M2 — Serving & Verification** | Gold aggregations, PostGIS spatial sink, `pytest` schema/contract tests, DuckDB UniForm read check | Dec 23, 2026 | Contract suite green; zero-copy DuckDB reads and spatial queries verified |
| **v1.0.0 — Tagged Release** | Release polish, CI/CD checks, reproducible runbook, tagged GitHub Release | Mid-Jan 2027 | Tagged `v1.0.0` with clean local reproduction steps |

### GitHub Milestone Issues

* **M0:** `chore(iac): verify compose smoke boot and finalize LocalStack Terraform baseline`
* **M1:** `feat(pipeline): implement Kafka consumer, Bronze/Silver Delta MERGE, and DLQ`
* **M2:** `feat(serving): add Gold aggregations, PostGIS sink, contract tests, and UniForm check`
* **Release:** `chore(release): prepare v1.0.0 showcase runbook and CI checks`

## Final Verification Targets (`v1.0.0` Showcase Release)

- Late-arriving event reconciliation (>2 hours past event time) without duplicates
- Concurrent streaming write safety (`_delta_log` isolation checks)
- Zero-copy DuckDB reads against Delta UniForm Iceberg metadata
- `terraform validate` / `terraform plan` against LocalStack + PostGIS spatial index check