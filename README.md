# Telemetry Lakehouse (`telemetry-lakehouse`)

Zero-data-loss streaming telemetry lakehouse built as Showcase Project #1 in the
`Rachel-Gratis-Data-Lab` portfolio. Designed to run on a **$0 local container stack**
while demonstrating exact-once processing, late-arriving event reconciliation, ACID
transactions, open-format interoperability, and local Infrastructure-as-Code.

## Architecture Overview

- **Ingestion & Backpressure:** Kafka -> PySpark Structured Streaming into Bronze
  (Delta Lake 3.x), guarded by `maxFilesPerTrigger`, RocksDB state management, and
  explicit `withWatermark()` bounds.
- **Reconciliation & Quarantine:** Silver layer using Delta Lake `MERGE INTO` for
  deduplication, schema evolution, and out-of-order reconciliation; malformed or
  contract-failing records route to a Dead-Letter Queue (DLQ) Delta table.
- **Serving & Interoperability:** Gold aggregations with Liquid Clustering (`clusterBy`),
  a lightweight PostgreSQL + PostGIS spatial sink, and zero-copy Iceberg reads via
  DuckDB UniForm.
- **Local Infrastructure-as-Code (IaC):** Modular `/terraform` alongside Docker Compose
  (Kafka, RustFS, LocalStack, PostgreSQL + PostGIS), with two local S3 targets:
  - **LocalStack** (`:4566`, LocalStack Hobby auth token via `.env`) — Terraform/IaC
    validation target only.
  - **RustFS** (`:9000` S3 API, `:9001` console) — local S3-compatible storage for
    Delta Lake tables and file inspection.

## Planned Repository Layout

- `AGENTS.md` — Concise project rules, commands, and non-negotiable invariants (linked from `CLAUDE.md`)
- `terraform/` — Modular LocalStack IaC definitions
- `src/telemetry_lakehouse/` — `bronze/`, `silver/`, `gold/`, `contracts/`
- `tests/` — `pytest` unit, contract, and integration checks
- `docs/architecture.md` — Architecture notes and verification evidence

## Milestones & Roadmap

This project tracks delivery using GitHub Milestones (`M0`–`M2`) leading to a `v1.0.0` showcase release.

| Milestone | Scope | Target | Exit Criteria |
| :--- | :--- | :--- | :--- |
| **M0 — Foundation & IaC Contract** | Docker Compose runtime (Kafka, RustFS, LocalStack, PostgreSQL/PostGIS), Terraform skeleton (`terraform/`), dual-store docs | Dec 18, 2026 | `docker compose config --quiet`, `terraform fmt -check -recursive`, `terraform validate` pass; smoke check verified |
| **M1 — Ingestion & Curation** | Kafka consumer, PySpark Bronze ingestion, Silver cleaning/deduplication (`MERGE INTO`, watermarking), DLQ quarantine | Dec 22, 2026 | End-to-end streaming batch writes Delta tables & routes malformed tuples to DLQ |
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