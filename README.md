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
- **Local Infrastructure-as-Code (IaC):** Modular `/terraform` validated locally against LocalStack alongside
  Docker Compose (Kafka, MinIO S3 mock, PostgreSQL + PostGIS, LocalStack).

## Planned Repository Layout

- `CLAUDE.md` — Concise project rules, commands, and non-negotiable invariants
- `.claude/rules/` — Path-scoped rules (e.g., PySpark/Delta, Terraform/LocalStack)
- `terraform/` — Modular LocalStack IaC definitions
- `src/telemetry_lakehouse/` — `bronze/`, `silver/`, `gold/`, `contracts/`
- `tests/` — `pytest` unit, contract, and integration checks
- `docs/architecture.md` — Architecture notes and verification evidence

## Verification Targets (Milestone `v1.0.0`)

- Late-arriving event reconciliation (>2 hours past event time) without duplicates
- Concurrent streaming write safety (`_delta_log` isolation checks)
- Zero-copy DuckDB reads against Delta UniForm Iceberg metadata
- `terraform validate` / `terraform plan` against LocalStack + PostGIS spatial index check