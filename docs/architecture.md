# Architecture Overview — `telemetry-lakehouse`

## 1. Objective
Showcase Project #1 implements a zero-data-loss streaming telemetry lakehouse on a
**$0 local container stack**, demonstrating exact-once processing, late-arriving event
reconciliation, ACID transaction guarantees, open-format interoperability, and local
Infrastructure-as-Code.

## 2. Data Flow (Medallion Architecture)

```text
[Kafka Topic: telemetry.raw]
            │
            ▼
  Bronze Ingestion (PySpark Structured Streaming)
  - Strict input schema; WGS 84 (EPSG:4326) coordinate validation
  - Backpressure guards: maxFilesPerTrigger, RocksDB state store, withWatermark()
  - Writes Delta Lake 3.x tables on RustFS (local S3-compatible store)
            │
            ├──► [Invalid / Non-Conforming Records] ──► Dead Letter Queue (DLQ) Delta Table
            ▼
  Silver Reconciliation (Delta Lake MERGE INTO)
  - Idempotent upsert/deduplication & out-of-order reconciliation
  - Controlled schema evolution (mergeSchema) isolated to Silver promotion
            │
            ▼
  Gold Serving & Interoperability
  - Liquid Clustering (clusterBy) for high-cardinality layouts
  - Delta UniForm (Iceberg metadata) for zero-copy DuckDB reads
  - Lightweight PostgreSQL + PostGIS spatial Gold sink
```

## 3. Local Infrastructure & Storage Topology

All services run via `docker-compose.yml`; credentials come from `.env` (see `.env.example`).

| Service | Port(s) | Role |
|---|---|---|
| Kafka (KRaft) | 9092 | Streaming broker (`telemetry.raw`, `telemetry.dlq`) |
| RustFS | 9000 (S3), 9001 (console) | Local S3-compatible storage for Delta Lake tables; file inspection |
| LocalStack | 4566 | Terraform/IaC validation target (S3 only); LocalStack Hobby auth token |
| PostgreSQL + PostGIS | 5432 | Spatial Gold sink |

**LocalStack vs RustFS:** `terraform/` targets LocalStack only, to prove the IaC.
Pipeline data lives in RustFS, which Terraform does not manage. The bucket name
`telemetry-lakehouse` exists in both: created by Terraform in LocalStack, and used
for Delta tables in RustFS.