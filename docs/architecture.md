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
  - Writes Delta Lake 3.x tables on MinIO (local S3 mock)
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