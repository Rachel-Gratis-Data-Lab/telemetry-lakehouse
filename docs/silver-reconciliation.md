# Silver Reconciliation & DLQ Quarantine — Bronze → Silver / DLQ

Module: `telemetry_lakehouse.silver` · CLI: `telemetry-silver` · Contracts:
`telemetry_lakehouse.contracts` · Status: M1

Shared storage, configuration and dependencies are described in
[architecture.md](architecture.md) §4–§7.

Silver streams the Bronze Delta table and handles every record:

- It parses and validates `raw_payload`.
- Valid records are upserted into a deduplicated Silver Delta table with `MERGE INTO`.
- Every other record goes to a Dead-Letter Queue (DLQ) Delta table, with a failure code
  and the original payload untouched.

Nothing is dropped silently.

## 1. Pipeline

```text
Bronze Delta ──readStream(maxFilesPerTrigger)──► parse_bronze ──► classify
                                                                    │
                                          foreachBatch(make_batch_handler)
                                     ┌──────────────────────────────┴───────────────┐
                        failure_reason IS NOT NULL                    failure_reason IS NULL
                                     │                                               │
                     to_dlq → dedup_dlq                          to_silver → dedup_latest
                                     │                                               │
           MERGE (insert-only) on Kafka coordinates      MERGE on (device_id, event_timestamp)
                                     ▼                                               ▼
                               DLQ Delta table                              Silver Delta table
```

There is one streaming query with one checkpoint (`TableLayout.SILVER`). Each
micro-batch is persisted once, then split into the two MERGEs.

| Function | Module | Responsibility |
|---|---|---|
| `SilverSettings.from_env()` | `config` | `storage: StorageSettings` plus `SPARK_MASTER` and `SPARK_MAX_FILES_PER_TRIGGER` |
| `build_silver_spark_conf()` | `config` | Shared `delta_s3a_spark_conf()` + UTC session zone + `mapKeyDedupPolicy=LAST_WIN` |
| `bronze_source_options()` | `config` | `maxFilesPerTrigger` ← `SPARK_MAX_FILES_PER_TRIGGER` |
| `read_bronze_stream()` | `pipeline` | Delta `readStream`; asserts the Bronze columns match `BRONZE_SCHEMA` |
| `parse_bronze()` | `transform` | Typed + map parsing, `extra_metrics` |
| `classify()` | `transform` | Sets one `failure_reason` / `failure_stage` per row (NULL = valid) |
| `to_silver()` / `to_dlq()` | `transform` | Projects to `SILVER_SCHEMA` / `DLQ_SCHEMA` (order + types asserted) |
| `dedup_latest()` | `transform` | `row_number()` window: one row per Silver key |
| `merge_silver()` / `merge_dlq()` | `merge` | Delta `MERGE INTO` (see §4) |
| `run_silver_pipeline()` | `pipeline` | Wires the above; every path is overridable (used by tests) |

### Defaults
Default paths come from `TableLayout.BRONZE` (source), `.SILVER` and `.DLQ` (see
[architecture.md §4](architecture.md#storage-layout-and-shared-settings-telemetry_lakehousestorage)).

## 2. Parsing

`raw_payload` is parsed three ways at once, using native expressions only:

1. **Typed core fields:** `from_json(raw_payload, KNOWN_TELEMETRY_SCHEMA)`.
   `event_timestamp` is parsed as a string and then cast to a timestamp, so a bad
   timestamp can be told apart from a missing one.
2. **All top-level keys:** `from_json(raw_payload, map<string,string>)`. A nested
   object value is kept as its JSON text.
3. **All `metrics` keys:** `from_json(top_map["metrics"], map<string,string>)`.

**`extra_metrics`** keeps any field Silver doesn't know about:

- `map_filter` drops the known keys from both maps.
- `transform_keys` adds the `metrics.` prefix to the remaining metric keys.
- `map_concat` merges the two maps.
- `to_json` stores the result, or NULL when the map is empty.

Map values are strings, so the v2 example is stored as:

```json
{"firmware_version":"2.4.1","metrics.precipitation_mm":"0.2"}
```

Other columns:

- `ingested_at` is copied unchanged from Bronze.
- `processed_at` is set by `current_timestamp()` at Silver time.

`spark.sql.mapKeyDedupPolicy=LAST_WIN` stops payloads with duplicate JSON keys from
throwing and killing the stream. The same goes for a top-level key that literally
collides with a prefixed metric key, where the nested value wins.

## 3. Validation and DLQ codes

Each failing record gets **one** primary code: the first rule it breaks, in this order.

| # | `failure_reason` | `failure_stage` | Rule |
|---|---|---|---|
| 1 | `NULL_PAYLOAD` | `silver_parse` | Kafka tombstone (`raw_payload IS NULL`) |
| 2 | `INVALID_JSON` | `silver_parse` | Not a JSON object: malformed, `""`, an array, a scalar or `null` |
| 3 | `MISSING_REQUIRED_FIELD` | `contract_validation` | `schema_version`, `event_id`, `device_id`, `device_type` or `event_timestamp` is absent, null or blank |
| 4 | `INVALID_FIELD_TYPE` | `contract_validation` | A typed field (`battery_pct`, `signal_rssi_dbm`, `metrics` or a known metric) has a value that doesn't fit its type, e.g. `"high"`, `-74.5` for an int, or `metrics: 5` |
| 5 | `INVALID_TIMESTAMP` | `contract_validation` | `event_timestamp` doesn't parse as a timestamp |
| 6 | `FUTURE_EVENT_TIMESTAMP` | `contract_validation` | `event_timestamp > ingested_at + 24h` (a broken device clock) |
| 7 | `INVALID_WGS84_LAT` | `geo_validation` | Latitude is null, absent, NaN, not a number, or outside [-90, 90] |
| 8 | `INVALID_WGS84_LON` | `geo_validation` | Longitude is null, absent, NaN, not a number, or outside [-180, 180] |

- Bounds are inclusive (WGS 84 / EPSG:4326).
- Codes, stages and precedence are defined in `contracts/failures.py`.
- Bounds and the skew limit are defined in `contracts/telemetry.py`.
- A DLQ row keeps `raw_payload` byte-for-byte; a tombstone stays NULL.

**Zero silent loss:** `count(Silver) + count(DLQ) + collapsed duplicates == count(Bronze)`.
Any Bronze row missing from both tables is a duplicate of a Silver key, and Bronze still
holds it.

## 4. Deduplication and MERGE semantics

**Intra-batch:** `dedup_latest` keeps `row_number() = 1` over (`device_id`,
`event_timestamp`), ordered by `ingested_at DESC, kafka_partition DESC, kafka_offset DESC`.
The MERGE source therefore has at most one row per key, so Delta never fails with
"multiple source rows matched".

**Silver MERGE (`merge_silver`):**

```text
ON   t.device_id = s.device_id AND t.event_timestamp = s.event_timestamp
     AND t.event_timestamp BETWEEN <batch min> AND <batch max>     -- literal bounds
WHEN MATCHED AND s.ingested_at > t.ingested_at THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
```

- **Literal bounds for file skipping.** The batch's min and max `event_timestamp` are read
  as epoch microseconds and rebuilt with `timestamp_micros`, avoiding a round trip through
  Python time zones. They go into `ON`, so Delta can skip Parquet files whose stats fall
  outside the window. Any real match shares an `event_timestamp` with a source row, so
  the bounds never hide one.
- **No stale overwrites.** A re-delivered or older copy never replaces a row ingested
  later.
- **Late data of any age** reconciles. An event that arrives days late is inserted if it
  is new, or merged if it is a duplicate.

**DLQ MERGE (`merge_dlq`):** insert-only on (`kafka_topic`, `kafka_partition`,
`kafka_offset`), after deduplicating on those keys inside the batch. A Bronze replay
never duplicates quarantined rows.

**Change Data Feed.** `ensure_silver_table` creates Silver with
`delta.enableChangeDataFeed=true`. Every MERGE therefore also records which rows it
inserted or updated, with pre- and post-images. Gold streams that feed to find the hourly
windows it must recompute (see [gold-aggregation.md](gold-aggregation.md)). The DLQ has
no change feed.

**Idempotent retries.** Each batch makes two Delta commits, and both MERGEs are
idempotent. A batch retried after a crash, or a full replay with a fresh checkpoint,
leaves both tables unchanged. The tests check this.

### Why there is no watermark or RocksDB state at Silver
*Approved design decision (2026-12-20).*

An earlier plan used `withWatermark("event_timestamp", "24 hours")`,
`dropDuplicatesWithinWatermark()` and a RocksDB state store. That design was dropped
because in Spark 3.5 the watermark operator **drops** any row older than the watermark
before `foreachBatch` sees it:

- **Silent data loss.** A *new* event arriving more than 24h late would be discarded,
  which breaks zero data loss.
- **One device affects all.** A single device with a future clock would push the global
  watermark ahead and cause drops for every device.

Silver is therefore stateless. Per-batch window dedup plus `MERGE INTO` covers every case
the watermark would have covered, with nothing to drop and no state to grow. The
`FUTURE_EVENT_TIMESTAMP` rule quarantines bad clocks instead of letting them skew data.
The cost is MERGE work proportional to the data the batch touches, which the
literal-bounds pruning keeps small.

## 5. Schema evolution (Silver only)

`merge_silver` calls `.withSchemaEvolution()`. This is Delta 3.2+'s per-statement form of
`mergeSchema` / `schema.autoMerge`, so it never changes session settings.

- If the source DataFrame gains new nullable columns after the `SILVER_SCHEMA` columns,
  for example a future code-first field, Delta adds them to the table metadata.
- Existing Parquet files are not rewritten, and older rows read NULL in the new columns.
- Session-level `spark.databricks.delta.schema.autoMerge.enabled` stays `false`, so
  Bronze remains strict.

The source must still start with exactly the `SILVER_SCHEMA` columns, in order and with
their types.

## 6. Running

```bash
set -a && source .env && set +a
telemetry-silver                   # continuous micro-batches over Bronze
telemetry-silver --available-now   # drain current Bronze data, then exit
# equivalently: python -m telemetry_lakehouse.silver.pipeline [--available-now]
```

## 7. Operations

- **Deleting the checkpoint replays Bronze from the start.** That is safe because both
  MERGEs are idempotent, but it re-reads everything.
- **Backpressure.** `SPARK_MAX_FILES_PER_TRIGGER` caps how many Bronze files each
  micro-batch reads.
- **Re-running Silver logic.** Bronze holds every record, so a fixed validation rule can
  be applied by replaying with a fresh checkpoint. Records already in the DLQ stay there,
  because the DLQ is insert-only.
- **Silver tables created before M2 have no Change Data Feed.** `createIfNotExists`
  doesn't change an existing table's properties, and `telemetry-gold` refuses to start
  against such a table.
  - Rebuild it: stop `telemetry-silver`, then delete the Silver and DLQ tables and the
    Silver checkpoint.
  - Run `telemetry-silver --available-now`, which replays Bronze.
  - Then reset the Gold checkpoint, as described in
    [gold-aggregation.md §8](gold-aggregation.md#8-operations).

## 8. Known limitations / next steps

- `extra_metrics` values are strings, so numeric typing of unknown fields is not
  preserved.
- No Liquid Clustering at Silver in v1.0.0. Clustering on (`device_id`,
  `event_timestamp`) would make MERGE file skipping sharper at high volume; see
  [local-to-production.md §6](local-to-production.md#6-high-volume-scaling).
- DLQ rows are not reprocessed automatically.
