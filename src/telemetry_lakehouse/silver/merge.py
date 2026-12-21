"""Delta ``MERGE INTO`` writers for Silver and the DLQ, plus the micro-batch handler.

Silver is stateless across micro-batches (no watermark, no state store):
- ``dedup_latest`` leaves at most one source row per (device_id, event_timestamp);
- ``MERGE INTO`` reconciles against everything already in Silver, so late
  arrivals of any age, duplicates and checkpoint replays never create a
  second row, and an older ingestion never overwrites a newer one.

Both MERGEs are idempotent, so a retried micro-batch is safe.
"""

from __future__ import annotations

from collections.abc import Callable

from delta.tables import DeltaTable
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType

from telemetry_lakehouse.contracts.schemas import (
    DLQ_KEY,
    DLQ_SCHEMA,
    SILVER_KEY,
    SILVER_SCHEMA,
    assert_columns_match,
)
from telemetry_lakehouse.silver.transform import (
    dedup_dlq,
    dedup_latest,
    is_valid,
    to_dlq,
    to_silver,
)

TARGET = "t"
SOURCE = "s"

BatchHandler = Callable[[DataFrame, int], None]


def ensure_silver_table(spark: SparkSession, table_path: str) -> None:
    """Create the Silver Delta table with the explicit schema if it is absent.

    Change Data Feed is on so Gold can stream exactly which rows each MERGE
    inserted or updated. An existing table keeps its properties (see
    docs/silver-reconciliation.md §7 for rebuilding one created without CDF).
    """
    (
        DeltaTable.createIfNotExists(spark)
        .location(table_path)
        .addColumns(SILVER_SCHEMA)
        .property("delta.enableChangeDataFeed", "true")
        .execute()
    )


def ensure_dlq_table(spark: SparkSession, table_path: str) -> None:
    """Create the DLQ Delta table with the explicit schema if it is absent."""
    DeltaTable.createIfNotExists(spark).location(table_path).addColumns(DLQ_SCHEMA).execute()


def _keys_equal(keys: tuple[str, ...]) -> Column:
    condition = F.lit(True)
    for key in keys:
        condition = condition & (F.col(f"{TARGET}.{key}") == F.col(f"{SOURCE}.{key}"))
    return condition


def merge_silver(source: DataFrame, table_path: str) -> None:
    """Upsert a deduplicated batch into Silver on (device_id, event_timestamp).

    - The ``ON`` condition also carries the batch's literal event_timestamp
      bounds, so Delta can skip files whose stats fall outside them. Any true
      match shares an event_timestamp with a source row, so this never hides one.
    - On match, update only when the source was ingested strictly later.
    - ``withSchemaEvolution()`` lets new nullable source columns be added to the
      table for this statement only; session auto-merge stays off.

    ``source`` must start with the ``SILVER_SCHEMA`` columns; extra trailing
    columns are allowed (schema evolution).
    """
    head = StructType(source.schema.fields[: len(SILVER_SCHEMA.fields)])
    assert_columns_match(head, SILVER_SCHEMA, what="Silver MERGE source")

    # Bounds travel as epoch microseconds: no Python-timezone/DST round trip.
    bounds = source.agg(
        F.unix_micros(F.min("event_timestamp")).alias("lo"),
        F.unix_micros(F.max("event_timestamp")).alias("hi"),
    ).first()
    if bounds is None or bounds["lo"] is None:
        return  # empty batch: no commit
    low = F.timestamp_micros(F.lit(bounds["lo"]))
    high = F.timestamp_micros(F.lit(bounds["hi"]))

    condition = _keys_equal(SILVER_KEY) & F.col(f"{TARGET}.event_timestamp").between(low, high)
    (
        DeltaTable.forPath(source.sparkSession, table_path)
        .alias(TARGET)
        .merge(source.alias(SOURCE), condition)
        .withSchemaEvolution()
        .whenMatchedUpdateAll(
            condition=F.col(f"{SOURCE}.ingested_at") > F.col(f"{TARGET}.ingested_at")
        )
        .whenNotMatchedInsertAll()
        .execute()
    )


def merge_dlq(source: DataFrame, table_path: str) -> None:
    """Insert-only MERGE into the DLQ on Kafka coordinates (replay-safe)."""
    assert_columns_match(source.schema, DLQ_SCHEMA, what="DLQ MERGE source")
    if source.isEmpty():
        return
    (
        DeltaTable.forPath(source.sparkSession, table_path)
        .alias(TARGET)
        .merge(source.alias(SOURCE), _keys_equal(DLQ_KEY))
        .whenNotMatchedInsertAll()
        .execute()
    )


def make_batch_handler(silver_path: str, dlq_path: str) -> BatchHandler:
    """``foreachBatch`` handler: split a classified batch into DLQ + Silver MERGEs."""

    def _handle(batch_df: DataFrame, batch_id: int) -> None:
        batch = batch_df.persist()
        try:
            merge_dlq(dedup_dlq(to_dlq(batch.filter(~is_valid()))), dlq_path)
            merge_silver(dedup_latest(to_silver(batch.filter(is_valid()))), silver_path)
        finally:
            batch.unpersist()

    return _handle
