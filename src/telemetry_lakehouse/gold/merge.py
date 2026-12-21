"""Gold Delta table, ``MERGE INTO`` writer and the micro-batch handler.

Each micro-batch of Silver's Change Data Feed names the Gold windows it
touched. Those windows, and only those, are recomputed from the current Silver
snapshot and merged on ``GOLD_KEY``:

- a new window is inserted;
- a window whose metrics changed is updated (``updated_at`` advances);
- a window whose metrics are unchanged is left alone (idempotent replays);
- a window left with no Silver rows is deleted.
"""

from __future__ import annotations

from collections.abc import Callable
from functools import reduce

from delta.tables import DeltaTable
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from telemetry_lakehouse.contracts.gold import (
    GOLD_CLUSTER_BY,
    GOLD_METRIC_COLUMNS,
    GOLD_TABLE_PROPERTIES,
)
from telemetry_lakehouse.contracts.schemas import (
    GOLD_KEY,
    GOLD_SCHEMA,
    assert_columns_match,
)
from telemetry_lakehouse.gold.transform import affected_windows, recompute_affected

TARGET = "t"
SOURCE = "s"
CDF_PROPERTY = "delta.enableChangeDataFeed"

BatchHandler = Callable[[DataFrame, int], None]


class SilverChangeFeedDisabledError(RuntimeError):
    """The Silver table cannot feed Gold because Change Data Feed is off."""


def ensure_gold_table(spark: SparkSession, table_path: str) -> None:
    """Create the Gold table if absent: explicit schema, Liquid Clustering, Iceberg compat."""
    builder = (
        DeltaTable.createIfNotExists(spark)
        .location(table_path)
        .addColumns(GOLD_SCHEMA)
        .clusterBy(*GOLD_CLUSTER_BY)
    )
    for key, value in GOLD_TABLE_PROPERTIES.items():
        builder = builder.property(key, value)
    builder.execute()


def assert_silver_cdf_enabled(spark: SparkSession, silver_path: str) -> None:
    """Fail fast unless the Silver table records a Change Data Feed."""
    detail = DeltaTable.forPath(spark, silver_path).detail().first()
    properties: dict[str, str] = dict(detail["properties"]) if detail is not None else {}
    if properties.get(CDF_PROPERTY, "").lower() != "true":
        raise SilverChangeFeedDisabledError(
            f"Silver table {silver_path} has {CDF_PROPERTY} off, so Gold cannot track "
            "changes. Rebuild Silver: stop telemetry-silver, delete the Silver and DLQ "
            "tables and the Silver checkpoint, then rerun telemetry-silver to replay "
            "Bronze (both MERGEs are idempotent). See docs/gold-aggregation.md."
        )


def _t(name: str) -> Column:
    return F.col(f"{TARGET}.{name}")


def _s(name: str) -> Column:
    return F.col(f"{SOURCE}.{name}")


def _keys_equal() -> Column:
    return reduce(lambda acc, key: acc & (_t(key) == _s(key)), GOLD_KEY, F.lit(True))


def _metrics_changed() -> Column:
    return reduce(
        lambda acc, name: acc | ~_t(name).eqNullSafe(_s(name)), GOLD_METRIC_COLUMNS, F.lit(False)
    )


def merge_gold(source: DataFrame, table_path: str) -> None:
    """MERGE recomputed windows into Gold on ``GOLD_KEY``.

    ``source`` has ``GOLD_SCHEMA`` columns and at most one row per key; a row
    with a NULL ``event_count`` marks a window that has no Silver rows left.
    The ``ON`` condition carries the batch's literal ``window_start`` bounds so
    Delta can skip files outside them.
    """
    assert_columns_match(source.schema, GOLD_SCHEMA, what="Gold MERGE source")
    bounds = source.agg(
        F.unix_micros(F.min("window_start")).alias("lo"),
        F.unix_micros(F.max("window_start")).alias("hi"),
    ).first()
    if bounds is None or bounds["lo"] is None:
        return  # empty batch: no commit
    low = F.timestamp_micros(F.lit(bounds["lo"]))
    high = F.timestamp_micros(F.lit(bounds["hi"]))

    emptied = _s("event_count").isNull()
    condition = _keys_equal() & _t("window_start").between(low, high)
    (
        DeltaTable.forPath(source.sparkSession, table_path)
        .alias(TARGET)
        .merge(source.alias(SOURCE), condition)
        .whenMatchedDelete(condition=emptied)
        .whenMatchedUpdateAll(condition=_metrics_changed())
        .whenNotMatchedInsertAll(condition=~emptied)
        .execute()
    )


def make_batch_handler(silver_path: str, gold_path: str) -> BatchHandler:
    """``foreachBatch`` handler: recompute the windows a Silver CDF batch touched."""

    def _handle(batch_df: DataFrame, batch_id: int) -> None:
        affected = affected_windows(batch_df).persist()
        try:
            if affected.isEmpty():
                return
            # The current Silver snapshot: if Silver moved on since this CDF batch,
            # a later batch recomputes the same windows again and Gold converges.
            silver = batch_df.sparkSession.read.format("delta").load(silver_path)
            merge_gold(recompute_affected(silver, affected), gold_path)
        finally:
            affected.unpersist()

    return _handle
