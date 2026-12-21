"""Silver Change Data Feed -> Gold hourly rollups (MERGE) streaming job.

One streaming query:

    Silver readStream (readChangeFeed, maxFilesPerTrigger)
      -> foreachBatch: affected windows -> recompute from Silver -> Gold MERGE

A new checkpoint starts from the current Silver snapshot (every row arrives
as an ``insert``), so the first run builds every window; later runs only touch
the windows that changed. Like Silver, Gold keeps no streaming state and has no
watermark, so a late reading of any age updates its hour.
"""

from __future__ import annotations

import argparse

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.streaming import StreamingQuery
from pyspark.sql.types import StructType

from telemetry_lakehouse import storage
from telemetry_lakehouse.contracts.schemas import SILVER_SCHEMA, assert_columns_match
from telemetry_lakehouse.gold.config import GoldSettings, silver_cdf_source_options
from telemetry_lakehouse.gold.merge import (
    assert_silver_cdf_enabled,
    ensure_gold_table,
    make_batch_handler,
)
from telemetry_lakehouse.gold.transform import CDF_METADATA_COLUMNS
from telemetry_lakehouse.silver.merge import ensure_silver_table
from telemetry_lakehouse.storage import TableLayout

QUERY_NAME = "gold_telemetry_hourly"


def read_silver_changes(
    spark: SparkSession, table_path: str, options: dict[str, str]
) -> DataFrame:
    """Streaming DataFrame over Silver's Change Data Feed."""
    stream = spark.readStream.format("delta").options(**options).load(table_path)
    missing = [c for c in CDF_METADATA_COLUMNS if c not in stream.columns]
    if missing:
        raise ValueError(f"Silver stream is not a change feed (missing {missing})")
    head = StructType(stream.schema.fields[: len(SILVER_SCHEMA.fields)])
    assert_columns_match(head, SILVER_SCHEMA, what="Silver change stream")
    return stream


def run_gold_pipeline(
    spark: SparkSession,
    settings: GoldSettings,
    *,
    silver_path: str | None = None,
    gold_path: str | None = None,
    checkpoint_path: str | None = None,
    available_now: bool = False,
) -> StreamingQuery:
    """Wire Silver CDF stream -> foreachBatch Gold MERGE and start the query."""
    store = settings.storage
    silver = silver_path or storage.table_path(store, TableLayout.SILVER)
    gold = gold_path or storage.table_path(store, TableLayout.GOLD)
    checkpoint = checkpoint_path or storage.checkpoint_path(store, TableLayout.GOLD)

    # Gold may start before Silver has written anything; creating Silver here is
    # the same idempotent call Silver makes, with the same schema and properties.
    ensure_silver_table(spark, silver)
    assert_silver_cdf_enabled(spark, silver)
    ensure_gold_table(spark, gold)

    changes = read_silver_changes(spark, silver, silver_cdf_source_options(settings))
    writer = (
        changes.writeStream.foreachBatch(make_batch_handler(silver, gold))
        .option("checkpointLocation", checkpoint)
        .queryName(QUERY_NAME)
    )
    if available_now:
        writer = writer.trigger(availableNow=True)
    return writer.start()


def main(argv: list[str] | None = None) -> None:
    """CLI entry point: ``telemetry-gold [--available-now]``."""
    from telemetry_lakehouse.gold.session import build_spark_session

    parser = argparse.ArgumentParser(description="Silver CDF -> Gold hourly rollups (MERGE)")
    parser.add_argument(
        "--available-now",
        action="store_true",
        help="Process all currently available Silver changes, then stop.",
    )
    args = parser.parse_args(argv)

    settings = GoldSettings.from_env()
    spark = build_spark_session(settings)
    query = run_gold_pipeline(spark, settings, available_now=args.available_now)
    query.awaitTermination()


if __name__ == "__main__":
    main()
