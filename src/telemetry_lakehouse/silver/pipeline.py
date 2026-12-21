"""Bronze Delta -> Silver Delta (MERGE) + DLQ Delta streaming promotion.

One streaming query:

    Bronze readStream (maxFilesPerTrigger)
      -> parse_bronze -> classify                       (stateless, per row)
      -> foreachBatch: DLQ insert-only MERGE
                       dedup_latest -> Silver MERGE     (per micro-batch)

There is deliberately no ``withWatermark()`` / ``dropDuplicatesWithinWatermark()``
and no RocksDB state store: a watermark would silently drop new events that
arrive more than the delay late, and one device with a future clock could push
it ahead for every device. ``MERGE INTO`` already reconciles duplicates of any age.
"""

from __future__ import annotations

import argparse

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.streaming import StreamingQuery

from telemetry_lakehouse import storage
from telemetry_lakehouse.contracts.schemas import BRONZE_SCHEMA, assert_columns_match
from telemetry_lakehouse.silver.config import (
    SILVER_SQL_CONF,
    SilverSettings,
    bronze_source_options,
)
from telemetry_lakehouse.silver.merge import (
    ensure_dlq_table,
    ensure_silver_table,
    make_batch_handler,
)
from telemetry_lakehouse.silver.transform import classify, parse_bronze
from telemetry_lakehouse.storage import TableLayout

QUERY_NAME = "silver_telemetry"


def apply_silver_sql_conf(spark: SparkSession) -> None:
    """Apply the runtime SQL conf the Silver job relies on (e.g. LAST_WIN map keys)."""
    for key, value in SILVER_SQL_CONF.items():
        spark.conf.set(key, value)


def read_bronze_stream(spark: SparkSession, table_path: str, options: dict[str, str]) -> DataFrame:
    """Streaming DataFrame over the Bronze Delta table."""
    stream = spark.readStream.format("delta").options(**options).load(table_path)
    assert_columns_match(stream.schema, BRONZE_SCHEMA, what="Bronze stream")
    return stream


def run_silver_pipeline(
    spark: SparkSession,
    settings: SilverSettings,
    *,
    bronze_path: str | None = None,
    silver_path: str | None = None,
    dlq_path: str | None = None,
    checkpoint_path: str | None = None,
    available_now: bool = False,
) -> StreamingQuery:
    """Wire Bronze stream -> parse/classify -> foreachBatch MERGEs and start the query."""
    store = settings.storage
    source = bronze_path or storage.table_path(store, TableLayout.BRONZE)
    silver = silver_path or storage.table_path(store, TableLayout.SILVER)
    dlq = dlq_path or storage.table_path(store, TableLayout.DLQ)
    checkpoint = checkpoint_path or storage.checkpoint_path(store, TableLayout.SILVER)

    apply_silver_sql_conf(spark)
    ensure_silver_table(spark, silver)
    ensure_dlq_table(spark, dlq)

    classified = classify(
        parse_bronze(read_bronze_stream(spark, source, bronze_source_options(settings)))
    )
    writer = (
        classified.writeStream.foreachBatch(make_batch_handler(silver, dlq))
        .option("checkpointLocation", checkpoint)
        .queryName(QUERY_NAME)
    )
    if available_now:
        writer = writer.trigger(availableNow=True)
    return writer.start()


def main(argv: list[str] | None = None) -> None:
    """CLI entry point: ``telemetry-silver [--available-now]``."""
    from telemetry_lakehouse.silver.session import build_spark_session

    parser = argparse.ArgumentParser(description="Bronze -> Silver Delta MERGE + DLQ")
    parser.add_argument(
        "--available-now",
        action="store_true",
        help="Process all currently available Bronze data, then stop.",
    )
    args = parser.parse_args(argv)

    settings = SilverSettings.from_env()
    spark = build_spark_session(settings)
    query = run_silver_pipeline(spark, settings, available_now=args.available_now)
    query.awaitTermination()


if __name__ == "__main__":
    main()
