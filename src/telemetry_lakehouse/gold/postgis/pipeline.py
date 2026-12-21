"""Silver Change Data Feed -> PostGIS ``telemetry_gold_spatial`` streaming job.

One streaming query:

    Silver readStream (readChangeFeed, maxFilesPerTrigger)
      -> foreachBatch: latest point per device -> guarded PostgreSQL upsert

The PostgreSQL commit and the Spark checkpoint commit are separate. If the job
dies between them, the batch is replayed, and the guarded upsert turns the
replay into a no-op, so every reading lands exactly once in effect. A new
checkpoint replays the current Silver snapshot the same way.
"""

from __future__ import annotations

import argparse
from collections.abc import Callable

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.streaming import StreamingQuery

from telemetry_lakehouse import storage
from telemetry_lakehouse.contracts.postgis import POSTGIS_DEFAULT_SCHEMA, POSTGIS_TABLE
from telemetry_lakehouse.contracts.schemas import (
    POSTGIS_SINK_SCHEMA,
    assert_columns_match,
)
from telemetry_lakehouse.gold.config import silver_cdf_source_options
from telemetry_lakehouse.gold.merge import assert_silver_cdf_enabled
from telemetry_lakehouse.gold.pipeline import read_silver_changes
from telemetry_lakehouse.gold.postgis.config import (
    POSTGIS_CHECKPOINT,
    PostgisSinkSettings,
    PostgresSettings,
    connect,
)
from telemetry_lakehouse.gold.postgis.ddl import ensure_spatial_schema
from telemetry_lakehouse.gold.postgis.transform import latest_per_device
from telemetry_lakehouse.gold.postgis.writer import upsert_points
from telemetry_lakehouse.silver.merge import ensure_silver_table
from telemetry_lakehouse.storage import TableLayout

QUERY_NAME = "gold_postgis_spatial"

BatchHandler = Callable[[DataFrame, int], None]


def make_batch_handler(postgres: PostgresSettings, schema: str) -> BatchHandler:
    """``foreachBatch`` handler: upsert each device's newest reading in the batch."""

    def _handle(batch_df: DataFrame, batch_id: int) -> None:
        points = latest_per_device(batch_df)
        assert_columns_match(points.schema, POSTGIS_SINK_SCHEMA, what="PostGIS upsert source")
        # At most one row per device, streamed to the driver partition by partition.
        rows = (row.asDict() for row in points.toLocalIterator())
        with connect(postgres) as conn:
            upsert_points(conn, rows, schema=schema)

    return _handle


def init_spatial_schema(postgres: PostgresSettings, schema: str = POSTGIS_DEFAULT_SCHEMA) -> int:
    """Create or upgrade the sink table and indexes; return the schema version."""
    with connect(postgres) as conn:
        return ensure_spatial_schema(conn, schema)


def run_postgis_sink(
    spark: SparkSession,
    settings: PostgisSinkSettings,
    *,
    silver_path: str | None = None,
    checkpoint_path: str | None = None,
    schema: str = POSTGIS_DEFAULT_SCHEMA,
    available_now: bool = False,
) -> StreamingQuery:
    """Wire Silver CDF stream -> foreachBatch PostGIS upsert and start the query."""
    store = settings.gold.storage
    silver = silver_path or storage.table_path(store, TableLayout.SILVER)
    checkpoint = checkpoint_path or storage.checkpoint_path(store, POSTGIS_CHECKPOINT)

    # Same idempotent bootstrap as Gold: the sink may start before Silver exists.
    ensure_silver_table(spark, silver)
    assert_silver_cdf_enabled(spark, silver)
    init_spatial_schema(settings.postgres, schema)

    changes = read_silver_changes(spark, silver, silver_cdf_source_options(settings.gold))
    writer = (
        changes.writeStream.foreachBatch(make_batch_handler(settings.postgres, schema))
        .option("checkpointLocation", checkpoint)
        .queryName(QUERY_NAME)
    )
    if available_now:
        writer = writer.trigger(availableNow=True)
    return writer.start()


def main(argv: list[str] | None = None) -> None:
    """CLI entry point: ``telemetry-postgis [--available-now | --init-only]``."""
    parser = argparse.ArgumentParser(
        description="Silver CDF -> PostGIS telemetry_gold_spatial (latest point per device)"
    )
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument(
        "--available-now",
        action="store_true",
        help="Process all currently available Silver changes, then stop.",
    )
    mode.add_argument(
        "--init-only",
        action="store_true",
        help="Create or upgrade the PostGIS table and indexes, then exit (no Spark).",
    )
    args = parser.parse_args(argv)

    settings = PostgisSinkSettings.from_env()
    if args.init_only:
        version = init_spatial_schema(settings.postgres)
        print(f"{POSTGIS_DEFAULT_SCHEMA}.{POSTGIS_TABLE} is at schema version {version}")
        return

    from telemetry_lakehouse.gold.session import build_spark_session

    spark = build_spark_session(settings.gold, app_name="telemetry-lakehouse-postgis")
    query = run_postgis_sink(spark, settings, available_now=args.available_now)
    query.awaitTermination()


if __name__ == "__main__":
    main()
