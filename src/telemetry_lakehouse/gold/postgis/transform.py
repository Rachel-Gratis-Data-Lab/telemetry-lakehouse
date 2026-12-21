"""Silver change feed -> latest point per device (native PySpark expressions only).

``latest_per_device`` reduces one Change Data Feed micro-batch to at most one
row per ``device_id``: the newest reading the batch carries for that device.
The PostgreSQL upsert then decides, row by row, whether that reading is newer
than the one already stored, so stale replays never win.

No SQL strings and no Python UDFs: every expression is built with
``pyspark.sql.functions``.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from telemetry_lakehouse.contracts.schemas import (
    POSTGIS_KEY,
    POSTGIS_SINK_SCHEMA,
    SILVER_SCHEMA,
    assert_columns_match,
)
from telemetry_lakehouse.gold.transform import CHANGE_TYPE_COL

COMMIT_VERSION_COL = "_commit_version"

# Change types that carry a reading's current values. ``update_preimage`` is the
# row as it was before an update, so it must never become a device's position.
# Silver never deletes rows, so there is nothing to remove downstream.
SINK_CHANGE_TYPES: tuple[str, ...] = ("insert", "update_postimage")

_ROW_NUMBER = "_postgis_rn"


def latest_per_device(changes_df: DataFrame) -> DataFrame:
    """One row per device: its newest reading in a Silver Change Data Feed batch.

    Ties on ``event_timestamp`` (the same Silver key changed in several commits
    of one batch) go to the latest commit, then the latest ingestion and Kafka
    coordinates, mirroring Silver's own ``dedup_latest`` order.

    Returns ``POSTGIS_SINK_SCHEMA`` columns, with ``event_timestamp`` as epoch
    microseconds (``event_timestamp_us``).
    """
    head = changes_df.select(*SILVER_SCHEMA.fieldNames())
    assert_columns_match(head.schema, SILVER_SCHEMA, what="PostGIS sink input (Silver)")

    current = changes_df.filter(F.col(CHANGE_TYPE_COL).isin(*SINK_CHANGE_TYPES))
    newest_first = Window.partitionBy(*POSTGIS_KEY).orderBy(
        F.col("event_timestamp").desc(),
        F.col(COMMIT_VERSION_COL).desc(),
        F.col("ingested_at").desc(),
        F.col("kafka_partition").desc(),
        F.col("kafka_offset").desc(),
    )
    latest = current.withColumn(_ROW_NUMBER, F.row_number().over(newest_first)).filter(
        F.col(_ROW_NUMBER) == F.lit(1)
    )
    columns = {
        f.name: F.unix_micros(F.col("event_timestamp"))
        if f.name == "event_timestamp_us"
        else F.col(f.name)
        for f in POSTGIS_SINK_SCHEMA.fields
    }
    points = latest.select(
        *[
            column.cast(POSTGIS_SINK_SCHEMA[name].dataType).alias(name)
            for name, column in columns.items()
        ]
    )
    assert_columns_match(points.schema, POSTGIS_SINK_SCHEMA, what="PostGIS sink rows")
    return points
