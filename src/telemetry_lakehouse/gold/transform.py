"""Silver -> Gold transforms (native PySpark expressions only).

- ``geohash_prefix``: base32 geohash of WGS 84 lat/lon built from integer
  arithmetic and bit operations, no Python UDF.
- ``to_gold_input``: adds ``geohash_prefix`` and the hourly ``window_start`` /
  ``window_end`` to Silver rows.
- ``affected_windows``: distinct Gold keys touched by a Silver change-feed batch.
- ``aggregate_windows`` / ``recompute_affected``: full rollups of the affected
  windows over *all* Silver rows in them, so a late reading is folded into
  its hour rather than replacing it.

No SQL strings: every expression is built with ``pyspark.sql.functions``.
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, LongType

from telemetry_lakehouse.contracts.gold import (
    GEOHASH_BASE32,
    GEOHASH_PRECISION,
    GOLD_WINDOW_DURATION,
)
from telemetry_lakehouse.contracts.schemas import (
    GOLD_KEY,
    GOLD_SCHEMA,
    SILVER_SCHEMA,
    assert_columns_match,
)
from telemetry_lakehouse.contracts.telemetry import WGS84_LAT_RANGE, WGS84_LON_RANGE

# Delta Change Data Feed metadata column and the change types that touch a window.
# ``update_preimage`` matters: an update that moves a row to another device type,
# cell or hour must also recompute the window it left.
CHANGE_TYPE_COL = "_change_type"
CDF_METADATA_COLUMNS: tuple[str, ...] = (CHANGE_TYPE_COL, "_commit_version", "_commit_timestamp")
WINDOW_CHANGE_TYPES: tuple[str, ...] = ("insert", "update_preimage", "update_postimage", "delete")

_BITS_PER_CHAR = 5


def _cell_index(value: Column, bounds: tuple[float, float], bits: int) -> Column:
    """Index of ``value``'s cell when [low, high] is split into ``2**bits`` equal cells.

    Equivalent to geohash bisection (``value >= mid`` -> 1): ``high`` itself is
    clamped into the last cell.
    """
    low, high = bounds
    cells = 2**bits
    scaled = F.floor((value - F.lit(low)) / F.lit(high - low) * F.lit(float(cells)))
    return F.least(scaled, F.lit(cells - 1)).cast(LongType())


def geohash_prefix(
    latitude: Column, longitude: Column, precision: int = GEOHASH_PRECISION
) -> Column:
    """Base32 geohash of ``precision`` characters for WGS 84 coordinates.

    Geohash interleaves longitude and latitude bits (longitude first, MSB
    first) and maps each 5-bit group to the base32 alphabet. Inputs must be
    within WGS 84 bounds (Silver guarantees this).
    """
    if precision < 1:
        raise ValueError("geohash precision must be >= 1")
    total_bits = precision * _BITS_PER_CHAR
    lon_bits = (total_bits + 1) // 2
    lat_bits = total_bits // 2
    lon_idx = _cell_index(longitude, WGS84_LON_RANGE, lon_bits)
    lat_idx = _cell_index(latitude, WGS84_LAT_RANGE, lat_bits)

    def bit(position: int) -> Column:
        # Even positions come from longitude, odd from latitude (both MSB first).
        source, width = (lon_idx, lon_bits) if position % 2 == 0 else (lat_idx, lat_bits)
        shift = width - 1 - position // 2
        return F.shiftright(source, shift).bitwiseAND(F.lit(1))

    alphabet = F.array(*[F.lit(c) for c in GEOHASH_BASE32])
    chars: list[Column] = []
    for char in range(precision):
        index: Column = F.lit(0)
        for offset in range(_BITS_PER_CHAR):
            weight = 2 ** (_BITS_PER_CHAR - 1 - offset)
            index = index + bit(char * _BITS_PER_CHAR + offset) * F.lit(weight)
        # element_at is 1-based and needs an INT index.
        chars.append(F.element_at(alphabet, (index + F.lit(1)).cast(IntegerType())))
    return F.concat(*chars)


def to_gold_input(silver_df: DataFrame) -> DataFrame:
    """Silver rows plus ``geohash_prefix``, ``window_start`` and ``window_end``."""
    head = silver_df.select(*SILVER_SCHEMA.fieldNames())
    assert_columns_match(head.schema, SILVER_SCHEMA, what="Gold input (Silver)")
    window = F.window(F.col("event_timestamp"), GOLD_WINDOW_DURATION)
    return (
        head.withColumn("geohash_prefix", geohash_prefix(F.col("latitude"), F.col("longitude")))
        .withColumn("window_start", window.getField("start"))
        .withColumn("window_end", window.getField("end"))
    )


def affected_windows(changes_df: DataFrame) -> DataFrame:
    """Distinct Gold keys touched by a Silver Change Data Feed batch."""
    touched = changes_df.filter(F.col(CHANGE_TYPE_COL).isin(*WINDOW_CHANGE_TYPES)).drop(
        *CDF_METADATA_COLUMNS
    )
    return to_gold_input(touched).select(*GOLD_KEY).distinct()


def _aggregations() -> dict[str, Column]:
    return {
        "event_count": F.count(F.lit(1)),
        "distinct_device_count": F.count_distinct(F.col("device_id")),
        "avg_battery_pct": F.avg("battery_pct"),
        "min_battery_pct": F.min("battery_pct"),
        "avg_signal_rssi_dbm": F.avg("signal_rssi_dbm"),
        "avg_temperature_c": F.avg("temperature_c"),
        "min_temperature_c": F.min("temperature_c"),
        "max_temperature_c": F.max("temperature_c"),
        "avg_humidity_pct": F.avg("humidity_pct"),
        "min_humidity_pct": F.min("humidity_pct"),
        "max_humidity_pct": F.max("humidity_pct"),
        "avg_pressure_hpa": F.avg("pressure_hpa"),
        "avg_wind_speed_mps": F.avg("wind_speed_mps"),
        "max_wind_speed_mps": F.max("wind_speed_mps"),
        "max_event_timestamp": F.max("event_timestamp"),
    }


def aggregate_windows(gold_input_df: DataFrame) -> DataFrame:
    """Roll up Gold-input rows per ``GOLD_KEY`` and project to ``GOLD_SCHEMA``."""
    aggregations = _aggregations()
    rolled = gold_input_df.groupBy(*GOLD_KEY).agg(
        *[column.alias(name) for name, column in aggregations.items()]
    )
    gold = rolled.withColumn("updated_at", F.current_timestamp()).select(
        *[F.col(f.name).cast(f.dataType).alias(f.name) for f in GOLD_SCHEMA.fields]
    )
    assert_columns_match(gold.schema, GOLD_SCHEMA, what="Gold rollup")
    return gold


def recompute_affected(silver_df: DataFrame, affected: DataFrame) -> DataFrame:
    """Full rollups of the ``affected`` windows over every Silver row inside them.

    Returns one row per affected key in ``GOLD_SCHEMA`` column order. A window
    with no Silver rows left (e.g. its only row moved elsewhere) comes back with
    NULL metrics, which tells the MERGE to delete it.

    Silver is first pruned with literal ``event_timestamp`` bounds spanning the
    affected windows, so Delta can skip files outside them.
    """
    bounds = affected.agg(
        F.unix_micros(F.min("window_start")).alias("lo"),
        F.unix_micros(F.max("window_end")).alias("hi"),
    ).first()
    if bounds is None or bounds["lo"] is None:
        return affected.sparkSession.createDataFrame([], GOLD_SCHEMA)
    low = F.timestamp_micros(F.lit(bounds["lo"]))
    high = F.timestamp_micros(F.lit(bounds["hi"]))

    in_range = silver_df.filter((F.col("event_timestamp") >= low) & (F.col("event_timestamp") < high))
    touched = to_gold_input(in_range).join(affected, on=list(GOLD_KEY), how="left_semi")
    rollups = aggregate_windows(touched)
    recomputed = affected.join(rollups, on=list(GOLD_KEY), how="left").select(
        *GOLD_SCHEMA.fieldNames()
    )
    assert_columns_match(recomputed.schema, GOLD_SCHEMA, what="Gold recompute")
    return recomputed
