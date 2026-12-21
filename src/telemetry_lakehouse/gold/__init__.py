"""Gold layer: hourly Silver rollups by device type and geohash cell (Liquid Clustering)."""

from telemetry_lakehouse.gold.config import (
    GoldSettings,
    build_gold_spark_conf,
    silver_cdf_source_options,
)
from telemetry_lakehouse.gold.merge import (
    SilverChangeFeedDisabledError,
    assert_silver_cdf_enabled,
    ensure_gold_table,
    make_batch_handler,
    merge_gold,
)
from telemetry_lakehouse.gold.pipeline import read_silver_changes, run_gold_pipeline
from telemetry_lakehouse.gold.transform import (
    affected_windows,
    aggregate_windows,
    geohash_prefix,
    recompute_affected,
    to_gold_input,
)

__all__ = [
    "GoldSettings",
    "SilverChangeFeedDisabledError",
    "affected_windows",
    "aggregate_windows",
    "assert_silver_cdf_enabled",
    "build_gold_spark_conf",
    "ensure_gold_table",
    "geohash_prefix",
    "make_batch_handler",
    "merge_gold",
    "read_silver_changes",
    "recompute_affected",
    "run_gold_pipeline",
    "silver_cdf_source_options",
    "to_gold_input",
]
