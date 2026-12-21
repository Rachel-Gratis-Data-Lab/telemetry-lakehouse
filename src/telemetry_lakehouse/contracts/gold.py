"""Gold layout and derivation constants: clustering, table properties, window, geohash."""

from __future__ import annotations

from telemetry_lakehouse.contracts.schemas import GOLD_KEY, GOLD_SCHEMA

# Liquid Clustering columns (no Hive partitioning).
GOLD_CLUSTER_BY: tuple[str, ...] = ("device_type", "geohash_prefix")

# Tumbling event-time window of each rollup row (``F.window`` duration string).
GOLD_WINDOW_DURATION = "1 hour"

# Standard geohash base32 alphabet and the Gold cell precision (5 chars ~ 4.9 km x 4.9 km).
GEOHASH_BASE32 = "0123456789bcdefghjkmnpqrstuvwxyz"
GEOHASH_PRECISION = 5

# Iceberg-compatible layout (Delta IcebergCompatV2), applied when the table is created.
# - IcebergCompatV2 requires name-based column mapping and forbids deletion vectors
#   (MERGE would otherwise write them).
# - ``delta.universalFormat.enabledFormats=iceberg`` is deliberately NOT set: in Delta
#   3.3 OSS it needs the ``delta-iceberg`` jar and generates Iceberg metadata only for
#   metastore-registered tables, while every table here is path-based. See
#   docs/gold-aggregation.md §5.
GOLD_TABLE_PROPERTIES: dict[str, str] = {
    "delta.columnMapping.mode": "name",
    "delta.enableIcebergCompatV2": "true",
    "delta.enableDeletionVectors": "false",
}

# Columns compared to decide whether a recomputed window changed (all but keys + updated_at).
GOLD_METRIC_COLUMNS: tuple[str, ...] = tuple(
    f.name for f in GOLD_SCHEMA.fields if f.name not in GOLD_KEY and f.name != "updated_at"
)
