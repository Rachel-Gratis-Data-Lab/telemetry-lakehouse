"""DuckDB zero-copy reads of the Gold Delta table (local Delta, no containers).

DuckDB's ``delta`` extension reads the Gold table where Spark wrote it:

- it reads the table's own ``_delta_log`` and Parquet files, copying and converting
  nothing;
- it resolves the name-mode column mapping (physical ``col-<uuid>`` Parquet columns)
  to the logical ``GOLD_SCHEMA`` names.

Rows and aggregates must match Spark's Delta read exactly.

The first run downloads the extension (``INSTALL delta``) into ``~/.duckdb``.
"""

from __future__ import annotations

from datetime import timedelta
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from telemetry_lakehouse.contracts import GOLD_SCHEMA

from .duckdb_support import (
    delta_extension_version,
    duckdb_connect,
    duckdb_describe,
    duckdb_gold_aggregates,
    duckdb_gold_rows,
    duckdb_scanned_files,
    expected_duckdb_describe,
    fetch_single_row,
    local_tree_snapshot,
    relative_file,
    spark_gold_aggregates,
    spark_gold_rows,
)
from .gold_support import (
    H1,
    H2,
    LONDON,
    GoldPaths,
    Reading,
    run_gold,
    seed_silver,
    version,
)

READINGS = [
    Reading("s1", H1 + timedelta(minutes=5), device_id="stn-0001", temperature_c=1.5),
    Reading("s2", H1 + timedelta(minutes=25), device_id="stn-0002", battery_pct=71.25,
            offset=1),
    Reading("s3", H1 + timedelta(minutes=45), device_id="stn-0001", humidity_pct=None,
            temperature_c=-3.75, offset=2),
    Reading("s4", H2 + timedelta(minutes=10), device_id="stn-0003", wind_speed_mps=12.5,
            offset=3),
    # A buoy in London with only NULL metrics: its window's averages are NULL.
    Reading("b1", H1 + timedelta(minutes=30), device_id="buoy-0001", device_type="buoy",
            latitude=LONDON[0], longitude=LONDON[1], battery_pct=None, signal_rssi_dbm=None,
            temperature_c=None, humidity_pct=None, pressure_hpa=None, wind_speed_mps=None,
            offset=4),
]  # fmt: skip


@pytest.fixture()
def gold(spark: SparkSession, tmp_path: Path) -> GoldPaths:
    paths = GoldPaths.under(tmp_path)
    seed_silver(spark, paths.silver, READINGS)
    run_gold(spark, paths)
    return paths


def test_delta_extension_is_installed_and_loaded() -> None:
    con = duckdb_connect()
    assert delta_extension_version(con)


def test_duckdb_reads_gold_zero_copy_with_exact_parity(
    spark: SparkSession, gold: GoldPaths
) -> None:
    table = Path(gold.gold)
    before = local_tree_snapshot(table)
    con = duckdb_connect()

    # Column mapping resolved: logical names in contract order, with the mapped types.
    assert duckdb_describe(con, gold.gold) == expected_duckdb_describe()

    # The Parquet footers themselves hold only physical names: DuckDB did the mapping.
    data_file = min(duckdb_scanned_files(con, gold.gold))
    footer = {
        str(r[0])
        for r in con.execute("SELECT name FROM parquet_schema(?)", [data_file]).fetchall()
    }
    assert not footer & set(GOLD_SCHEMA.fieldNames())
    assert {n for n in footer if n.startswith("col-")}, footer

    # Exact parity with Spark: every row and every column, then aggregates.
    spark_rows = spark_gold_rows(spark, gold.gold)
    assert len(spark_rows) == 3  # (station, H1), (station, H2), (buoy, H1)
    assert duckdb_gold_rows(con, gold.gold) == spark_rows
    assert duckdb_gold_aggregates(con, gold.gold) == spark_gold_aggregates(spark, gold.gold)

    # DuckDB scanned exactly the snapshot's active files, in place.
    active = {relative_file(f, gold.gold) for f in spark.read.format("delta").load(
        gold.gold).inputFiles()}  # fmt: skip
    assert {relative_file(f, gold.gold) for f in duckdb_scanned_files(con, gold.gold)} == active

    # Zero copy / conversion: no file under the table was added, changed or removed,
    # and no Iceberg metadata/ was generated.
    con.close()
    assert local_tree_snapshot(table) == before
    assert not (table / "metadata").exists()


def test_duckdb_follows_the_delta_log_not_a_parquet_glob(
    spark: SparkSession, gold: GoldPaths
) -> None:
    """After a MERGE rewrites a file, DuckDB reads the new snapshot, not stale files."""
    first = version(spark, gold.gold)
    late = Reading("late", H1 + timedelta(minutes=50), device_id="stn-0009", temperature_c=9.0,
                   offset=9)  # fmt: skip
    seed_silver(spark, gold.silver, [late])
    run_gold(spark, gold)
    assert version(spark, gold.gold) > first

    con = duckdb_connect()
    spark_rows = spark_gold_rows(spark, gold.gold)
    assert duckdb_gold_rows(con, gold.gold) == spark_rows
    assert duckdb_gold_aggregates(con, gold.gold) == spark_gold_aggregates(spark, gold.gold)

    # The rewritten file's predecessor is still on disk (no VACUUM): a naive glob
    # over every Parquet file would double-count, delta_scan does not.
    glob = f"{gold.gold}/**/*.parquet"
    (on_disk,) = fetch_single_row(
        con,
        "SELECT count(*) FROM read_parquet(?, filename = true)"
        " WHERE filename NOT LIKE '%/_delta_log/%'",
        [glob],
    )
    assert on_disk > len(spark_rows)
