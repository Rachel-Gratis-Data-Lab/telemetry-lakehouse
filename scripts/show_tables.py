#!/usr/bin/env python3
"""Print row counts and rows of the lakehouse Delta tables stored in RustFS.

Reads connection settings from ``.env`` (variables already exported in the
shell take precedence), starts a local Spark session with Delta + S3A, and
reads each table with ``spark.read.format("delta")``.

Usage (from the repo root, with the stack running):

    .venv/bin/python scripts/show_tables.py                  # bronze, silver, dlq, gold
    .venv/bin/python scripts/show_tables.py silver dlq       # selected tables
    .venv/bin/python scripts/show_tables.py --limit 0        # every row
    .venv/bin/python scripts/show_tables.py --horizontal     # one line per row
    .venv/bin/python scripts/show_tables.py --path s3a://telemetry-lakehouse/_it/ab12cd34/silver
"""

from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]

# Rows are printed in a stable order: these key columns, when present.
SORT_KEYS: tuple[tuple[str, ...], ...] = (
    ("kafka_topic", "kafka_partition", "kafka_offset"),  # bronze, dlq
    ("device_id", "event_timestamp"),  # silver
    ("device_type", "geohash_prefix", "window_start"),  # gold
)


def load_dotenv(path: Path) -> None:
    """Set ``KEY=VALUE`` lines from ``path`` into ``os.environ`` unless already set."""
    if not path.is_file():
        return
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, value = line.partition("=")
        key = key.removeprefix("export ").strip()
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in "\"'":
            value = value[1:-1]
        os.environ.setdefault(key, value)


def parse_args(argv: list[str] | None, table_names: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Print row counts and rows of the lakehouse Delta tables in RustFS.",
    )
    parser.add_argument(
        "tables",
        nargs="*",
        metavar="TABLE",
        help=f"tables to show: {', '.join(table_names)} (default: all)",
    )
    parser.add_argument(
        "--path",
        action="append",
        default=[],
        metavar="S3A_URI",
        help="read an explicit Delta table path instead (repeatable), "
        "e.g. an integration-test table under s3a://<bucket>/_it/<run_id>/",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=50,
        help="rows to print per table; 0 prints every row (default: 50)",
    )
    parser.add_argument(
        "--horizontal",
        action="store_true",
        help="print rows as a table instead of one block per row",
    )
    parser.add_argument(
        "--env-file",
        type=Path,
        default=REPO_ROOT / ".env",
        help="env file to load (default: <repo>/.env)",
    )
    args = parser.parse_args(argv)
    unknown = sorted(set(args.tables) - set(table_names))
    if unknown:
        parser.error(f"unknown table(s): {', '.join(unknown)}; choose from {', '.join(table_names)}")
    return args


def main(argv: list[str] | None = None) -> int:
    from telemetry_lakehouse.storage import TableLayout

    table_names = [layout.name.lower() for layout in TableLayout]
    args = parse_args(argv, table_names)
    load_dotenv(args.env_file)

    # Imported after the env is loaded; pyspark is slow to import.
    from delta import configure_spark_with_delta_pip
    from delta.tables import DeltaTable
    from pyspark.sql import SparkSession

    from telemetry_lakehouse.storage import (
        STORAGE_ENV_FIELDS,
        StorageSettings,
        delta_s3a_spark_conf,
        require_env,
        s3a_packages,
        table_path,
    )

    values = require_env([*STORAGE_ENV_FIELDS, "SPARK_MASTER"], purpose="show_tables")
    storage = StorageSettings.from_values(values)

    if args.path:
        targets = [(p, p) for p in args.path]
    else:
        chosen = args.tables or table_names
        targets = [(name, table_path(storage, TableLayout[name.upper()])) for name in chosen]

    builder = (
        SparkSession.builder.appName("telemetry-lakehouse-show-tables")
        .master(values["SPARK_MASTER"])
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
    )
    for key, value in delta_s3a_spark_conf(storage).items():
        builder = builder.config(key, value)
    spark = configure_spark_with_delta_pip(builder, extra_packages=s3a_packages()).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    try:
        for label, path in targets:
            print(f"\n=== {label}: {path}")
            if not DeltaTable.isDeltaTable(spark, path):
                print("    (no Delta table at this path)")
                continue
            frame = spark.read.format("delta").load(path)
            total = frame.count()
            print(f"    rows: {total}")
            if total == 0:
                continue
            for keys in SORT_KEYS:
                if all(k in frame.columns for k in keys):
                    frame = frame.orderBy(*keys)
                    break
            shown = total if args.limit <= 0 else min(args.limit, total)
            frame.show(n=shown, truncate=False, vertical=not args.horizontal)
            if shown < total:
                print(f"    ... {total - shown} more row(s); use --limit 0 to print all")
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
