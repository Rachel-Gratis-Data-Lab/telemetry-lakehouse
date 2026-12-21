#!/usr/bin/env python3
"""Print row counts and rows of the lakehouse tables: Delta in RustFS, plus PostGIS.

Reads connection settings from ``.env`` (variables already exported in the
shell take precedence). Delta tables are read with a local Spark session
(Delta + S3A); the ``postgis`` table is read with psycopg, and Spark is not
started when it is the only table requested.

Usage (from the repo root, with the stack running):

    .venv/bin/python scripts/show_tables.py                  # bronze, silver, dlq, gold, postgis
    .venv/bin/python scripts/show_tables.py silver dlq       # selected tables
    .venv/bin/python scripts/show_tables.py postgis          # PostGIS sink only (no Spark)
    .venv/bin/python scripts/show_tables.py --limit 0        # every row
    .venv/bin/python scripts/show_tables.py --horizontal     # one line per row
    .venv/bin/python scripts/show_tables.py --path s3a://telemetry-lakehouse/_it/ab12cd34/silver
    .venv/bin/python scripts/show_tables.py postgis --pg-schema it_ab12cd34
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[1]

# Name of the PostgreSQL + PostGIS spatial sink table in the TABLE choices.
POSTGIS_CHOICE = "postgis"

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
        description="Print row counts and rows of the lakehouse Delta tables in RustFS "
        "and of the PostGIS spatial sink.",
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
        "--pg-schema",
        default=None,
        metavar="SCHEMA",
        help="PostgreSQL schema of the postgis table, e.g. an integration-test "
        "schema it_<run_id> (default: public)",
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


def _print_rows(columns: list[str], rows: list[tuple[Any, ...]], *, horizontal: bool) -> None:
    """Print ``rows`` like ``DataFrame.show(truncate=False)`` (vertical blocks by default)."""
    def _cell(value: Any) -> str:
        if value is None:
            return "NULL"
        if isinstance(value, dict | list):  # JSONB comes back decoded
            return json.dumps(value, separators=(",", ":"), sort_keys=True)
        return str(value)

    cells = [[_cell(v) for v in row] for row in rows]
    if horizontal:
        widths = [max([len(c), *(len(r[i]) for r in cells)]) for i, c in enumerate(columns)]
        rule = "+" + "+".join("-" * w for w in widths) + "+"
        print(rule)
        print("|" + "|".join(c.ljust(w) for c, w in zip(columns, widths, strict=True)) + "|")
        print(rule)
        for row in cells:
            print("|" + "|".join(v.ljust(w) for v, w in zip(row, widths, strict=True)) + "|")
        print(rule)
        return
    name_width = max(len(c) for c in columns)
    for i, row in enumerate(cells):
        print(f"-RECORD {i}" + "-" * max(1, name_width - 6))
        for column, value in zip(columns, row, strict=True):
            print(f" {column.ljust(name_width)} | {value}")


def show_postgis(args: argparse.Namespace) -> None:
    """Print the PostGIS sink table (geometry as WKT + SRID), ordered by ``device_id``."""
    import psycopg
    from psycopg import sql

    from telemetry_lakehouse.contracts.postgis import (
        POSTGIS_COLUMNS,
        POSTGIS_DEFAULT_SCHEMA,
        POSTGIS_TABLE,
    )
    from telemetry_lakehouse.gold.postgis.config import PostgresSettings, connect

    schema = args.pg_schema or POSTGIS_DEFAULT_SCHEMA
    try:
        settings = PostgresSettings.from_env()
    except ValueError as exc:
        print(f"\n=== {POSTGIS_CHOICE}: (not configured) {exc}")
        return
    print(
        f"\n=== {POSTGIS_CHOICE}: postgresql://{settings.host}:{settings.port}/"
        f"{settings.dbname} {schema}.{POSTGIS_TABLE}"
    )
    table = sql.SQL("{}.{}").format(sql.Identifier(schema), sql.Identifier(POSTGIS_TABLE))
    try:
        with connect(settings) as conn, conn.cursor() as cur:
            cur.execute("SELECT to_regclass(%s)", (table.as_string(conn),))
            found = cur.fetchone()
            if found is None or found[0] is None:
                print("    (no PostGIS table here; run `telemetry-postgis --init-only`)")
                return
            cur.execute(sql.SQL("SELECT count(*) FROM {}").format(table))
            counted = cur.fetchone()
            total = int(counted[0]) if counted is not None else 0
            print(f"    rows: {total}")
            if total == 0:
                return
            shown = total if args.limit <= 0 else min(args.limit, total)
            select = sql.SQL(
                "SELECT {columns}, ST_AsText(geom) AS geom_wkt, ST_SRID(geom) AS geom_srid,"
                " updated_at FROM {table} ORDER BY device_id LIMIT %s"
            ).format(
                columns=sql.SQL(", ").join(sql.Identifier(c) for c in POSTGIS_COLUMNS),
                table=table,
            )
            cur.execute(select, (shown,))
            names = [d.name for d in cur.description or []]
            _print_rows(names, cur.fetchall(), horizontal=args.horizontal)
            if shown < total:
                print(f"    ... {total - shown} more row(s); use --limit 0 to print all")
    except psycopg.OperationalError as exc:
        print(f"    (PostgreSQL unreachable: {exc}; is `docker compose up -d postgres` running?)")


def main(argv: list[str] | None = None) -> int:
    from telemetry_lakehouse.storage import TableLayout

    delta_names = [layout.name.lower() for layout in TableLayout]
    args = parse_args(argv, [*delta_names, POSTGIS_CHOICE])
    load_dotenv(args.env_file)

    chosen = args.tables or [*delta_names, POSTGIS_CHOICE]
    if args.path:
        delta_chosen: list[str] = []
        show_pg = POSTGIS_CHOICE in args.tables
    else:
        delta_chosen = [name for name in chosen if name != POSTGIS_CHOICE]
        show_pg = POSTGIS_CHOICE in chosen

    if args.path or delta_chosen:
        show_delta(args, delta_chosen)
    if show_pg:
        show_postgis(args)
    return 0


def show_delta(args: argparse.Namespace, chosen: list[str]) -> None:
    """Print the Delta tables in ``chosen`` (or ``--path`` URIs) from RustFS."""
    # Imported after the env is loaded; pyspark is slow to import.
    from delta import configure_spark_with_delta_pip
    from delta.tables import DeltaTable
    from pyspark.sql import SparkSession

    from telemetry_lakehouse.storage import (
        STORAGE_ENV_FIELDS,
        StorageSettings,
        TableLayout,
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


if __name__ == "__main__":
    sys.exit(main())
