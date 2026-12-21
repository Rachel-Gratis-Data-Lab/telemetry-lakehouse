"""DuckDB zero-copy read helpers for Gold (tests only).

DuckDB reads the Gold Delta table in place through its ``delta`` extension
(``delta_scan``): the extension reads ``_delta_log``, resolves the
column-mapped physical Parquet names (``col-<uuid>``) back to the logical
``GOLD_SCHEMA`` names, and scans only the snapshot's active Parquet files.
Nothing is copied or converted.

Spark and DuckDB results are compared exactly:

- timestamps as epoch microseconds, so no time zone is involved;
- doubles untouched;
- no floating-point ``sum``, whose result depends on summation order.
"""

from __future__ import annotations

import hashlib
from pathlib import Path
from typing import Any
from urllib.parse import unquote, urlparse

import duckdb
from pyspark.sql import Column, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, LongType, StringType, TimestampType

from telemetry_lakehouse.contracts import GOLD_KEY, GOLD_SCHEMA
from telemetry_lakehouse.storage import StorageSettings

# How each GOLD_SCHEMA Spark type appears through DuckDB's delta_scan.
GOLD_DUCKDB_TYPES: dict[str, str] = {
    StringType().simpleString(): "VARCHAR",
    LongType().simpleString(): "BIGINT",
    DoubleType().simpleString(): "DOUBLE",
    TimestampType().simpleString(): "TIMESTAMP WITH TIME ZONE",
}

Row = tuple[Any, ...]


def duckdb_connect() -> duckdb.DuckDBPyConnection:
    """In-memory DuckDB with the ``delta`` extension loaded and a UTC session."""
    con = duckdb.connect(":memory:")
    con.sql("INSTALL delta")
    con.sql("LOAD delta")
    con.sql("SET TimeZone = 'UTC'")
    return con


def delta_extension_version(con: duckdb.DuckDBPyConnection) -> str:
    """Version of the loaded ``delta`` extension; fails if it is not loaded."""
    rows = con.execute(
        "SELECT loaded, extension_version FROM duckdb_extensions() WHERE extension_name = 'delta'"
    ).fetchall()
    assert rows and rows[0][0], "DuckDB delta extension is not loaded"
    return str(rows[0][1])


def fetch_single_row(con: duckdb.DuckDBPyConnection, query: str, params: list[Any]) -> Row:
    """The only row of ``query``.

    ``fetchall`` drains the result. DuckDB 2.x keeps a connection busy while a result
    read with ``fetchone`` is still open.
    """
    rows = con.execute(query, params).fetchall()
    assert len(rows) == 1, rows
    return tuple(rows[0])


def _literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def create_rustfs_secret(con: duckdb.DuckDBPyConnection, storage: StorageSettings) -> None:
    """Configure DuckDB's S3 access to RustFS from the existing ``RUSTFS_*`` / ``AWS_REGION``.

    Path-style URLs; SSL follows the endpoint scheme, as for Spark's S3A conf.
    """
    endpoint = urlparse(storage.rustfs_endpoint)
    use_ssl = "true" if endpoint.scheme.lower() == "https" else "false"
    con.sql(
        "CREATE OR REPLACE SECRET rustfs ("
        " TYPE s3,"
        f" KEY_ID {_literal(storage.rustfs_access_key.get_secret_value())},"
        f" SECRET {_literal(storage.rustfs_secret_key.get_secret_value())},"
        f" REGION {_literal(storage.aws_region)},"
        f" ENDPOINT {_literal(endpoint.netloc)},"
        " URL_STYLE 'path',"
        f" USE_SSL {use_ssl})"
    )


def duckdb_uri(path: str) -> str:
    """DuckDB location for a table path: ``s3a://`` becomes ``s3://``; local paths unchanged."""
    return "s3://" + path.removeprefix("s3a://") if path.startswith("s3a://") else path


def _q(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _scan(uri: str, *, filename: bool = False) -> str:
    option = ", filename = true" if filename else ""
    return f"delta_scan({_literal(uri)}{option})"


def _is_timestamp(name: str) -> bool:
    return isinstance(GOLD_SCHEMA[name].dataType, TimestampType)


def duckdb_describe(con: duckdb.DuckDBPyConnection, uri: str) -> list[tuple[str, str]]:
    """(column name, DuckDB type) of the Gold table, in table order."""
    rows = con.sql(f"DESCRIBE SELECT * FROM {_scan(uri)}").fetchall()
    return [(str(r[0]), str(r[1])) for r in rows]


def expected_duckdb_describe() -> list[tuple[str, str]]:
    return [(f.name, GOLD_DUCKDB_TYPES[f.dataType.simpleString()]) for f in GOLD_SCHEMA.fields]


def duckdb_gold_rows(con: duckdb.DuckDBPyConnection, uri: str) -> list[Row]:
    """Every Gold row (``GOLD_SCHEMA`` order, timestamps as epoch µs), sorted by ``GOLD_KEY``."""
    cols = ", ".join(
        f"epoch_us({_q(n)}) AS {_q(n)}" if _is_timestamp(n) else _q(n)
        for n in GOLD_SCHEMA.fieldNames()
    )
    rows = con.sql(f"SELECT {cols} FROM {_scan(uri)}").fetchall()
    return sorted((tuple(r) for r in rows), key=lambda r: r[: len(GOLD_KEY)])


def spark_gold_rows(spark: SparkSession, path: str) -> list[Row]:
    """Same projection as ``duckdb_gold_rows``, read by Spark from the Delta table."""
    cols = [
        F.unix_micros(F.col(n)).alias(n) if _is_timestamp(n) else F.col(n)
        for n in GOLD_SCHEMA.fieldNames()
    ]
    rows = spark.read.format("delta").load(path).select(*cols).collect()
    return sorted((tuple(r) for r in rows), key=lambda r: r[: len(GOLD_KEY)])


def _aggregate_plan() -> list[tuple[str, str, str]]:
    """(result name, aggregate, column) pairs computed identically by both engines."""
    plan: list[tuple[str, str, str]] = [("rows", "count_star", "")]
    for field in GOLD_SCHEMA.fields:
        name = field.name
        plan.append((f"non_null.{name}", "count", name))
        if isinstance(field.dataType, LongType):
            plan.append((f"sum.{name}", "sum", name))
        if isinstance(field.dataType, (LongType, DoubleType, StringType, TimestampType)):
            plan.append((f"min.{name}", "min", name))
            plan.append((f"max.{name}", "max", name))
        if isinstance(field.dataType, StringType):
            plan.append((f"distinct.{name}", "count_distinct", name))
    return plan


def duckdb_gold_aggregates(con: duckdb.DuckDBPyConnection, uri: str) -> dict[str, Any]:
    plan = _aggregate_plan()
    exprs: list[str] = []
    for _, agg, col in plan:
        value = f"epoch_us({_q(col)})" if col and _is_timestamp(col) else _q(col)
        if agg == "count_star":
            exprs.append("count(*)")
        elif agg == "count_distinct":
            exprs.append(f"count(DISTINCT {value})")
        else:  # count / sum / min / max
            exprs.append(f"{agg}({value})")
    row = fetch_single_row(con, f"SELECT {', '.join(exprs)} FROM {_scan(uri)}", [])
    # sum(BIGINT) is HUGEINT in DuckDB; Python ints compare equal to Spark's longs.
    return {name: value for (name, _, _), value in zip(plan, row, strict=True)}


def spark_gold_aggregates(spark: SparkSession, path: str) -> dict[str, Any]:
    exprs: list[Column] = []
    for result, agg, col in _aggregate_plan():
        if agg == "count_star":
            exprs.append(F.count(F.lit(1)).alias(result))
            continue
        value = F.unix_micros(F.col(col)) if _is_timestamp(col) else F.col(col)
        if agg == "count":
            exprs.append(F.count(value).alias(result))
        elif agg == "sum":
            exprs.append(F.sum(value).alias(result))
        elif agg == "min":
            exprs.append(F.min(value).alias(result))
        elif agg == "max":
            exprs.append(F.max(value).alias(result))
        else:
            exprs.append(F.countDistinct(value).alias(result))
    row = spark.read.format("delta").load(path).agg(*exprs).first()
    assert row is not None
    return row.asDict()


def duckdb_scanned_files(con: duckdb.DuckDBPyConnection, uri: str) -> set[str]:
    """Data files DuckDB actually read for the current snapshot."""
    rows = con.sql(f"SELECT DISTINCT filename FROM {_scan(uri, filename=True)}").fetchall()
    return {str(r[0]) for r in rows}


def relative_file(uri: str, table: str) -> str:
    """``uri`` (``file:``, ``s3://``, ``s3a://`` or plain path) relative to ``table``'s root."""

    def _location(value: str) -> str:
        parsed = urlparse(value)
        if parsed.scheme in {"s3", "s3a"}:
            return f"{parsed.netloc}{unquote(parsed.path)}"
        if parsed.scheme == "file":
            return unquote(parsed.path)
        return value

    root = _location(table).rstrip("/") + "/"
    location = _location(uri)
    assert location.startswith(root), f"{uri} is not under {table}"
    return location.removeprefix(root)


def local_tree_snapshot(root: Path) -> dict[str, tuple[int, int, str]]:
    """Every file under ``root``: relative path -> (size, mtime_ns, sha256)."""
    snapshot: dict[str, tuple[int, int, str]] = {}
    for path in sorted(p for p in root.rglob("*") if p.is_file()):
        stat = path.stat()
        digest = hashlib.sha256(path.read_bytes()).hexdigest()
        snapshot[str(path.relative_to(root))] = (stat.st_size, stat.st_mtime_ns, digest)
    return snapshot
