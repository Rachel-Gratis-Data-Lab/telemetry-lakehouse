"""AST scans of the whole package for the non-negotiable engineering rules.

- no Python UDFs anywhere; no ``repartition(1)`` anywhere;
- no SQL-string APIs and no direct (overwrite-capable) writes in ``gold/``;
- every Delta table is created with an explicit ``*_SCHEMA`` contract;
- every function that runs a Delta MERGE asserts its source against a contract;
- the PostGIS sink never reprojects (no ``ST_Transform``): coordinates stay WGS 84.
"""

from __future__ import annotations

import ast
from pathlib import Path

import pytest

import telemetry_lakehouse

PACKAGE_DIR = Path(telemetry_lakehouse.__file__).parent
SOURCES = sorted(PACKAGE_DIR.rglob("*.py"))
# rglob: includes the gold/postgis/ sink subpackage.
GOLD_SOURCES = sorted((PACKAGE_DIR / "gold").rglob("*.py"))
POSTGIS_SOURCES = sorted((PACKAGE_DIR / "gold" / "postgis").glob("*.py"))

UDF_NAMES = {"udf", "pandas_udf", "udtf"}
SQL_STRING_APIS = {"expr", "selectExpr", "sql"}
DIRECT_WRITE_APIS = {"write", "save", "saveAsTable", "insertInto", "mode"}


def _tree(path: Path) -> ast.Module:
    return ast.parse(path.read_text(encoding="utf-8"))


def _rel(path: Path) -> str:
    return str(path.relative_to(PACKAGE_DIR))


def _attr_names(node: ast.AST) -> set[str]:
    return {n.attr for n in ast.walk(node) if isinstance(n, ast.Attribute)}


def test_scan_covers_every_layer() -> None:
    layers = {p.parent.name for p in SOURCES}
    assert {"bronze", "silver", "gold", "contracts", "postgis"} <= layers
    assert len(GOLD_SOURCES) >= 10
    assert {p.name for p in POSTGIS_SOURCES} >= {
        "config.py",
        "ddl.py",
        "transform.py",
        "writer.py",
        "pipeline.py",
    }


@pytest.mark.parametrize("path", SOURCES, ids=_rel)
def test_no_python_udfs(path: Path) -> None:
    for node in ast.walk(_tree(path)):
        if isinstance(node, ast.ImportFrom):
            imported = {alias.name for alias in node.names}
            assert not imported & UDF_NAMES, f"{_rel(path)} imports {imported & UDF_NAMES}"
        if isinstance(node, ast.Attribute):
            assert node.attr not in UDF_NAMES, f"{_rel(path)} uses .{node.attr}"


@pytest.mark.parametrize("path", SOURCES, ids=_rel)
def test_no_repartition_to_one(path: Path) -> None:
    for node in ast.walk(_tree(path)):
        if (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Attribute)
            and node.func.attr == "repartition"
        ):
            first = node.args[0] if node.args else None
            assert not (isinstance(first, ast.Constant) and first.value == 1), (
                f"{_rel(path)}:{node.lineno} calls repartition(1)"
            )


@pytest.mark.parametrize("path", GOLD_SOURCES, ids=_rel)
def test_gold_uses_no_sql_strings_or_direct_writes(path: Path) -> None:
    tree = _tree(path)
    used = _attr_names(tree)
    assert not used & SQL_STRING_APIS, f"{_rel(path)} uses {used & SQL_STRING_APIS}"
    assert not used & DIRECT_WRITE_APIS, f"{_rel(path)} uses {used & DIRECT_WRITE_APIS}"
    literals = {
        n.value.lower()
        for n in ast.walk(tree)
        if isinstance(n, ast.Constant) and isinstance(n.value, str)
    }
    assert "overwrite" not in literals, f"{_rel(path)} mentions overwrite mode"


@pytest.mark.parametrize("path", POSTGIS_SOURCES, ids=_rel)
def test_postgis_sink_never_reprojects(path: Path) -> None:
    text = path.read_text(encoding="utf-8").lower()
    assert "st_transform" not in text, f"{_rel(path)} reprojects with ST_Transform"


@pytest.mark.parametrize("path", SOURCES, ids=_rel)
def test_tables_are_created_with_an_explicit_schema(path: Path) -> None:
    for stmt in ast.walk(_tree(path)):
        if not isinstance(stmt, ast.Assign | ast.Expr) or "createIfNotExists" not in _attr_names(
            stmt
        ):
            continue
        schemas = [
            arg.id
            for call in ast.walk(stmt)
            if isinstance(call, ast.Call)
            and isinstance(call.func, ast.Attribute)
            and call.func.attr == "addColumns"
            for arg in call.args
            if isinstance(arg, ast.Name)
        ]
        assert schemas and all(name.endswith("_SCHEMA") for name in schemas), (
            f"{_rel(path)}:{stmt.lineno} creates a table without addColumns(<*_SCHEMA>)"
        )


@pytest.mark.parametrize("path", SOURCES, ids=_rel)
def test_merge_sources_are_checked_against_a_contract(path: Path) -> None:
    for func in ast.walk(_tree(path)):
        if not isinstance(func, ast.FunctionDef):
            continue
        runs_merge = any(
            isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute) and n.func.attr == "merge"
            for n in ast.walk(func)
        )
        if runs_merge:
            calls = {
                n.func.id
                for n in ast.walk(func)
                if isinstance(n, ast.Call) and isinstance(n.func, ast.Name)
            }
            assert "assert_columns_match" in calls, (
                f"{_rel(path)}:{func.name} runs a MERGE without assert_columns_match"
            )
