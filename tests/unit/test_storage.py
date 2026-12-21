"""Shared storage settings: env wiring, S3A conf, layout paths, nothing hardcoded."""

from __future__ import annotations

import ast
from pathlib import Path

import pytest

import telemetry_lakehouse
from telemetry_lakehouse.storage import (
    STORAGE_ENV_FIELDS,
    StorageSettings,
    TableLayout,
    checkpoint_path,
    delta_s3a_spark_conf,
    require_env,
    s3a_packages,
    table_path,
)

from .sentinels import SECRET_VALUES, STORAGE_ENV

PACKAGE_DIR = Path(telemetry_lakehouse.__file__).parent


@pytest.fixture()
def storage() -> StorageSettings:
    return StorageSettings.from_values(require_env(STORAGE_ENV_FIELDS, STORAGE_ENV, purpose="t"))


def test_sentinel_env_covers_every_storage_var() -> None:
    assert set(STORAGE_ENV) == set(STORAGE_ENV_FIELDS)


def test_require_env_reads_os_environ_and_strips(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("RUSTFS_BUCKET", "  padded-bucket  ")
    assert require_env(["RUSTFS_BUCKET"], purpose="t") == {"RUSTFS_BUCKET": "padded-bucket"}


def test_require_env_names_every_missing_or_blank_var() -> None:
    env = {"RUSTFS_ENDPOINT": "http://x", "RUSTFS_BUCKET": "   "}
    with pytest.raises(ValueError, match="for widget: RUSTFS_BUCKET, AWS_REGION"):
        require_env(["RUSTFS_ENDPOINT", "RUSTFS_BUCKET", "AWS_REGION"], env, purpose="widget")


def test_spark_conf_wires_rustfs(storage: StorageSettings) -> None:
    conf = delta_s3a_spark_conf(storage)
    assert conf["spark.hadoop.fs.s3a.endpoint"] == "http://sentinel-rustfs:1234"
    assert conf["spark.hadoop.fs.s3a.path.style.access"] == "true"
    assert conf["spark.hadoop.fs.s3a.connection.ssl.enabled"] == "false"
    assert conf["spark.hadoop.fs.s3a.endpoint.region"] == "sentinel-region-1"
    assert conf["spark.hadoop.fs.s3a.access.key"] == "sentinel-access-key"
    assert conf["spark.hadoop.fs.s3a.secret.key"] == "sentinel-secret-key"
    assert conf["spark.sql.extensions"] == "io.delta.sql.DeltaSparkSessionExtension"
    assert conf["spark.databricks.delta.schema.autoMerge.enabled"] == "false"


def test_https_endpoint_enables_ssl() -> None:
    env = {**STORAGE_ENV, "RUSTFS_ENDPOINT": "https://sentinel-rustfs:1234"}
    conf = delta_s3a_spark_conf(StorageSettings.from_values(env))
    assert conf["spark.hadoop.fs.s3a.connection.ssl.enabled"] == "true"


def test_layout_paths(storage: StorageSettings) -> None:
    assert table_path(storage, TableLayout.BRONZE) == "s3a://sentinel-bucket/bronze/telemetry_raw"
    assert table_path(storage, TableLayout.SILVER) == "s3a://sentinel-bucket/silver/telemetry"
    assert table_path(storage, TableLayout.DLQ) == "s3a://sentinel-bucket/dlq/telemetry"
    assert table_path(storage, "/_it/abc/bronze/") == "s3a://sentinel-bucket/_it/abc/bronze"
    assert checkpoint_path(storage, TableLayout.SILVER) == "/sentinel/checkpoints/silver/telemetry"
    assert table_path(storage, TableLayout.GOLD) == "s3a://sentinel-bucket/gold/telemetry_hourly"
    assert (
        checkpoint_path(storage, TableLayout.GOLD) == "/sentinel/checkpoints/gold/telemetry_hourly"
    )


def test_s3a_package_is_hadoop_aws() -> None:
    assert s3a_packages() == ["org.apache.hadoop:hadoop-aws:3.3.4"]


def test_secrets_hidden_from_repr(storage: StorageSettings) -> None:
    rendered = repr(storage) + str(storage)
    for secret in SECRET_VALUES:
        assert secret not in rendered


def _string_constants(path: Path) -> set[str]:
    tree = ast.parse(path.read_text(encoding="utf-8"))
    return {
        node.value
        for node in ast.walk(tree)
        if isinstance(node, ast.Constant) and isinstance(node.value, str)
    }


def test_no_hardcoded_credentials_or_endpoints_in_package_source() -> None:
    forbidden_exact = {"test", "rustfsadmin", "telemetry-lakehouse", "telemetry.raw"}
    forbidden_substrings = ("rustfsadmin", "localhost", "127.0.0.1", ":9000", ":9092")
    sources = sorted(PACKAGE_DIR.rglob("*.py"))
    assert len(sources) > 5, "package sources not found"
    for path in sources:
        name = path.relative_to(PACKAGE_DIR)
        constants = _string_constants(path)
        assert not constants & forbidden_exact, f"{name}: {constants & forbidden_exact}"
        for literal in constants:
            for bad in forbidden_substrings:
                assert bad not in literal, f"{name}: hardcoded {bad!r} in {literal!r}"
