"""DuckDB zero-copy reads of Gold on RustFS, plus written-table contracts on RustFS.

1. Kafka -> Bronze -> Silver + DLQ -> Gold, with every Delta table under
   ``_it/<run_id>/`` in RustFS.
2. Every written table matches its contract exactly: the Spark read schema and the
   schema persisted in ``_delta_log``.
3. DuckDB reads ``s3://`` on RustFS, configured with ``CREATE SECRET`` from the
   ``RUSTFS_*`` / ``AWS_REGION`` settings. It returns the logical column names, and
   its rows and aggregates match Spark exactly.
4. Zero copy: the run's objects, including every key, size and ETag, are identical
   before and after the DuckDB reads. No ``metadata/`` (Iceberg) object exists.
"""

from __future__ import annotations

import json
from typing import Any

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType
from unit.contract_support import assert_schema_matches, delta_log_schema
from unit.duckdb_support import (
    create_rustfs_secret,
    delta_extension_version,
    duckdb_connect,
    duckdb_describe,
    duckdb_gold_aggregates,
    duckdb_gold_rows,
    duckdb_scanned_files,
    duckdb_uri,
    expected_duckdb_describe,
    relative_file,
    spark_gold_aggregates,
    spark_gold_rows,
)

from telemetry_lakehouse.bronze.ingest import run_bronze_ingest
from telemetry_lakehouse.contracts import (
    BRONZE_SCHEMA,
    DLQ_SCHEMA,
    GOLD_SCHEMA,
    SILVER_SCHEMA,
)
from telemetry_lakehouse.gold.config import GoldSettings
from telemetry_lakehouse.gold.pipeline import run_gold_pipeline
from telemetry_lakehouse.silver.config import SilverSettings
from telemetry_lakehouse.silver.pipeline import run_silver_pipeline
from telemetry_lakehouse.storage import TableLayout, checkpoint_path

from .support import IntegrationRun, produce_messages

pytestmark = pytest.mark.integration

STREAM_TIMEOUT_S = 300

BOURNE = (41.7405, -70.5989)
LONDON = (51.5074, -0.1278)


def _reading(
    i: int,
    hour: int,
    device_type: str,
    where: tuple[float, float],
    metrics: dict[str, float],
) -> str:
    return json.dumps(
        {
            "schema_version": "1.0",
            "event_id": f"evt_duckdb_it_{i:04d}",
            "device_id": f"{device_type}-{i % 3:03d}",
            "device_type": device_type,
            "event_timestamp": f"2026-12-20T{hour:02d}:{(i * 7) % 60:02d}:00.000Z",
            "latitude": where[0],
            "longitude": where[1],
            "battery_pct": 70.0 + i * 1.25,
            "signal_rssi_dbm": -70 - i,
            "metrics": metrics,
        }
    )


MESSAGES: list[tuple[str, str | None]] = [
    ("k0", _reading(0, 14, "weather_station", BOURNE, {"temperature_c": 1.5, "humidity_pct": 70.0})),
    ("k1", _reading(1, 14, "weather_station", BOURNE, {"temperature_c": -2.25})),
    ("k2", _reading(2, 15, "weather_station", BOURNE, {"wind_speed_mps": 11.5})),
    ("k3", _reading(3, 14, "buoy", LONDON, {})),  # every metric NULL
    ("k4", _reading(4, 16, "buoy", LONDON, {"pressure_hpa": 1009.5})),
    ("k5", '{ "device_id": "broken", '),  # malformed -> DLQ
]  # fmt: skip


def _object_listing(s3: Any, bucket: str, prefix: str) -> dict[str, tuple[int, str]]:
    """key -> (size, ETag) for every object under ``prefix``."""
    listing: dict[str, tuple[int, str]] = {}
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            listing[obj["Key"]] = (int(obj["Size"]), str(obj["ETag"]))
    return listing


def _s3_commit_texts(s3: Any, bucket: str, table_prefix: str) -> list[str]:
    log = f"{table_prefix}/_delta_log/"
    keys = sorted(k for k in _object_listing(s3, bucket, log) if k.endswith(".json"))
    keys = [k for k in keys if "/" not in k.removeprefix(log)]  # skip _commits/ etc.
    return [s3.get_object(Bucket=bucket, Key=k)["Body"].read().decode("utf-8") for k in keys]


def test_duckdb_zero_copy_gold_read_on_rustfs(
    spark: SparkSession, integration_run: IntegrationRun, s3: Any
) -> None:
    run = integration_run
    bucket = run.settings.storage.rustfs_bucket
    run_prefix = f"_it/{run.run_id}"
    produce_messages(run.settings.kafka_bootstrap_servers, run.topic, MESSAGES)

    bronze = run_bronze_ingest(
        spark,
        run.settings,
        topic=run.topic,
        consumer_group=run.consumer_group,
        table_path=run.table_path,
        checkpoint_path=run.checkpoint_path,
        available_now=True,
    )
    assert bronze.awaitTermination(STREAM_TIMEOUT_S), "Bronze stream did not finish"
    assert bronze.exception() is None

    base = run.table_path.rsplit("/", 1)[0]  # s3a://<bucket>/_it/<run_id>
    paths = {name: f"{base}/{name}" for name in ("silver", "dlq", "gold")}
    paths["bronze"] = run.table_path

    silver_settings = SilverSettings.from_env()  # SPARK_CHECKPOINT_DIR patched to tmp_path
    silver = run_silver_pipeline(
        spark,
        silver_settings,
        bronze_path=paths["bronze"],
        silver_path=paths["silver"],
        dlq_path=paths["dlq"],
        checkpoint_path=checkpoint_path(silver_settings.storage, TableLayout.SILVER),
        available_now=True,
    )
    assert silver.awaitTermination(STREAM_TIMEOUT_S), "Silver stream did not finish"
    assert silver.exception() is None

    gold_settings = GoldSettings.from_env()
    gold = run_gold_pipeline(
        spark,
        gold_settings,
        silver_path=paths["silver"],
        gold_path=paths["gold"],
        checkpoint_path=checkpoint_path(gold_settings.storage, TableLayout.GOLD),
        available_now=True,
    )
    assert gold.awaitTermination(STREAM_TIMEOUT_S), "Gold stream did not finish"
    assert gold.exception() is None

    # --- Written-table contracts on RustFS: Spark read + persisted _delta_log ---
    contracts: dict[str, StructType] = {
        "bronze": BRONZE_SCHEMA,
        "silver": SILVER_SCHEMA,
        "dlq": DLQ_SCHEMA,
        "gold": GOLD_SCHEMA,
    }
    for name, contract in contracts.items():
        table = spark.read.format("delta").load(paths[name])
        assert_schema_matches(table.schema, contract, what=f"{name} on RustFS (Spark read)")
        persisted = delta_log_schema(_s3_commit_texts(s3, bucket, f"{run_prefix}/{name}"))
        assert_schema_matches(persisted, contract, what=f"{name} on RustFS (_delta_log)")
    assert spark.read.format("delta").load(paths["dlq"]).count() == 1

    # --- DuckDB zero-copy read of Gold ---
    before = _object_listing(s3, bucket, f"{run_prefix}/")
    con = duckdb_connect()
    assert delta_extension_version(con)
    create_rustfs_secret(con, run.settings.storage)
    uri = duckdb_uri(paths["gold"])
    assert uri.startswith("s3://")

    assert duckdb_describe(con, uri) == expected_duckdb_describe()

    spark_rows = spark_gold_rows(spark, paths["gold"])
    # (station, 14h), (station, 15h), (buoy, 14h), (buoy, 16h)
    assert len(spark_rows) == 4
    assert duckdb_gold_rows(con, uri) == spark_rows
    assert duckdb_gold_aggregates(con, uri) == spark_gold_aggregates(spark, paths["gold"])

    spark_files = spark.read.format("delta").load(paths["gold"]).inputFiles()
    active = {relative_file(f, paths["gold"]) for f in spark_files}
    assert {relative_file(f, uri) for f in duckdb_scanned_files(con, uri)} == active
    con.close()

    after = _object_listing(s3, bucket, f"{run_prefix}/")
    assert after == before, "DuckDB read added, changed or removed objects"
    assert not [k for k in after if k.startswith(f"{run_prefix}/gold/metadata/")]
