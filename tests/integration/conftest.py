"""Fixtures for live-stack integration tests (docker compose: kafka + rustfs + postgres).

Run with:
    docker compose up -d --wait kafka rustfs postgres
    set -a && source .env && set +a
    pytest -m integration

Every test gets an isolated Kafka topic, consumer group, RustFS prefix and
local checkpoint directory, all removed on teardown. PostGIS tests also get
their own PostgreSQL schema ``it_<run_id>``, dropped on teardown.
"""

from __future__ import annotations

import uuid
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import boto3
import psycopg
import pytest
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError
from confluent_kafka import KafkaException
from confluent_kafka.admin import AdminClient, NewTopic
from psycopg import sql
from pyspark.sql import SparkSession

from telemetry_lakehouse.bronze.config import BronzeSettings
from telemetry_lakehouse.bronze.session import build_spark_session
from telemetry_lakehouse.gold.postgis.config import PostgresSettings, connect
from telemetry_lakehouse.storage import TableLayout, checkpoint_path, table_path

from .support import TEST_TOPIC_PARTITIONS, IntegrationRun

ADMIN_TIMEOUT_S = 30.0


@pytest.fixture(scope="session")
def settings() -> BronzeSettings:
    try:
        return BronzeSettings.from_env()
    except ValueError as exc:
        pytest.fail(f"{exc}. Load .env first: `set -a && source .env && set +a`.")


@pytest.fixture(scope="session")
def kafka_admin(settings: BronzeSettings) -> AdminClient:
    admin = AdminClient({"bootstrap.servers": settings.kafka_bootstrap_servers})
    try:
        admin.list_topics(timeout=10)
    except KafkaException as exc:
        pytest.fail(
            f"Kafka unreachable at {settings.kafka_bootstrap_servers}: {exc}. "
            "Is `docker compose up -d kafka` running?"
        )
    return admin


@pytest.fixture(scope="session")
def s3(settings: BronzeSettings) -> Any:
    store = settings.storage
    client = boto3.client(
        "s3",
        endpoint_url=store.rustfs_endpoint,
        aws_access_key_id=store.rustfs_access_key.get_secret_value(),
        aws_secret_access_key=store.rustfs_secret_key.get_secret_value(),
        region_name=store.aws_region,
        config=Config(s3={"addressing_style": "path"}, retries={"max_attempts": 3}),
    )
    try:
        client.head_bucket(Bucket=store.rustfs_bucket)
    except ClientError as exc:
        if exc.response.get("Error", {}).get("Code") in {"404", "NoSuchBucket", "NotFound"}:
            client.create_bucket(Bucket=store.rustfs_bucket)
        else:
            pytest.fail(f"RustFS bucket check failed: {exc}")
    except BotoCoreError as exc:
        pytest.fail(
            f"RustFS unreachable at {store.rustfs_endpoint}: {exc}. "
            "Is `docker compose up -d rustfs` running?"
        )
    return client


@pytest.fixture(scope="session")
def spark(settings: BronzeSettings) -> Iterator[SparkSession]:
    session = build_spark_session(
        settings,
        app_name="telemetry-lakehouse-integration",
        extra_conf={
            "spark.sql.shuffle.partitions": "2",
            "spark.ui.enabled": "false",
            "spark.sql.session.timeZone": "UTC",
        },
    )
    yield session
    session.stop()


def _delete_prefix(s3: Any, bucket: str, prefix: str) -> None:
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        objects = [{"Key": obj["Key"]} for obj in page.get("Contents", [])]
        # delete_objects accepts at most 1000 keys; list pages are <= 1000.
        if objects:
            s3.delete_objects(Bucket=bucket, Delete={"Objects": objects, "Quiet": True})


@pytest.fixture()
def integration_run(
    kafka_admin: AdminClient,
    s3: Any,
    spark: SparkSession,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> Iterator[IntegrationRun]:
    run_id = uuid.uuid4().hex[:8]
    topic = f"telemetry.it.{run_id}"
    s3_prefix = f"_it/{run_id}/"

    # Prove checkpoint wiring flows from SPARK_CHECKPOINT_DIR.
    monkeypatch.setenv("SPARK_CHECKPOINT_DIR", str(tmp_path / "checkpoints"))
    run_settings = BronzeSettings.from_env()

    futures = kafka_admin.create_topics(
        [NewTopic(topic, num_partitions=TEST_TOPIC_PARTITIONS, replication_factor=1)]
    )
    futures[topic].result(ADMIN_TIMEOUT_S)

    run = IntegrationRun(
        run_id=run_id,
        settings=run_settings,
        topic=topic,
        consumer_group=f"bronze-it-{run_id}",
        table_path=table_path(run_settings.storage, f"{s3_prefix}bronze"),
        checkpoint_path=checkpoint_path(run_settings.storage, TableLayout.BRONZE),
    )
    try:
        yield run
    finally:
        for query in spark.streams.active:
            query.stop()
        try:
            kafka_admin.delete_topics([topic])[topic].result(ADMIN_TIMEOUT_S)
        finally:
            _delete_prefix(s3, run_settings.storage.rustfs_bucket, s3_prefix)
        # Checkpoint lives under tmp_path; pytest removes it.


@pytest.fixture(scope="session")
def postgres_settings() -> PostgresSettings:
    """Live ``telemetry-postgres`` settings; fails with a hint if unset or unreachable."""
    try:
        settings = PostgresSettings.from_env()
    except ValueError as exc:
        pytest.fail(f"{exc}. Load .env first: `set -a && source .env && set +a`.")
    try:
        with connect(settings) as conn:
            row = conn.execute(
                "SELECT default_version FROM pg_available_extensions WHERE name = 'postgis'"
            ).fetchone()
    except psycopg.OperationalError as exc:
        pytest.fail(
            f"PostgreSQL unreachable at {settings.host}:{settings.port}: {exc}. "
            "Is `docker compose up -d postgres` running?"
        )
    if row is None:
        pytest.fail("PostGIS is not available in this PostgreSQL (expected postgis/postgis image)")
    return settings


@pytest.fixture()
def pg_schema(postgres_settings: PostgresSettings) -> Iterator[str]:
    """An isolated PostgreSQL schema ``it_<run_id>``, dropped (CASCADE) on teardown."""
    schema = f"it_{uuid.uuid4().hex[:8]}"
    try:
        yield schema
    finally:
        with connect(postgres_settings) as conn:
            conn.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(schema)))
