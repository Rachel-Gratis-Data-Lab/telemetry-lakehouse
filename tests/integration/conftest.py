"""Fixtures for live-stack integration tests (docker compose: kafka + rustfs).

Run with:
    docker compose up -d kafka rustfs-init rustfs
    set -a && source .env && set +a
    pytest -m integration

Every test gets an isolated Kafka topic, consumer group, RustFS prefix and
local checkpoint directory, all removed on teardown.
"""

from __future__ import annotations

import uuid
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import boto3
import pytest
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError
from confluent_kafka import KafkaException
from confluent_kafka.admin import AdminClient, NewTopic
from pyspark.sql import SparkSession

from telemetry_lakehouse.bronze.config import BronzeSettings
from telemetry_lakehouse.bronze.session import build_spark_session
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
