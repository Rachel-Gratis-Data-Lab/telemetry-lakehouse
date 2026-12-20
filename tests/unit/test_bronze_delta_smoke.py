"""Local Delta smoke: real streaming write with ``trigger(availableNow=True)``.

A Parquet directory of Kafka-shaped rows stands in for the Kafka source, so the
full Bronze transform + Delta streaming sink runs without any broker.
"""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession

from telemetry_lakehouse.bronze.ingest import (
    ensure_bronze_table,
    transform_to_bronze,
    write_bronze_stream,
)
from telemetry_lakehouse.bronze.schema import BRONZE_SCHEMA, KAFKA_SOURCE_SCHEMA

KafkaRow = tuple[bytes | None, bytes | None]
KafkaDfFactory = Callable[..., DataFrame]

STREAM_TIMEOUT_S = 180


def _run_bronze_stream(
    spark: SparkSession, kafka_df: KafkaDfFactory, rows: list[KafkaRow], tmp_path: Path
) -> str:
    src = str(tmp_path / "kafka_src")
    table = str(tmp_path / "bronze")
    checkpoint = str(tmp_path / "checkpoints" / "bronze")

    kafka_df(rows).write.parquet(src)
    stream = spark.readStream.schema(KAFKA_SOURCE_SCHEMA).parquet(src)

    ensure_bronze_table(spark, table)
    query = write_bronze_stream(
        transform_to_bronze(stream), table, checkpoint, available_now=True
    )
    finished = query.awaitTermination(STREAM_TIMEOUT_S)
    assert finished, "availableNow stream did not terminate"
    assert query.exception() is None
    return table


def test_bronze_stream_appends_valid_and_malformed(
    spark: SparkSession, kafka_df: KafkaDfFactory, payloads: dict[str, str], tmp_path: Path
) -> None:
    rows: list[KafkaRow] = [
        (b"stn-bourne-0042", payloads["v1"].encode("utf-8")),
        (b"stn-001", payloads["malformed"].encode("utf-8")),
    ]
    table = _run_bronze_stream(spark, kafka_df, rows, tmp_path)

    delta_log = Path(table) / "_delta_log"
    assert delta_log.is_dir()
    assert (delta_log / "00000000000000000000.json").is_file()
    assert DeltaTable.isDeltaTable(spark, table)

    out = spark.read.format("delta").load(table)
    assert out.schema == BRONZE_SCHEMA
    assert out.count() == len(rows)
    stored = {r.raw_payload for r in out.select("raw_payload").collect()}
    assert stored == {payloads["v1"], payloads["malformed"]}

    history = DeltaTable.forPath(spark, table).history().collect()
    operations = [h.operation for h in history]
    assert "STREAMING UPDATE" in operations
    streaming = [h for h in history if h.operation == "STREAMING UPDATE"]
    assert all(h.operationParameters.get("outputMode") == "Append" for h in streaming)
    assert not any(
        h.operation == "WRITE" and h.operationParameters.get("mode") == "Overwrite"
        for h in history
    )


def test_v2_payload_adds_no_columns(
    spark: SparkSession, kafka_df: KafkaDfFactory, payloads: dict[str, str], tmp_path: Path
) -> None:
    rows: list[KafkaRow] = [
        (b"stn-bourne-0042", payloads["v1"].encode("utf-8")),
        (b"stn-bourne-0042", payloads["v2"].encode("utf-8")),
    ]
    table = _run_bronze_stream(spark, kafka_df, rows, tmp_path)

    out = spark.read.format("delta").load(table)
    assert out.columns == [f.name for f in BRONZE_SCHEMA.fields]
    assert "firmware_version" not in out.columns
    assert "precipitation_mm" not in out.columns

    v2_rows = [
        r.raw_payload
        for r in out.collect()
        if r.raw_payload is not None and '"schema_version": "2.0"' in r.raw_payload
    ]
    assert v2_rows == [payloads["v2"]]
    assert '"firmware_version": "2.4.1"' in v2_rows[0]
