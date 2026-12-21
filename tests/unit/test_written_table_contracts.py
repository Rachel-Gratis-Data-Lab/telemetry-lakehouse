"""Written tables match their contracts exactly (local Spark + Delta, no containers).

One module-scoped run writes Bronze -> Silver + DLQ -> Gold through the real
write paths:

- Bronze: the real transform and append stream, with a Parquet stand-in for Kafka;
- Silver and DLQ: the real Silver MERGEs;
- Gold: the real Gold change-feed MERGE.

Every table is then checked against ``contracts/schemas.py`` two ways, each
comparing names, order, types and nullability:

1. the schema Spark reads back;
2. the schema *persisted* in ``_delta_log`` (``metaData.schemaString``),
   independent of the Spark reader.

Any drift fails with a per-column report.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType

from telemetry_lakehouse.bronze.ingest import (
    ensure_bronze_table,
    transform_to_bronze,
    write_bronze_stream,
)
from telemetry_lakehouse.contracts import (
    BRONZE_SCHEMA,
    DLQ_SCHEMA,
    GOLD_SCHEMA,
    KAFKA_SOURCE_SCHEMA,
    SILVER_SCHEMA,
)

from .conftest import FIXED_KAFKA_TS, MALFORMED_JSON, V1_JSON, V2_JSON
from .contract_support import (
    COLUMN_MAPPING_PREFIX,
    assert_schema_matches,
    delta_log_schema,
    delta_log_schema_json,
    local_commit_texts,
)
from .gold_support import GoldPaths, run_gold
from .silver_support import SilverPaths, run_silver

STREAM_TIMEOUT_S = 180

# (key, payload): v1, v2, malformed JSON and a tombstone.
MESSAGES: list[tuple[bytes, str | None]] = [
    (b"stn-bourne-0042", V1_JSON),
    (b"stn-bourne-0042", V2_JSON),
    (b"stn-001", MALFORMED_JSON),
    (b"stn-002", None),
]


@dataclass(frozen=True)
class WrittenTables:
    bronze: str
    silver: str
    dlq: str
    gold: str

    def path(self, name: str) -> str:
        path: str = getattr(self, name)
        return path


CONTRACTS: dict[str, StructType] = {
    "bronze": BRONZE_SCHEMA,
    "silver": SILVER_SCHEMA,
    "dlq": DLQ_SCHEMA,
    "gold": GOLD_SCHEMA,
}


@pytest.fixture(scope="module")
def written(spark: SparkSession, tmp_path_factory: pytest.TempPathFactory) -> WrittenTables:
    root: Path = tmp_path_factory.mktemp("written_tables")
    silver_paths = SilverPaths.under(root)
    gold_paths = GoldPaths.under(root)

    # Bronze: real transform + append stream, Parquet stand-in for Kafka.
    source = str(root / "kafka_src")
    rows: list[tuple[Any, ...]] = [
        (key, None if payload is None else payload.encode("utf-8"), "telemetry.raw", 0, offset,
         FIXED_KAFKA_TS, 0)
        for offset, (key, payload) in enumerate(MESSAGES)
    ]  # fmt: skip
    spark.createDataFrame(rows, KAFKA_SOURCE_SCHEMA).write.parquet(source)
    ensure_bronze_table(spark, silver_paths.bronze)
    bronze = write_bronze_stream(
        transform_to_bronze(spark.readStream.schema(KAFKA_SOURCE_SCHEMA).parquet(source)),
        silver_paths.bronze,
        str(root / "checkpoints" / "bronze"),
        available_now=True,
    )
    assert bronze.awaitTermination(STREAM_TIMEOUT_S), "Bronze stream did not finish"
    assert bronze.exception() is None

    run_silver(spark, silver_paths)
    run_gold(spark, gold_paths)
    return WrittenTables(
        bronze=silver_paths.bronze,
        silver=silver_paths.silver,
        dlq=silver_paths.dlq,
        gold=gold_paths.gold,
    )


def test_every_table_received_rows(spark: SparkSession, written: WrittenTables) -> None:
    """The schemas below are checked on populated tables, not just freshly created ones."""
    counts = {
        name: spark.read.format("delta").load(written.path(name)).count() for name in CONTRACTS
    }
    assert counts == {"bronze": 4, "silver": 2, "dlq": 2, "gold": 1}


@pytest.mark.parametrize("name", list(CONTRACTS))
def test_spark_read_schema_matches_contract(
    spark: SparkSession, written: WrittenTables, name: str
) -> None:
    table = spark.read.format("delta").load(written.path(name))
    assert_schema_matches(table.schema, CONTRACTS[name], what=f"{name} (Spark read)")


@pytest.mark.parametrize("name", list(CONTRACTS))
def test_persisted_delta_log_schema_matches_contract(written: WrittenTables, name: str) -> None:
    persisted = delta_log_schema(local_commit_texts(written.path(name)))
    assert_schema_matches(persisted, CONTRACTS[name], what=f"{name} (_delta_log)")


def test_only_gold_persists_column_mapping(written: WrittenTables) -> None:
    """Gold's persisted fields carry name-mode mapping; the other layers have none."""
    gold = delta_log_schema_json(local_commit_texts(written.gold))
    physical: set[str] = set()
    for field in gold["fields"]:
        metadata = field["metadata"]
        assert isinstance(metadata.get(f"{COLUMN_MAPPING_PREFIX}id"), int), field["name"]
        name = metadata.get(f"{COLUMN_MAPPING_PREFIX}physicalName", "")
        assert name.startswith("col-") and name != field["name"], field["name"]
        physical.add(name)
    assert len(physical) == len(GOLD_SCHEMA.fields)

    for layer in ("bronze", "silver", "dlq"):
        schema = delta_log_schema_json(local_commit_texts(written.path(layer)))
        for field in schema["fields"]:
            assert not any(k.startswith(COLUMN_MAPPING_PREFIX) for k in field["metadata"]), (
                f"{layer}.{field['name']}"
            )
