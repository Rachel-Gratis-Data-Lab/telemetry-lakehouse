"""Sentinel environment values for config tests (never real endpoints or secrets)."""

from __future__ import annotations

STORAGE_ENV: dict[str, str] = {
    "RUSTFS_ENDPOINT": "http://sentinel-rustfs:1234",
    "RUSTFS_ACCESS_KEY": "sentinel-access-key",
    "RUSTFS_SECRET_KEY": "sentinel-secret-key",
    "RUSTFS_BUCKET": "sentinel-bucket",
    "AWS_REGION": "sentinel-region-1",
    "SPARK_CHECKPOINT_DIR": "/sentinel/checkpoints",
}

BRONZE_ENV: dict[str, str] = {
    **STORAGE_ENV,
    "KAFKA_BOOTSTRAP_SERVERS": "sentinel-kafka:19092",
    "KAFKA_TELEMETRY_TOPIC": "sentinel.topic",
    "KAFKA_CONSUMER_GROUP": "sentinel-group",
    "KAFKA_MAX_OFFSETS_PER_TRIGGER": "777",
    "SPARK_MASTER": "local[2]",
}

SILVER_ENV: dict[str, str] = {
    **STORAGE_ENV,
    "SPARK_MASTER": "local[2]",
    "SPARK_MAX_FILES_PER_TRIGGER": "10",
}

GOLD_ENV: dict[str, str] = {
    **STORAGE_ENV,
    "SPARK_MASTER": "local[2]",
    "SPARK_MAX_FILES_PER_TRIGGER": "10",
}

POSTGRES_ENV: dict[str, str] = {
    "POSTGRES_HOST": "sentinel-postgres",
    "POSTGRES_PORT": "15432",
    "POSTGRES_DB": "sentinel_db",
    "POSTGRES_USER": "sentinel_user",
    "POSTGRES_PASSWORD": "sentinel-pg-password",
}

POSTGIS_ENV: dict[str, str] = {**GOLD_ENV, **POSTGRES_ENV}

SECRET_VALUES: tuple[str, ...] = (
    "sentinel-access-key",
    "sentinel-secret-key",
    "sentinel-pg-password",
)
