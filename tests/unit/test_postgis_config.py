"""PostGIS sink settings: env wiring, fail-fast validation, secret handling (no containers)."""

from __future__ import annotations

import pytest
from pydantic import ValidationError

from telemetry_lakehouse.gold.config import GoldSettings
from telemetry_lakehouse.gold.postgis.config import (
    POSTGIS_CHECKPOINT,
    POSTGRES_ENV_FIELDS,
    REQUIRED_ENV,
    PostgisSinkSettings,
    PostgresSettings,
)
from telemetry_lakehouse.storage import checkpoint_path

from .sentinels import GOLD_ENV, POSTGIS_ENV, POSTGRES_ENV, SECRET_VALUES


def test_sentinel_env_covers_every_postgres_var() -> None:
    assert set(POSTGRES_ENV) == set(POSTGRES_ENV_FIELDS)
    assert set(POSTGIS_ENV) == set(REQUIRED_ENV)


def test_postgres_settings_from_env() -> None:
    settings = PostgresSettings.from_env(POSTGRES_ENV)
    assert (settings.host, settings.port, settings.dbname, settings.user) == (
        "sentinel-postgres",
        15432,
        "sentinel_db",
        "sentinel_user",
    )
    assert settings.password.get_secret_value() == "sentinel-pg-password"


def test_connection_kwargs_are_keywords_not_a_url() -> None:
    kwargs = PostgresSettings.from_env(POSTGRES_ENV).connection_kwargs()
    assert kwargs["host"] == "sentinel-postgres"
    assert kwargs["port"] == 15432
    assert kwargs["dbname"] == "sentinel_db"
    assert kwargs["user"] == "sentinel_user"
    assert kwargs["password"] == "sentinel-pg-password"
    assert kwargs["application_name"] == "telemetry-postgis"
    assert all("://" not in str(v) for v in kwargs.values())


def test_sink_settings_compose_gold_and_postgres() -> None:
    settings = PostgisSinkSettings.from_env(POSTGIS_ENV)
    assert settings.gold == GoldSettings.from_env(GOLD_ENV)
    assert settings.postgres == PostgresSettings.from_env(POSTGRES_ENV)
    assert (
        checkpoint_path(settings.gold.storage, POSTGIS_CHECKPOINT)
        == "/sentinel/checkpoints/gold/postgis_spatial"
    )


@pytest.mark.parametrize("missing", sorted(POSTGRES_ENV_FIELDS))
def test_each_missing_postgres_var_is_named(missing: str) -> None:
    env = {k: v for k, v in POSTGIS_ENV.items() if k != missing}
    with pytest.raises(ValueError, match=f"for PostGIS sink: {missing}$"):
        PostgisSinkSettings.from_env(env)


def test_every_missing_var_is_named_in_one_error() -> None:
    env = {**POSTGIS_ENV, "POSTGRES_HOST": "  ", "SPARK_MASTER": ""}
    env.pop("POSTGRES_PASSWORD")
    with pytest.raises(ValueError) as excinfo:
        PostgisSinkSettings.from_env(env)
    message = str(excinfo.value)
    for name in ("SPARK_MASTER", "POSTGRES_HOST", "POSTGRES_PASSWORD"):
        assert name in message


@pytest.mark.parametrize("port", ["0", "70000", "-1", "abc", "54.32"])
def test_invalid_port_is_rejected(port: str) -> None:
    with pytest.raises(ValidationError):
        PostgresSettings.from_env({**POSTGRES_ENV, "POSTGRES_PORT": port})


def test_unknown_fields_are_rejected() -> None:
    with pytest.raises(ValidationError):
        PostgresSettings.model_validate(
            {"host": "h", "port": 1, "dbname": "d", "user": "u", "password": "p", "sslmode": "x"}
        )


def test_password_hidden_from_repr() -> None:
    settings = PostgisSinkSettings.from_env(POSTGIS_ENV)
    rendered = repr(settings) + str(settings) + repr(settings.postgres) + str(settings.postgres)
    for secret in SECRET_VALUES:
        assert secret not in rendered
