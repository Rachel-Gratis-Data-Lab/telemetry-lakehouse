"""Environment-driven configuration for the PostGIS spatial sink.

``PostgresSettings`` reads the ``POSTGRES_*`` variables already in ``.env``.
``PostgisSinkSettings`` adds them to ``GoldSettings`` (storage, Spark master,
``SPARK_MAX_FILES_PER_TRIGGER``), because the sink streams the same Silver
change feed as Gold. Every variable is required: a missing or blank one is a
hard error naming it, and the password is only ever held as ``SecretStr``.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

import psycopg
from pydantic import BaseModel, ConfigDict, Field, SecretStr

from telemetry_lakehouse.gold.config import REQUIRED_ENV as GOLD_REQUIRED_ENV
from telemetry_lakehouse.gold.config import GoldSettings
from telemetry_lakehouse.storage import require_env

# Env var name -> PostgresSettings field name.
POSTGRES_ENV_FIELDS: dict[str, str] = {
    "POSTGRES_HOST": "host",
    "POSTGRES_PORT": "port",
    "POSTGRES_DB": "dbname",
    "POSTGRES_USER": "user",
    "POSTGRES_PASSWORD": "password",
}

# Every variable the PostGIS sink job requires.
REQUIRED_ENV: tuple[str, ...] = (*GOLD_REQUIRED_ENV, *POSTGRES_ENV_FIELDS)

# Streaming checkpoint subdirectory under SPARK_CHECKPOINT_DIR.
POSTGIS_CHECKPOINT = "gold/postgis_spatial"

APPLICATION_NAME = "telemetry-postgis"
CONNECT_TIMEOUT_S = 10


class PostgresSettings(BaseModel):
    """Validated, immutable PostgreSQL connection settings."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    host: str = Field(min_length=1)
    port: int = Field(ge=1, le=65535)
    dbname: str = Field(min_length=1)
    user: str = Field(min_length=1)
    password: SecretStr

    @classmethod
    def from_values(cls, values: Mapping[str, str]) -> PostgresSettings:
        """Build from an env-var-name -> value mapping (e.g. ``require_env`` output)."""
        return cls.model_validate(
            {field: values[name] for name, field in POSTGRES_ENV_FIELDS.items()}
        )

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> PostgresSettings:
        """Build from ``env`` (defaults to ``os.environ``); names every missing variable."""
        return cls.from_values(require_env(POSTGRES_ENV_FIELDS, env, purpose="PostgreSQL"))

    def connection_kwargs(self) -> dict[str, Any]:
        """Keyword arguments for ``psycopg.connect``.

        Passed as keywords, never as a URL, so the password is not embedded in a
        string that could be logged.
        """
        return {
            "host": self.host,
            "port": self.port,
            "dbname": self.dbname,
            "user": self.user,
            "password": self.password.get_secret_value(),
            "application_name": APPLICATION_NAME,
            "connect_timeout": CONNECT_TIMEOUT_S,
        }


def connect(settings: PostgresSettings) -> psycopg.Connection[tuple[Any, ...]]:
    """Open a new PostgreSQL connection (autocommit off; use it as a context manager)."""
    return psycopg.connect(**settings.connection_kwargs())


class PostgisSinkSettings(BaseModel):
    """Validated, immutable runtime settings for the PostGIS sink job."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    gold: GoldSettings
    postgres: PostgresSettings

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> PostgisSinkSettings:
        """Build settings from ``env`` (defaults to ``os.environ``).

        Raises ``ValueError`` naming every missing or empty variable, across both
        the Gold and the PostgreSQL groups, in one message.
        """
        values = require_env(REQUIRED_ENV, env, purpose="PostGIS sink")
        return cls(gold=GoldSettings.from_env(values), postgres=PostgresSettings.from_values(values))
