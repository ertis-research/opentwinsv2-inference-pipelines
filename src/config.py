import logging
from typing import Any, Literal, Optional

from pydantic import Field, SecretStr, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

logger = logging.getLogger(__name__)

# Settings that describe the database. Blank or whitespace-only values count as unset.
_DATABASE_SETTINGS = (
    "DB_BACKEND",
    "SQLITE_PATH",
    "POSTGRES_HOST",
    "POSTGRES_PORT",
    "POSTGRES_DB",
    "POSTGRES_USER",
    "POSTGRES_PASSWORD",
)


class Settings(BaseSettings):
    """Settings read from environment variables and the local .env file.

    Validation errors name the setting but never echo its value (hide_input_in_errors),
    so a wrong POSTGRES_PASSWORD cannot leak into the logs.
    """

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        # Old .env files still hold keys such as DATABASE_URL: ignore them instead of failing.
        extra="ignore",
        # A blank value (for example "POSTGRES_HOST=") is the same as not setting it.
        env_ignore_empty=True,
        hide_input_in_errors=True,
    )

    # Default values for optional settings. These can be overridden by the .env file or environment variables.
    WORKER_IMAGE: str = "inference-pipelines-worker:latest"

    # Database. DB_BACKEND picks the engine; the POSTGRES_* settings are required only for "postgres".
    DB_BACKEND: Literal["sqlite", "postgres"] = "sqlite"
    SQLITE_PATH: str = "/data/inference-pipelines.db"
    POSTGRES_HOST: Optional[str] = None
    POSTGRES_PORT: int = Field(default=5432, ge=1, le=65535)
    POSTGRES_DB: Optional[str] = None
    POSTGRES_USER: Optional[str] = None
    POSTGRES_PASSWORD: Optional[SecretStr] = None

    # Removed setting. It is read only to warn that it no longer has any effect.
    DATABASE_URL: Optional[SecretStr] = Field(default=None, repr=False)

    # Required settings without default values. These must be provided in the .env file or as environment variables.
    KUBERNETES_NAMESPACE: str
    KAFKA_BROKERS: str
    THINGS_SERVICE_URL: str
    BENTLOY_SERVICE_URL: str

    @model_validator(mode="before")
    @classmethod
    def _drop_blank_database_settings(cls, data: Any) -> Any:
        if not isinstance(data, dict):
            return data
        cleaned = dict(data)
        for name in _DATABASE_SETTINGS:
            value = cleaned.get(name)
            if isinstance(value, str):
                if value.strip():
                    cleaned[name] = value.strip()
                else:
                    del cleaned[name]
        return cleaned

    @field_validator("DB_BACKEND", mode="before")
    @classmethod
    def _backend_is_case_insensitive(cls, value: Any) -> Any:
        return value.lower() if isinstance(value, str) else value

    @model_validator(mode="after")
    def _check_database_settings(self) -> "Settings":
        if self.DATABASE_URL is not None:
            logger.warning(
                "DATABASE_URL is set but ignored. Use DB_BACKEND and SQLITE_PATH (or the POSTGRES_* settings) instead."
            )
        if self.DB_BACKEND == "postgres":
            required = {
                "POSTGRES_HOST": self.POSTGRES_HOST,
                "POSTGRES_DB": self.POSTGRES_DB,
                "POSTGRES_USER": self.POSTGRES_USER,
                "POSTGRES_PASSWORD": self.POSTGRES_PASSWORD,
            }
            missing = [name for name, value in required.items() if value is None]
            if missing:
                raise ValueError(f"DB_BACKEND=postgres requires these settings: {', '.join(missing)}")
        return self


settings = Settings()
