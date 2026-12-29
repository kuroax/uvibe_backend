"""Typed settings for the application's implemented capabilities."""

from pathlib import Path
from typing import Literal, Self

from pydantic import Field, SecretStr, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from uvibe.pilot_media import PilotProcessingProfile


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="UVIBE_",
        frozen=True,
        hide_input_in_errors=True,
    )

    environment: Literal["local", "test", "production"] = "production"
    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"] = "INFO"

    trusted_jobs: bool = False
    database_host: str = "db"
    database_port: int = Field(default=5432, ge=1, le=65535)
    database_name: str = "uvibe"
    database_password: SecretStr | None = None
    storage_root: Path = Path("/state")
    artifact_max_bytes: int | None = Field(
        default=None,
        ge=PilotProcessingProfile.LOCAL_WEBM_4S.limits.output_bytes,
        le=PilotProcessingProfile.YOUTUBE_WEBM.limits.output_bytes,
    )
    max_reserved_attempts: int = Field(default=128, ge=2, le=4096)
    max_reserved_bytes: int = Field(default=16 * 1024**2, ge=128 * 1024, le=512 * 1024**2)
    storage_headroom_bytes: int = Field(default=64 * 1024**2, ge=0, le=16 * 1024**3)
    max_attempts: int = Field(default=3, ge=1, le=5)
    lease_seconds: int = Field(default=20, ge=8, le=300)
    execution_seconds: int = Field(default=15, ge=1, le=120)
    retention_seconds: int = Field(default=3600, ge=0, le=604800)
    artifact_availability_seconds: int = Field(default=86400, ge=1, le=365 * 86400)

    @model_validator(mode="after")
    def validate_runtime(self) -> Self:
        if self.trusted_jobs and self.environment != "local":
            raise ValueError("trusted jobs require local mode")
        if self.database_password is not None and not self.database_password.get_secret_value():
            raise ValueError("database password cannot be empty")
        if self.trusted_jobs and self.database_password is None:
            raise ValueError("trusted jobs require a database password")
        if not self.storage_root.is_absolute():
            raise ValueError("storage root must be absolute")
        if self.artifact_max_bytes is not None:
            if not self.trusted_jobs:
                raise ValueError("custom artifact limits require local workloads")
            if self.max_reserved_bytes < 2 * self.artifact_max_bytes:
                raise ValueError("artifact storage budget must cover two copies")
        return self
