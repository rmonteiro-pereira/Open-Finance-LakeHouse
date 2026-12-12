"""Environment settings isolated from private research credentials."""

from typing import Literal

from pydantic import Field, SecretStr, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

MINIMUM_PEPPER_BYTES = 32


class DatabaseSettings(BaseSettings):
    """Load only the connection setting needed by migrations."""

    model_config = SettingsConfigDict(
        env_prefix="OFL_CRUZEIRO_", extra="ignore", hide_input_in_errors=True
    )
    database_url: SecretStr = SecretStr("postgresql:///cruzeiro")


class CruzeiroSettings(DatabaseSettings):
    """Load Cruzeiro credentials and reject an unusable server pepper."""

    model_config = SettingsConfigDict(
        env_prefix="OFL_CRUZEIRO_", extra="ignore", hide_input_in_errors=True
    )
    key_pepper: SecretStr
    environment: Literal["dev", "live"] = "dev"
    first_owner_subject: str = Field(min_length=1)

    @field_validator("key_pepper")
    @classmethod
    def validate_pepper(cls, value: SecretStr) -> SecretStr:
        """Require at least 32 bytes without exposing the supplied value."""
        if len(value.get_secret_value().encode()) < MINIMUM_PEPPER_BYTES:
            raise ValueError("key pepper must contain at least 32 bytes")
        return value
