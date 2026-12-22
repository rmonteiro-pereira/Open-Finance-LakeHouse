"""Environment settings isolated from private research credentials."""

from typing import Literal
from urllib.parse import urlsplit

from pydantic import SecretStr, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from .identity import identity_url
from .snapshot_contract import snapshot_read_url, snapshot_url

MINIMUM_PEPPER_BYTES = 32


class DatabaseSettings(BaseSettings):
    """Load only the connection setting needed by migrations."""

    model_config = SettingsConfigDict(
        env_prefix="OFL_CRUZEIRO_", extra="ignore", hide_input_in_errors=True
    )
    database_url: SecretStr = SecretStr("postgresql:///cruzeiro")


def optional_snapshot_read_url(value: str | None) -> str | None:
    """Check the read address only when one is set."""
    return None if value is None else snapshot_read_url(value)


class SnapshotSettings(BaseSettings):
    """Load the snapshot addresses without requiring database credentials.

    `snapshot_url` is the public address shown in download credits. `snapshot_read_url` is where the files
    are read from, when that is another address.
    """

    model_config = SettingsConfigDict(env_prefix="OFL_CRUZEIRO_", extra="ignore")
    snapshot_url: str
    snapshot_read_url: str | None = None

    _validate_snapshot_url = field_validator("snapshot_url")(snapshot_url)
    _validate_snapshot_read_url = field_validator("snapshot_read_url")(optional_snapshot_read_url)


class CruzeiroSettings(DatabaseSettings):
    """Load Cruzeiro credentials and reject an unusable server pepper."""

    model_config = SettingsConfigDict(
        env_prefix="OFL_CRUZEIRO_", extra="ignore", hide_input_in_errors=True
    )
    key_pepper: SecretStr
    environment: Literal["dev", "live"] = "dev"

    @field_validator("key_pepper")
    @classmethod
    def validate_pepper(cls, value: SecretStr) -> SecretStr:
        """Require at least 32 bytes without exposing the supplied value."""
        if len(value.get_secret_value().encode()) < MINIMUM_PEPPER_BYTES:
            raise ValueError("key pepper must contain at least 32 bytes")
        return value


class APISettings(CruzeiroSettings):
    """Configure the public API with optional browser identity endpoints."""

    snapshot_url: str
    snapshot_read_url: str | None = None
    issuer: str | None = None
    jwks_url: str | None = None
    public_origin: str | None = None

    _validate_snapshot_url = field_validator("snapshot_url")(snapshot_url)
    _validate_snapshot_read_url = field_validator("snapshot_read_url")(optional_snapshot_read_url)

    @model_validator(mode="after")
    def validate_account_settings(self):
        """Enable browser routes only with a complete explicit identity configuration."""
        endpoints = (self.issuer, self.jwks_url, self.public_origin)
        if any(value is not None for value in endpoints):
            if not all(endpoints):
                raise ValueError("account API requires issuer, JWKS and public origin")
            for endpoint in endpoints:
                identity_url(endpoint)
            if urlsplit(self.public_origin).path:
                raise ValueError("public origin must not have a path")
        return self


class IdentitySettings(BaseSettings):
    """Require both explicit realm endpoints for the admission identity boundary."""

    model_config = SettingsConfigDict(env_prefix="OFL_CRUZEIRO_", extra="ignore")
    issuer: str
    jwks_url: str

    @field_validator("issuer", "jwks_url")
    @classmethod
    def validate_identity_endpoint(cls, value: str) -> str:
        """Permit secure realm addresses and explicit local development endpoints."""
        return identity_url(value)
