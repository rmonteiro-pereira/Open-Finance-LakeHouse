"""Verify realm access tokens without trusting forwarded identity headers."""

import json
from http import HTTPStatus
from http.client import HTTPConnection, HTTPException, HTTPSConnection
from threading import Event, Lock
from time import monotonic
from urllib.parse import urlsplit

import jwt
from pydantic import BaseModel, ConfigDict, Field, ValidationError

from .snapshot_contract import SnapshotError
from .snapshot_http import DeadlineSocket

UNKNOWN_KEY_REFRESH_SECONDS = 60
KEY_MAX_AGE_SECONDS = 3600
MAX_JWKS_BYTES = 1024 * 1024


class InvalidIdentity(ValueError):
    """The supplied token cannot establish an identity."""


class IdentityKeysUnavailable(ValueError):
    """The realm's verification keys could not be obtained safely."""


class Identity(BaseModel):
    """Carry only the verified claims needed by admission."""

    model_config = ConfigDict(frozen=True, strict=True, hide_input_in_errors=True)
    subject: str = Field(min_length=1)
    email: str = ""
    email_verified: bool = False
    name: str = ""
    owner: bool = False


def _owner_role(claims: dict) -> bool:
    realm = claims.get("realm_access", {})
    if not isinstance(realm, dict):
        raise InvalidIdentity("realm access must be an object")
    roles = realm.get("roles", [])
    if not isinstance(roles, list) or any(not isinstance(role, str) for role in roles):
        raise InvalidIdentity("realm roles must be a list of strings")
    return "cruzeiro-owner" in roles


def identity_url(value: str) -> str:
    """Allow HTTPS endpoints and HTTP only for literal local development hosts."""
    parsed = urlsplit(value)
    if (
        parsed.scheme not in {"https", "http"}
        or not parsed.hostname
        or parsed.username
        or parsed.password
        or parsed.fragment
        or parsed.query
        or (parsed.scheme == "http" and parsed.hostname not in {"localhost", "127.0.0.1", "::1"})
    ):
        raise ValueError("identity endpoint requires HTTPS or local HTTP")
    _ = parsed.port
    return value


def _fetch_keys(url: str) -> dict:
    parsed = urlsplit(url)
    transport = HTTPSConnection if parsed.scheme == "https" else HTTPConnection
    connection = transport(parsed.hostname, parsed.port, timeout=3)
    try:
        connection.connect()
        connection.sock = DeadlineSocket(connection.sock, monotonic() + 3, Event())
        connection.request("GET", parsed.path or "/", headers={"Accept-Encoding": "identity"})
        with connection.getresponse() as response:
            if (
                response.status != HTTPStatus.OK
                or response.getheader("Content-Encoding", "identity") != "identity"
            ):
                raise IdentityKeysUnavailable("realm keys response refused")
            length = response.getheader("Content-Length")
            if length is not None and not 0 <= int(length) <= MAX_JWKS_BYTES:
                raise IdentityKeysUnavailable("realm keys exceed size limit")
            body = response.read(MAX_JWKS_BYTES + 1)
            if len(body) > MAX_JWKS_BYTES:
                raise IdentityKeysUnavailable("realm keys exceed size limit")
            if length is not None and len(body) != int(length):
                raise IdentityKeysUnavailable("realm keys response incomplete")
            return json.loads(body)
    except (OSError, HTTPException, ValueError, SnapshotError) as exc:
        raise IdentityKeysUnavailable("realm keys unavailable") from exc
    finally:
        connection.close()


class IdentityVerifier:
    """Cache signing keys and throttle unknown-key refreshes across threads."""

    def __init__(self, issuer: str, jwks_url: str):
        self.issuer = identity_url(issuer)
        self.jwks_url = identity_url(jwks_url)
        self._keys = {}
        self._last_fetch = float("-inf")
        self._fetch_failed = False
        self._keys_fetched_at = float("-inf")
        self._lock = Lock()

    def _key(self, identifier: str):
        with self._lock:
            if (
                identifier in self._keys
                and monotonic() - self._keys_fetched_at <= KEY_MAX_AGE_SECONDS
            ):
                return self._keys[identifier]
            if monotonic() - self._last_fetch >= UNKNOWN_KEY_REFRESH_SECONDS:
                self._last_fetch = monotonic()
                self._fetch_failed = True
                document = _fetch_keys(self.jwks_url)
                try:
                    keys = document["keys"]
                    if not isinstance(keys, list):
                        raise ValueError("invalid key set")
                    accepted = {}
                    for key in keys:
                        if (
                            key.get("use") == "sig"
                            and key.get("kty") == "RSA"
                            and key.get("alg", "RS256") == "RS256"
                        ):
                            identifier_value = key["kid"]
                            if (
                                not isinstance(identifier_value, str)
                                or not identifier_value
                                or identifier_value in accepted
                            ):
                                raise ValueError("ambiguous signing key")
                            accepted[identifier_value] = jwt.PyJWK.from_dict(
                                key, algorithm="RS256"
                            ).key
                    self._keys = accepted
                    self._keys_fetched_at = monotonic()
                    self._fetch_failed = False
                except (KeyError, TypeError, ValueError, jwt.PyJWTError, AttributeError) as exc:
                    raise IdentityKeysUnavailable("realm key set invalid") from exc
            if self._fetch_failed:
                raise IdentityKeysUnavailable("realm keys unavailable")
            if identifier not in self._keys:
                raise InvalidIdentity("token signing key unknown")
            return self._keys[identifier]

    def verify(self, token: str) -> Identity:
        """Verify signature, required claims, exact issuer and Cruzeiro audience."""
        try:
            header = jwt.get_unverified_header(token)
            if (
                header.get("alg") != "RS256"
                or not isinstance(header.get("kid"), str)
                or not header["kid"]
            ):
                raise InvalidIdentity("token header refused")
            key = self._key(header["kid"])
            claims = jwt.decode(
                token,
                key,
                algorithms=["RS256"],
                issuer=self.issuer,
                audience="cruzeiro",
                leeway=30,
                options={"require": ["exp", "iat", "sub"]},
            )
            if claims.get("typ") != "Bearer" or claims.get("azp") != "cruzeiro":
                raise InvalidIdentity("access token required")
            return Identity(
                subject=claims["sub"],
                owner=_owner_role(claims),
                email=claims.get("email", ""),
                email_verified=claims.get("email_verified", False),
                name=claims.get("name", ""),
            )
        except (jwt.PyJWTError, ValidationError, TypeError, ValueError) as exc:
            if isinstance(exc, IdentityKeysUnavailable):
                raise
            raise InvalidIdentity("access token refused") from exc
