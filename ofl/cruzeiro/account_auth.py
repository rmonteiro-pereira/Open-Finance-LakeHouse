"""Browser identity, transaction and request-safety boundary for account routes."""

from contextlib import nullcontext
from dataclasses import dataclass
from uuid import UUID

import psycopg
from fastapi import Request
from psycopg_pool import PoolTimeout

from .accounts import (
    AdmissionConflict,
    AdmissionDenied,
    AdmissionMissing,
    Person,
    account_transaction,
    person,
    sign_in,
)
from .identity import Identity, IdentityKeysUnavailable, InvalidIdentity
from .invites import InviteUnavailable
from .keys import KeyLimitReached, KeyUnavailable
from .problems import Problem, log_failure

MAX_BODY_BYTES = 16 * 1024
MUTATING_METHODS = {"POST", "PATCH", "DELETE"}


async def check_account_request(request: Request) -> None:
    """Bound mutation bodies and reject foreign or ambiguous origins before routing."""
    if request.method not in MUTATING_METHODS:
        return
    origins = request.headers.getlist("origin")
    if len(origins) != 1 or origins[0] != request.app.state.settings.public_origin:
        raise Problem(403, "origin_refused", "Public origin required")
    body = bytearray()
    async for chunk in request.stream():
        body.extend(chunk)
        if len(body) > MAX_BODY_BYTES:
            raise Problem(413, "body_too_large", "Request body exceeds 16 KB")
    request._body = bytes(body)
    content_types = request.headers.getlist("content-type")
    if body and (
        len(content_types) != 1
        or content_types[0].split(";", 1)[0].strip().lower() != "application/json"
    ):
        raise Problem(415, "json_required", "JSON request body required")


def _identity(request: Request) -> Identity:
    headers = request.headers.getlist("authorization")
    if len(headers) != 1:
        raise Problem(401, "unauthorized", "A valid bearer token is required")
    scheme, separator, token = headers[0].partition(" ")
    if scheme.lower() != "bearer" or not separator or not token or any(c.isspace() for c in token):
        raise Problem(401, "unauthorized", "A valid bearer token is required")
    verifier = request.app.state.identity_verifier
    if verifier is None:
        raise Problem(503, "identity_keys_unavailable", "Account identity is unavailable")
    try:
        return verifier.verify(token)
    except InvalidIdentity as exc:
        raise Problem(401, "unauthorized", "A valid bearer token is required") from exc
    except IdentityKeysUnavailable as exc:
        log_failure("cruzeiro_identity_unavailable", request.state.request_id, exc)
        raise Problem(503, "identity_keys_unavailable", "Realm keys unavailable") from exc


@dataclass
class AccountSession:
    """Carry verified identity and a caller-owned transaction into a route."""

    connection: psycopg.Connection
    person: Person
    identity: Identity
    request_id: UUID


def _authorize(request: Request, account: Person) -> None:
    path = request.scope["path"]
    if path.startswith("/account-api/admin/"):
        if account.status != "active" or account.role != "owner":
            raise Problem(403, "owner_required", "Active owner required")
    elif path == "/account-api/keys" or path.startswith("/account-api/keys/"):
        if account.status != "active" or account.role not in {"member", "owner"}:
            raise Problem(403, "not_admitted", "Active member required")


def account_session(request: Request):
    """Verify outside the pool, then sign in and settle each route atomically."""
    # The commit must happen before the answer is sent. FastAPI 0.118 and later finish this kind of
    # dependency after the answer, which would report success for a change that was never saved.
    identity = _identity(request)
    try:
        with request.app.state.pool.connection() as connection:
            request_id = UUID(request.state.request_id)
            account = sign_in(
                connection, identity, request.app.state.settings, request_id=request_id
            )
            guard = (
                account_transaction(connection, account.id)
                if request.method in MUTATING_METHODS
                else nullcontext()
            )
            with guard:
                account = person(connection, account.id)
                _authorize(request, account)
                yield AccountSession(connection, account, identity, request_id)
    except (AdmissionMissing, KeyUnavailable, InviteUnavailable) as exc:
        raise Problem(404, "not_found", "Object unavailable") from exc
    except AdmissionDenied as exc:
        raise Problem(
            403, "not_admitted", "Account is not permitted to perform this operation"
        ) from exc
    except (AdmissionConflict, KeyLimitReached) as exc:
        raise Problem(409, "conflict", "Operation conflicts with current state") from exc
    except psycopg.errors.CheckViolation as exc:
        if exc.diag.message_primary == "last active owner must remain":
            raise Problem(409, "last_owner", "Last active owner must remain") from exc
        log_failure("cruzeiro_database_unavailable", request.state.request_id, exc)
        raise Problem(503, "database_unavailable", "Service temporarily unavailable") from exc
    except (psycopg.Error, PoolTimeout) as exc:
        log_failure("cruzeiro_database_unavailable", request.state.request_id, exc)
        raise Problem(503, "database_unavailable", "Service temporarily unavailable") from exc
