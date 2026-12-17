"""Public, read-only preview of an invitation for the person holding its link."""

import json
import re

from fastapi import Request
from psycopg import Error
from psycopg_pool import PoolTimeout
from starlette.concurrency import run_in_threadpool

from .invites import InvitePreview, InviteUnavailable, preview_invite
from .problems import Problem, log_failure
from .request_checks import check_origin, read_json_body

# What `secrets.token_urlsafe(32)` produces. Anything else cannot be an issued invitation, so it never reaches the database.
CREDENTIAL_SHAPE = re.compile(r"[A-Za-z0-9_-]{43}")

NOT_AVAILABLE = Problem(404, "not_found", "Invitation not available")


async def _credential_from(request: Request) -> str:
    """Read the credential from the body, or raise the same failure an unknown invitation gets."""
    try:
        body = await read_json_body(request)
    except Problem as problem:
        if problem.status != 415:  # noqa: PLR2004 - a wrong content type says nothing about the credential
            raise
        raise NOT_AVAILABLE from problem
    try:
        fields = json.loads(body)
    except ValueError as exc:
        raise NOT_AVAILABLE from exc
    if not isinstance(fields, dict) or set(fields) != {"credential"}:
        raise NOT_AVAILABLE
    credential = fields["credential"]
    if not isinstance(credential, str) or not CREDENTIAL_SHAPE.fullmatch(credential):
        raise NOT_AVAILABLE
    return credential


def _read_preview(request: Request, credential: str) -> InvitePreview:
    try:
        with request.app.state.pool.connection() as connection:
            return preview_invite(connection, credential, request.app.state.settings)
    except InviteUnavailable as exc:
        raise NOT_AVAILABLE from exc
    except (Error, PoolTimeout) as exc:
        log_failure("cruzeiro_database_unavailable", request.state.request_id, exc)
        raise Problem(503, "database_unavailable", "Service temporarily unavailable") from exc


async def invite_preview(request: Request):
    """Answer the inviter's name, the role and the expiry; every other case gets one identical 404."""
    check_origin(request, required=False)
    credential = await _credential_from(request)
    preview = await run_in_threadpool(_read_preview, request, credential)
    return preview.model_dump(mode="json")
