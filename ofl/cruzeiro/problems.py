"""Stable public errors without exception details or request credentials."""

import traceback
from http import HTTPStatus

from starlette.responses import JSONResponse

from ofl.platform.logging import get_logger

log = get_logger(__name__)


class Problem(Exception):
    """Carry an intentional HTTP failure with a stable public code."""

    def __init__(self, status: int, code: str, detail: str):
        self.status = status
        self.code = code
        self.detail = detail


def problem_response(problem: Problem, request_id: str) -> JSONResponse:
    """Render the same public shape for intentional and framework failures."""
    headers = {}
    if problem.status == HTTPStatus.UNAUTHORIZED:
        headers["WWW-Authenticate"] = "Bearer"
    if problem.status == HTTPStatus.REQUEST_TIMEOUT:
        # Without this the server keeps waiting for the rest of the abandoned upload.
        headers["Connection"] = "close"
    return JSONResponse(
        {
            "type": "about:blank",
            "title": problem.code,
            "status": problem.status,
            "code": problem.code,
            "detail": problem.detail,
            "request_id": request_id,
        },
        status_code=problem.status,
        media_type="application/problem+json",
        headers=headers,
    )


def log_failure(event: str, request_id: str, error: Exception) -> None:
    """Record where a request failed, leaving out messages that may carry credentials."""
    frames = traceback.extract_tb(error.__traceback__)
    log.error(
        event,
        request_id=request_id,
        error=type(error).__name__,
        trace=[f"{frame.filename}:{frame.lineno} {frame.name}" for frame in frames],
    )
