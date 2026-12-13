"""Shared body and origin enforcement for public HTTP transports."""

from starlette.requests import Request

from .problems import Problem

MAX_BODY_BYTES = 16 * 1024


def check_origin(request: Request, *, required: bool) -> None:
    """Require an unambiguous configured origin whenever the caller sends one."""
    origins = request.headers.getlist("origin")
    if not origins and not required:
        return
    if len(origins) != 1 or origins[0] != request.app.state.settings.public_origin:
        raise Problem(403, "origin_refused", "Public origin required")


async def read_json_body(request: Request, *, allow_empty: bool = False) -> bytes:
    """Read a bounded JSON body without retaining an unbounded incoming chunk."""
    body = bytearray()
    async for chunk in request.stream():
        if len(body) + len(chunk) > MAX_BODY_BYTES:
            raise Problem(413, "body_too_large", "Request body exceeds 16 KB")
        body.extend(chunk)
    request._body = bytes(body)
    content_types = request.headers.getlist("content-type")
    if (body or not allow_empty) and (
        len(content_types) != 1
        or content_types[0].split(";", 1)[0].strip().lower() != "application/json"
    ):
        raise Problem(415, "json_required", "JSON request body required")
    return request._body
