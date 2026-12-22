"""Stateless read-only MCP transport over the public API's authorized queries."""

import json
import logging
from datetime import date
from pathlib import Path
from urllib.parse import quote

from mcp import types
from mcp.server.lowlevel import Server
from mcp.server.streamable_http import MCP_PROTOCOL_VERSION_HEADER
from mcp.server.streamable_http_manager import StreamableHTTPSessionManager
from mcp.server.transport_security import TransportSecuritySettings
from mcp.shared.version import SUPPORTED_PROTOCOL_VERSIONS
from pydantic import BaseModel, ConfigDict, Field, ValidationError
from starlette.concurrency import run_in_threadpool
from starlette.requests import Request

from ofl.attribution import SHARE_ALIKE

from . import queries
from .problems import Problem, log_failure
from .request_checks import check_origin, read_json_body


class Filters(BaseModel):
    """Validate optional exact catalog filters at the tool boundary."""

    model_config = ConfigDict(extra="forbid", strict=True, hide_input_in_errors=True)
    source: str | None = None
    domain: str | None = None
    frequency: str | None = None


class SeriesKey(BaseModel):
    """Validate a series identifier without interpreting it as a path."""

    model_config = ConfigDict(extra="forbid", strict=True, hide_input_in_errors=True)
    key: str


class ObservationQuery(SeriesKey):
    """Validate bounded paging and inclusive ISO date filters."""

    date_from: date | None = Field(default=None, alias="from")
    date_to: date | None = Field(default=None, alias="to")
    limit: int = Field(default=100, ge=1, le=500)
    cursor: str | None = Field(default=None, max_length=4096)
    bond: str | None = Field(
        default=None,
        description="Required for tesouro_direto. Choose from bond_keys returned by get_series.",
    )


class EmptyQuery(BaseModel):
    """Reject arguments on tools that take no parameters."""

    model_config = ConfigDict(extra="forbid", strict=True, hide_input_in_errors=True)


class SDKLogFilter(logging.Filter):
    """Suppress SDK records, including its shared session's root-logger diagnostics."""

    def filter(self, record: logging.LogRecord) -> bool:
        """Allow application records without rendering untrusted SDK messages."""
        sdk_path = str(Path(types.__file__).parent)
        return not record.pathname.startswith(sdk_path)


INSTRUCTIONS = (
    "Brazilian economic data, read only. Every series, observation page and table has an attribution: show its name and "
    f"link when you present the numbers. For data licensed under ODbL: {SHARE_ALIKE} "
    "Where license is null, no open licence was confirmed."
)
TOOL_QUERIES = {
    "list_series": (Filters, queries.series_list),
    "get_series": (SeriesKey, queries.series_detail),
    "get_observations": (ObservationQuery, queries.observations),
    "list_tables": (EmptyQuery, queries.tables),
    "get_status": (EmptyQuery, queries.status),
}
TOOL_DESCRIPTIONS = {
    "list_series": "Discover visible series before choosing a key. Optional source, domain and frequency filters are exact. "
    "Metadata gives units and frequency; values use those units and a missing value is null. Catalog is not paged. Requires catalog:read.",
    "get_series": "Inspect a series key for units, frequency, licence and availability before reading values. "
    "A missing value is null; metadata is not paged. Requires catalog:read.",
    "get_observations": "Read values in the units and frequency given by get_series, with inclusive ISO dates from/to. "
    "For tesouro_direto, pass bond from bond_keys to read sell yields in percent per year. "
    "A missing value is null. Limit is 1–500, default 100. Pass next_cursor unchanged with the same bond, filters and limit; "
    "restart if snapshot_changed. Requires series:read.",
    "list_tables": "Discover table metadata and absolute API file addresses for available tables. "
    "File downloads require files:read and a separate HTTP GET; this tool never transfers files. "
    "Consult input series metadata for units; a missing value is null. Catalog is not paged. Requires catalog:read.",
    "get_status": "Check snapshot freshness, key scopes, expiry and request limits before querying. "
    "Age is in seconds; a missing value is null. Not paged. Any valid key is sufficient.",
}


async def check_mcp_request(request: Request) -> None:
    """Reject unsafe transport input after the existing key check has committed."""
    check_origin(request, required=False)
    body = await read_json_body(request)
    try:
        message = json.loads(body)
        if isinstance(message, list):
            raise Problem(400, "invalid_request", "JSON-RPC batches are not supported")
        envelope = types.JSONRPCMessage.model_validate(message).root
        if isinstance(envelope, types.JSONRPCRequest):
            types.ClientRequest.model_validate(message)
        elif isinstance(envelope, types.JSONRPCNotification):
            types.ClientNotification.model_validate(message)
    except (ValueError, ValidationError) as exc:
        raise Problem(400, "invalid_request", "Invalid JSON-RPC message") from exc
    # A newer client may announce its own version here; the library then answers with one both sides know.
    if isinstance(envelope, types.JSONRPCRequest) and envelope.method == "initialize":
        return
    # The library repeats an unknown version in its reply, and a key may have been pasted there by mistake.
    versions = request.headers.getlist(MCP_PROTOCOL_VERSION_HEADER)
    if any(version not in SUPPORTED_PROTOCOL_VERSIONS for version in versions):
        raise Problem(400, "invalid_request", "Unsupported MCP protocol version")


def _tool_error(problem: Problem) -> types.CallToolResult:
    text = json.dumps({"code": problem.code, "detail": problem.detail}, separators=(",", ":"))
    return types.CallToolResult(isError=True, content=[types.TextContent(type="text", text=text)])


def _read_tool(request: Request, name: str, arguments: dict) -> str:
    specification = TOOL_QUERIES.get(name)
    if specification is None:
        raise Problem(400, "invalid_request", "Unknown tool")
    model, query = specification
    try:
        # JSON-mode date validation accepts ISO strings while keeping numbers and strings strict.
        parameters = model.model_validate_json(json.dumps(arguments)).model_dump()
    except ValidationError as exc:
        raise Problem(400, "invalid_request", "Invalid request parameters") from exc
    # Conditional HTTP headers must not turn a tool's required JSON text into an empty 304.
    scope = {**request.scope, "headers": []}
    query_request = Request(scope)
    response = query(query_request, **parameters)
    text = response.body.decode()
    if name == "list_tables":
        payload = json.loads(text)
        origin = request.app.state.settings.public_origin or str(request.base_url).rstrip("/")
        for table in payload["tables"]:
            if table["available"]:
                table["file_url"] = (
                    origin + "/api/v1/tables/" + quote(table["name"], safe="") + "/file"
                )
                table["file_scope"] = "files:read"
        return json.dumps(payload, separators=(",", ":"))
    return text


def create_mcp() -> StreamableHTTPSessionManager:
    """Create the official transport with JSON replies and no session state."""
    server = Server("Cruzeiro", instructions=INSTRUCTIONS)

    @server.list_tools()
    async def list_tools():
        return [
            types.Tool(
                name=name,
                description=TOOL_DESCRIPTIONS[name],
                inputSchema=model.model_json_schema(),
                annotations=types.ToolAnnotations(
                    readOnlyHint=True, destructiveHint=False, openWorldHint=False
                ),
            )
            for name, (model, _) in TOOL_QUERIES.items()
        ]

    @server.call_tool(validate_input=False)
    async def call_tool(name, arguments):
        request = server.request_context.request
        try:
            text = await run_in_threadpool(_read_tool, request, name, arguments)
            return types.CallToolResult(content=[types.TextContent(type="text", text=text)])
        except Problem as exc:
            return _tool_error(exc)
        except Exception as exc:  # noqa: BLE001 - library exception rendering must never see internal details
            log_failure("cruzeiro_mcp_failed", request.state.request_id, exc)
            return _tool_error(Problem(500, "internal_error", "Unexpected service error"))

    manager = StreamableHTTPSessionManager(
        server,
        stateless=True,
        json_response=True,
        max_request_body_size=16 * 1024,
        security_settings=TransportSecuritySettings(enable_dns_rebinding_protection=False),
    )
    # SDK diagnostics include raw messages and exception text, so only sanitized application events are emitted.
    for name in list(logging.Logger.manager.loggerDict):
        if name == "mcp" or name.startswith("mcp."):
            logging.getLogger(name).addFilter(SDKLogFilter())
    logging.getLogger().addFilter(SDKLogFilter())
    return manager


class MCPTransport:
    """Expose the SDK ASGI handler as an exact POST route."""

    def __init__(self, manager: StreamableHTTPSessionManager):
        self.manager = manager

    async def __call__(self, scope, receive, send):
        """Delegate a validated HTTP request to the official MCP transport."""
        await self.manager.handle_request(scope, receive, send)
