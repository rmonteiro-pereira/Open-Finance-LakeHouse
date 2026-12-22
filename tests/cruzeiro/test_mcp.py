# ruff: noqa: PLR2004
"""Exercise the official MCP client over local HTTP and real PostgreSQL."""

import asyncio
import json
import logging
import socket
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import UTC, datetime
from decimal import Decimal
from threading import Event, Thread
from uuid import uuid4

import httpx
import pyarrow as pa
import pytest
import uvicorn
from mcp import ClientSession
from mcp.client.streamable_http import streamable_http_client
from test_api_failures import _index

from ofl.cruzeiro import queries
from ofl.cruzeiro.api import create_app
from ofl.cruzeiro.keys import KeyRequest, create
from ofl.cruzeiro.mcp import create_mcp


@pytest.fixture
def live_mcp(service, store):
    """Run a separate application lifecycle on a real local TCP socket."""
    client, original, issued = service
    with store.connect() as connection:
        connection.execute(
            "UPDATE api_keys SET requests_per_minute = 1000 WHERE id = %s", (issued.key.id,)
        )
    app = create_app(original.state.settings, reader=original.state.reader)
    ready = Event()

    class LocalServer(uvicorn.Server):
        async def startup(self, sockets=None):
            await super().startup(sockets=sockets)
            ready.set()

    listener = socket.socket()
    listener.bind(("127.0.0.1", 0))
    server = LocalServer(uvicorn.Config(app, access_log=False, log_level="critical"))
    thread = Thread(target=server.run, kwargs={"sockets": [listener]}, daemon=True)
    thread.start()
    try:
        assert ready.wait(10)
        yield f"http://127.0.0.1:{listener.getsockname()[1]}", app, dict(client.headers)
    finally:
        server.should_exit = True
        thread.join(10)
        listener.close()
        assert not thread.is_alive()


def test_assistants_are_told_the_licence_condition():
    instructions = create_mcp().app.instructions
    assert "under the same licence" in instructions
    assert "attribution" in instructions


@asynccontextmanager
async def session_at(url, headers):
    """Connect the SDK client with a header key and no stored session."""
    async with httpx.AsyncClient(headers=headers, timeout=15) as http:
        async with streamable_http_client(url + "/mcp", http_client=http) as (
            read,
            write,
            session_id,
        ):
            async with ClientSession(read, write) as session:
                await session.initialize()
                assert session_id() is None
                yield session


def tool_text(result):
    """Extract the exact JSON text while requiring a successful tool result."""
    assert not result.isError, result
    assert len(result.content) == 1
    return result.content[0].text


def rpc(name="get_status", arguments=None):
    """Construct one tool message for transport rejection tests."""
    return {
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/call",
        "params": {"name": name, "arguments": arguments or {}},
    }


def test_real_client_all_tools_and_paging(live_mcp, monkeypatch):
    url, _, headers = live_mcp

    class FixedClock:
        @staticmethod
        def now(_timezone):
            return datetime(2026, 12, 12, tzinfo=UTC)

    monkeypatch.setattr(queries, "datetime", FixedClock)

    async def exercise():
        async with (
            session_at(url, headers) as session,
            httpx.AsyncClient(base_url=url, headers=headers) as api,
        ):
            tools = (await session.list_tools()).tools
            assert {tool.name for tool in tools} == {
                "list_series",
                "get_series",
                "get_observations",
                "list_tables",
                "get_status",
            }
            assert all(tool.annotations.readOnlyHint for tool in tools)
            assert all("null" in tool.description for tool in tools)
            for name, arguments, path in (
                ("list_series", {}, "/api/v1/series"),
                ("get_series", {"key": "selic"}, "/api/v1/series/selic"),
                (
                    "get_observations",
                    {"key": "selic", "limit": 1},
                    "/api/v1/series/selic/observations?limit=1",
                ),
                ("get_status", {}, "/api/v1/status"),
            ):
                text = tool_text(await session.call_tool(name, arguments))
                assert text == (await api.get(path)).text
            first = json.loads(
                tool_text(await session.call_tool("get_observations", {"key": "selic", "limit": 1}))
            )
            cursor = first["next_cursor"]
            second = tool_text(
                await session.call_tool(
                    "get_observations", {"key": "selic", "limit": 1, "cursor": cursor}
                )
            )
            assert (
                second
                == (
                    await api.get(
                        "/api/v1/series/selic/observations", params={"limit": 1, "cursor": cursor}
                    )
                ).text
            )
            assert json.loads(second)["observations"][0]["value"] is None
            tables = json.loads(tool_text(await session.call_tool("list_tables")))
            for table in tables["tables"]:
                if table["available"]:
                    assert table.pop("file_url") == url + f"/api/v1/tables/{table['name']}/file"
                    assert table.pop("file_scope") == "files:read"
            assert tables == (await api.get("/api/v1/tables")).json()
            public_series = json.loads(tool_text(await session.call_tool("list_series")))["series"]
            assert not any(item["source"].startswith("b3") for item in public_series)
            filtered = tool_text(await session.call_tool("list_series", {"source": "bcb"}))
            assert filtered == (await api.get("/api/v1/series?source=bcb")).text
            dated = tool_text(
                await session.call_tool(
                    "get_observations",
                    {"key": "selic", "from": "2024-01-02", "to": "2024-01-03", "limit": 2},
                )
            )
            assert (
                dated
                == (
                    await api.get(
                        "/api/v1/series/selic/observations?from=2024-01-02&to=2024-01-03&limit=2"
                    )
                ).text
            )

    asyncio.run(exercise())


def test_tool_refusals_match_api(live_mcp):
    url, _, headers = live_mcp

    async def exercise():
        async with (
            session_at(url, headers) as session,
            httpx.AsyncClient(base_url=url, headers=headers) as api,
        ):
            for name, arguments, path in (
                ("get_series", {"key": "missing"}, "/api/v1/series/missing"),
                ("get_series", {"key": "b3"}, "/api/v1/series/b3"),
                ("get_observations", {"key": "igp_m"}, "/api/v1/series/igp_m/observations"),
                ("get_observations", {"key": "b3"}, "/api/v1/series/b3/observations"),
                (
                    "get_observations",
                    {"key": "tesouro_direto"},
                    "/api/v1/series/tesouro_direto/observations",
                ),
                (
                    "get_observations",
                    {"key": "tesouro_direto", "bond": "LTN:2030-01-01"},
                    "/api/v1/series/tesouro_direto/observations?bond=LTN:2030-01-01",
                ),
                (
                    "get_observations",
                    {"key": "selic", "cursor": "forged"},
                    "/api/v1/series/selic/observations?cursor=forged",
                ),
                (
                    "get_observations",
                    {"key": "selic", "from": "2024-02-01", "to": "2024-01-01"},
                    "/api/v1/series/selic/observations?from=2024-02-01&to=2024-01-01",
                ),
            ):
                result = await session.call_tool(name, arguments)
                assert result.isError
                expected = (await api.get(path)).json()
                assert json.loads(result.content[0].text) == {
                    key: expected[key] for key in ("code", "detail")
                }
            # A date range without rows is an empty page, as in the API, not a refusal.
            empty_range = await session.call_tool("get_observations", {"key": "selic", "from": "2030-01-01"})
            assert not empty_range.isError
            assert json.loads(empty_range.content[0].text)["observations"] == []
            for arguments in (
                {"key": "selic", "limit": 0},
                {"key": "selic", "limit": 501},
                {"key": "selic", "limit": True},
                {"key": "selic", "from": "secret-invalid-date"},
            ):
                result = await session.call_tool("get_observations", arguments)
                assert result.isError
                assert json.loads(result.content[0].text) == {
                    "code": "invalid_request",
                    "detail": "Invalid request parameters",
                }

    asyncio.run(exercise())


def test_treasury_bond_observations(live_mcp):
    url, _, headers = live_mcp

    async def exercise():
        async with (
            session_at(url, headers) as session,
            httpx.AsyncClient(base_url=url, headers=headers) as api,
        ):
            key = "tesouro_direto"
            series = json.loads(tool_text(await session.call_tool("get_series", {"key": key})))
            bond = "LTN:2029-01-01"
            assert bond in series["bond_keys"]
            arguments = {"key": key, "bond": bond, "limit": 1}
            params = {"bond": bond, "limit": 1}
            first = tool_text(await session.call_tool("get_observations", arguments))
            assert first == (await api.get(series["observations_url"], params=params)).text
            page = json.loads(first)
            assert page["observations"] == [{"date": "2022-02-21", "value": 11.67}]
            assert page["attribution"]["name"] == "Tesouro Transparente"
            assert page["attribution"]["license"] == "ODbL-1.0"
            cursor = page["next_cursor"]
            assert cursor
            second = json.loads(
                tool_text(
                    await session.call_tool("get_observations", {**arguments, "cursor": cursor})
                )
            )
            assert second["observations"] == [{"date": "2022-02-22", "value": 11.53}]
            assert second["next_cursor"] is None

    asyncio.run(exercise())


@pytest.mark.parametrize(
    "scopes,tools",
    [
        (("series:read",), ["list_series", "get_series", "list_tables"]),
        (("catalog:read",), ["get_observations"]),
    ],
)
def test_missing_scopes(live_mcp, store, owner, scopes, tools):
    url, _, _ = live_mcp
    with store.connect() as connection:
        issued = create(
            connection,
            owner,
            KeyRequest(name="restricted", scopes=scopes),
            store.settings,
            request_id=uuid4(),
        )
    headers = {"Authorization": "Bearer " + issued.credential.get_secret_value()}

    async def exercise():
        async with session_at(url, headers) as session:
            for name in tools:
                arguments = {"key": "selic"} if name in {"get_series", "get_observations"} else {}
                result = await session.call_tool(name, arguments)
                assert result.isError
                assert json.loads(result.content[0].text) == {
                    "code": "insufficient_scope",
                    "detail": "Required scope is missing",
                }
            assert not (await session.call_tool("get_status")).isError

    asyncio.run(exercise())


def test_unexpected_failure_and_sdk_logs(live_mcp, monkeypatch, caplog):
    url, app, headers = live_mcp
    secret = headers["authorization"]

    def fail():
        raise RuntimeError("sensitive-argument /private/file " + secret)

    monkeypatch.setattr(app.state.reader, "acquire", fail)
    caplog.set_level(logging.DEBUG)

    async def exercise():
        async with session_at(url, headers) as session:
            result = await session.call_tool("get_series", {"key": "sensitive-argument"})
            assert result.isError
            assert json.loads(result.content[0].text) == {
                "code": "internal_error",
                "detail": "Unexpected service error",
            }
            assert "sensitive-argument" not in result.content[0].text

    asyncio.run(exercise())
    assert "sensitive-argument" not in caplog.text
    assert "/private/file" not in caplog.text
    assert secret not in caplog.text
    assert not any(record.name.startswith("mcp.") for record in caplog.records)


def test_burst_is_answered_or_refused_and_releases_connections(live_mcp):
    url, app, headers = live_mcp

    async def exercise():
        async with httpx.AsyncClient(base_url=url, headers=headers, timeout=15) as http:
            http.headers["Accept"] = "application/json, text/event-stream"
            call = rpc("get_series", {"key": "selic"})
            replies = await asyncio.gather(*(http.post("/mcp", json=call) for _ in range(50)))
            served = [reply for reply in replies if reply.status_code == 200]
            refused = [reply for reply in replies if reply.status_code != 200]
            assert served
            assert all(not reply.json()["result"]["isError"] for reply in served)
            # A slow machine may fill the bounded queue for connections, and must then refuse cleanly.
            assert all(reply.status_code == 503 for reply in refused)
            assert all(reply.json()["code"] == "database_unavailable" for reply in refused)
            assert (await http.post("/mcp", json=call)).status_code == 200
        stats = app.state.pool.get_stats()
        assert stats["pool_available"] == stats["pool_size"]

    asyncio.run(exercise())


def test_decimal_text_has_no_float_round_trip(live_mcp):
    url, app, headers = live_mcp
    version = app.state.reader.acquire()
    value = Decimal("123456789012345678.123456789012345678")
    index = _index(
        pa.table({"series_id": ["selic"], "date": [datetime(2024, 1, 1).date()], "value": [value]}),
        version.series,
    )["selic"]
    app.state.reader._version = replace(version, _observations={"selic": index})

    async def exercise():
        async with (
            session_at(url, headers) as session,
            httpx.AsyncClient(base_url=url, headers=headers) as api,
        ):
            text = tool_text(
                await session.call_tool("get_observations", {"key": "selic", "limit": 100})
            )
            assert str(value) in text
            assert text == (await api.get("/api/v1/series/selic/observations?limit=100")).text

    asyncio.run(exercise())
