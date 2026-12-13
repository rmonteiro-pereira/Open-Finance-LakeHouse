# ruff: noqa: PLR2004, F811
"""Verify MCP HTTP safety before dispatch and while clients are slow."""

import asyncio
import json
from threading import Event
from uuid import uuid4

import httpx
import pytest
from mcp.server.streamable_http import StreamableHTTPServerTransport
from mcp.shared.version import SUPPORTED_PROTOCOL_VERSIONS
from starlette.requests import Request
from test_mcp import live_mcp, rpc, session_at  # noqa: F401

from ofl.cruzeiro import api, request_checks
from ofl.cruzeiro.keys import generate, revoke
from ofl.cruzeiro.problems import Problem


def test_transport_guards_and_auth_before_body(service):
    client, _, _ = service
    headers = {"Accept": "application/json, text/event-stream"}
    for method in ("GET", "DELETE", "PATCH", "PUT", "HEAD", "OPTIONS"):
        assert client.request(method, "/mcp").status_code == 405
    cases = [
        ({"json": [rpc(), rpc()]}, 400, "invalid_request"),
        ({"json": rpc(), "headers": {"Origin": "https://foreign.example"}}, 403, "origin_refused"),
        (
            {"content": b"x" * 16385, "headers": {"Content-Type": "application/json"}},
            413,
            "body_too_large",
        ),
        ({"content": "{}", "headers": {"Content-Type": "text/plain"}}, 415, "json_required"),
        (
            {"content": "not-json", "headers": {"Content-Type": "application/json"}},
            400,
            "invalid_request",
        ),
    ]
    for options, status, code in cases:
        response = client.post("/mcp", **options)
        assert response.status_code == status
        assert response.json()["code"] == code
        assert "ratelimit" in response.headers
    client.headers.pop("Authorization")
    for credential in (None, "junk", generate("dev").get_secret_value()):
        authorization = {"Authorization": "Bearer " + credential} if credential else {}
        response = client.post("/mcp", content=b"x" * 16385, headers=headers | authorization)
        assert response.status_code == 401
        assert response.json()["code"] == "unauthorized"
        assert response.headers["www-authenticate"] == "Bearer"


@pytest.mark.parametrize("state", ["revoked", "expired", "suspended"])
def test_key_lifecycle_over_mcp(service, store, owner, state):
    client, _, issued = service
    with store.connect(migration=state == "suspended") as connection:
        if state == "revoked":
            revoke(connection, owner, issued.key.id, request_id=uuid4())
        elif state == "expired":
            connection.execute(
                "UPDATE api_keys SET expires_at = created_at + interval '1 microsecond' WHERE id = %s",
                (issued.key.id,),
            )
        else:
            connection.execute("UPDATE users SET status = 'suspended' WHERE id = %s", (owner,))
    response = client.post("/mcp", json=rpc())
    assert response.status_code == 401
    assert response.json()["code"] == "unauthorized"


def test_shared_rate_limit(service, store):
    client, _, issued = service
    with store.connect() as connection:
        connection.execute(
            "UPDATE api_keys SET requests_per_minute = 2 WHERE id = %s", (issued.key.id,)
        )
    assert client.get("/api/v1/status").status_code == 200
    headers = {"Accept": "application/json, text/event-stream"}
    assert client.post("/mcp", json=rpc(), headers=headers).status_code == 200
    for response in (
        client.post("/mcp", json=rpc(), headers=headers),
        client.get("/api/v1/status"),
    ):
        assert response.status_code == 429
        assert response.json()["code"] == "rate_limited"
        assert int(response.headers["retry-after"]) > 0
        assert '"minute";r=0;' in response.headers["ratelimit"]


def test_authentication_never_consumes_an_untrusted_body(service):
    client, _, _ = service
    client.headers.pop("Authorization")

    def unreadable():
        raise AssertionError("unauthenticated body was read")
        yield b""

    assert client.post("/mcp", content=unreadable()).status_code == 401


def test_origin_and_body_boundary(service):
    client, app, _ = service
    app.state.settings.public_origin = "https://cruzeiro.example.test"
    headers = {
        "Accept": "application/json, text/event-stream",
        "Origin": app.state.settings.public_origin,
    }
    assert client.post("/mcp", json=rpc(), headers=headers).status_code == 200
    duplicate = [
        ("Origin", app.state.settings.public_origin),
        ("Origin", app.state.settings.public_origin),
    ]
    assert client.post("/mcp", json=rpc(), headers=duplicate).status_code == 403
    body = json.dumps(rpc()).encode()
    exact = body + b" " * (16384 - len(body))
    response = client.post(
        "/mcp", content=exact, headers=headers | {"Content-Type": "application/json"}
    )
    assert response.status_code == 200


def test_database_failure_is_http_503(service, store):
    client, _, _ = service
    with store.connect(migration=True) as connection:
        connection.execute(
            "ALTER TABLE rate_windows ADD CONSTRAINT refuse_mcp_count CHECK (kind != 'day')"
        )
    response = client.post("/mcp", json=rpc())
    assert response.status_code == 503
    assert response.json()["code"] == "database_unavailable"


def test_slow_body_and_query_do_not_hold_connections_or_event_loop(live_mcp, monkeypatch):
    url, app, headers = live_mcp
    entered = Event()
    release = Event()
    acquire = app.state.reader.acquire

    def slow_read():
        entered.set()
        assert release.wait(10)
        return acquire()

    async def exercise():
        async with httpx.AsyncClient(base_url=url, headers=headers, timeout=10) as http:
            body_started = asyncio.Event()
            finish_body = asyncio.Event()

            async def slow_body():
                yield b"{"
                body_started.set()
                await finish_body.wait()
                yield b"}"

            request = asyncio.create_task(
                http.post("/mcp", content=slow_body(), headers={"Content-Type": "application/json"})
            )
            await body_started.wait()
            try:
                # An unrelated API request completes while the first body is still incomplete.
                assert (await http.get("/api/v1/status")).status_code == 200
                stats = app.state.pool.get_stats()
                assert stats["pool_available"] == stats["pool_size"]
            finally:
                finish_body.set()
                assert (await request).status_code == 400
            async with session_at(url, headers) as session:
                monkeypatch.setattr(app.state.reader, "acquire", slow_read)
                call = asyncio.create_task(session.call_tool("get_series", {"key": "selic"}))
                try:
                    assert await asyncio.to_thread(entered.wait, 5)
                    stats = app.state.pool.get_stats()
                    assert stats["pool_available"] == stats["pool_size"]
                    assert (await http.get("/healthz")).status_code == 200
                finally:
                    release.set()
                    assert not (await call).isError

    asyncio.run(exercise())


@pytest.mark.parametrize(
    "path,headers",
    [("/mcp", {}), ("/account-api/access-requests", {"Origin": "https://cruzeiro.example"})],
)
def test_stalled_upload_ends_at_the_deadline(live_mcp, monkeypatch, path, headers):
    url, app, key_headers = live_mcp
    app.state.settings.public_origin = "https://cruzeiro.example"
    monkeypatch.setattr(request_checks, "BODY_SECONDS", 0.2)

    async def exercise():
        # An ordinary HTTP client waits for its own upload before it reads the reply.
        address = httpx.URL(url)
        reader, writer = await asyncio.open_connection(address.host, address.port)
        fields = {
            "Host": address.netloc.decode(),
            "Content-Type": "application/json",
            "Content-Length": "100",
            **key_headers,
            **headers,
        }
        lines = [f"POST {path} HTTP/1.1", *(f"{name}: {value}" for name, value in fields.items())]
        writer.write(("\r\n".join(lines) + "\r\n\r\n{").encode())
        await writer.drain()
        try:
            # Reading to the end also proves that the server lets go of the connection.
            return await asyncio.wait_for(reader.read(), 5)
        finally:
            writer.close()

    reply = asyncio.run(exercise())
    assert reply.startswith(b"HTTP/1.1 408 ")
    assert b'"code":"body_timeout"' in reply


def test_unsupported_protocol_version_is_not_echoed(service):
    client, _, _ = service
    response = client.post("/mcp", json=rpc(), headers={"MCP-Protocol-Version": "cz_dev_misplaced"})
    assert response.status_code == 400
    assert response.json()["code"] == "invalid_request"
    assert "misplaced" not in response.text


def test_initialize_negotiates_a_version_this_server_does_not_know(service):
    client, _, _ = service
    parameters = {
        "protocolVersion": "2099-01-01",
        "capabilities": {},
        "clientInfo": {"name": "newer client", "version": "1"},
    }
    response = client.post(
        "/mcp",
        json={"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": parameters},
        headers={
            "Accept": "application/json, text/event-stream",
            "MCP-Protocol-Version": "2099-01-01",
        },
    )
    assert response.status_code == 200
    assert response.json()["result"]["protocolVersion"] in SUPPORTED_PROTOCOL_VERSIONS


def test_reply_dressed_as_initialize_does_not_skip_the_version_check(service):
    client, _, _ = service
    reply = {"jsonrpc": "2.0", "id": 1, "method": "initialize", "error": {"code": 1, "message": ""}}
    response = client.post("/mcp", json=reply, headers={"MCP-Protocol-Version": "cz_dev_misplaced"})
    assert response.status_code == 400
    assert response.json()["code"] == "invalid_request"
    assert "misplaced" not in response.text


def test_client_leaving_during_its_upload_is_not_a_service_failure(service):
    _, app, _ = service

    async def leave():
        return {"type": "http.disconnect"}

    request = Request({"type": "http", "method": "POST", "headers": [], "app": app}, leave)
    with pytest.raises(Problem) as refused:
        asyncio.run(request_checks.read_json_body(request))
    assert refused.value.code == "client_disconnected"


def test_library_failure_is_logged_with_its_request_id(service, monkeypatch):
    client, _, _ = service
    events = []

    def fail(*_):
        raise RuntimeError("private detail")

    monkeypatch.setattr(StreamableHTTPServerTransport, "_create_json_response", fail)
    monkeypatch.setattr(api.log, "error", lambda event, **fields: events.append((event, fields)))
    response = client.post(
        "/mcp", json=rpc(), headers={"Accept": "application/json, text/event-stream"}
    )
    assert response.status_code == 500
    assert "private detail" not in response.text
    expected = {"request_id": response.headers["x-request-id"], "status": 500}
    assert events == [("cruzeiro_mcp_transport_failed", expected)]
