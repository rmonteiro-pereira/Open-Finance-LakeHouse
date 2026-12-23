"""Once released, the curves of B3's futures are for the screen alone: the API and MCP name them as not available and serve no row."""

import asyncio
import json

import pytest
from test_mcp import live_mcp, session_at, tool_text  # noqa: F401

MARTS = ("mart_rate_futures_curve_terms", "mart_rate_futures_daily")
# A made-up rate that no other table has, so that finding it anywhere would mean that a row left.
MARKER = "77.125"


@pytest.fixture
def extra_tables(monkeypatch):
    # The publisher holds both marts back today. This is the snapshot that it will write when they are released.
    monkeypatch.setattr("ofl.publish.UNRELEASED_MARTS", frozenset())
    return (
        "CREATE TABLE mart_rate_futures_curve_terms AS SELECT DATE '2026-12-18' AS trade_date, "
        "5::INTEGER AS term_years, DATE '2032-01-02' AS term_date, 77.125::DOUBLE AS nominal_rate, "
        "7.5::DOUBLE AS real_rate, 5.6::DOUBLE AS implied_inflation",
        "CREATE TABLE mart_rate_futures_daily AS SELECT DATE '2026-12-18' AS trade_date, "
        "'DI1F29' AS symbol, DATE '2029-01-02' AS expiry, 77.125::DOUBLE AS rate, "
        "12000::BIGINT AS contracts_traded, 'nominal' AS drawn_on_curve, "
        "NULL::DOUBLE AS implied_inflation, 77.125::DOUBLE AS forward_rate",
    )


@pytest.mark.parametrize("name", MARTS)
def test_the_api_refuses_the_file(service, published, name):
    client, _, _ = service
    _, manifest = published
    entry = next(mart for mart in manifest["marts"] if mart["name"] == name)
    assert (entry["redistribution"], entry["download"]) == ("derived", False)

    response = client.get(f"/api/v1/tables/{name}/file")
    assert response.status_code == 403  # noqa: PLR2004
    assert response.json()["code"] == "not_redistributable"
    assert MARKER not in response.text
    listing = client.get("/api/v1/tables")
    listed = {item["name"]: item for item in listing.json()["tables"]}
    assert listed[name]["available"] is False
    assert MARKER not in listing.text


def test_mcp_offers_no_file_of_the_futures(live_mcp):  # noqa: F811
    url, _, headers = live_mcp

    async def exercise():
        async with session_at(url, headers) as session:
            return tool_text(await session.call_tool("list_tables", {}))

    text = asyncio.run(exercise())
    listed = {item["name"]: item for item in json.loads(text)["tables"]}
    for name in MARTS:
        assert listed.get(name, {"available": False})["available"] is False
        assert not listed.get(name, {}).get("file_url")
    assert MARKER not in text
