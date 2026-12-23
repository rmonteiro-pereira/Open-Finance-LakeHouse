"""The bond days, the curve terms and the Copom decisions are public in the API and in MCP, with the credit of their source."""

import asyncio
import hashlib
import json

import pytest
from test_mcp import live_mcp, session_at, tool_text  # noqa: F401

from ofl.attribution import ODBL, ODBL_URL

SOURCES = {
    "mart_treasury_bond_daily": ("tesouro_direto", "Tesouro Transparente"),
    "mart_treasury_curve_terms": ("tesouro_direto", "Tesouro Transparente"),
    "mart_copom_decisions": ("selic_meta", "Banco Central do Brasil"),
}


@pytest.fixture
def extra_tables():
    return (
        "CREATE TABLE mart_treasury_bond_daily AS SELECT DATE '2026-12-18' AS trade_date, "
        "'LTN:2032-01-01' AS bond_key, 1261::INTEGER AS business_days, "
        "DATE '2025-02-03' AS first_quote_date",
        "CREATE TABLE mart_treasury_curve_terms AS SELECT DATE '2026-12-18' AS trade_date, "
        "5::INTEGER AS term_years, DATE '2032-01-02' AS term_date, 13.5::DOUBLE AS nominal_rate, "
        "7.5::DOUBLE AS real_rate, 5.6::DOUBLE AS implied_inflation",
        "CREATE TABLE mart_copom_decisions AS SELECT DATE '2026-12-09' AS meeting_date, "
        "DATE '2026-12-10' AS effective_date, 13.75::DOUBLE AS selic_target, "
        "13.75::DOUBLE AS previous_target, DATE '2026-09-17' AS in_force_since",
    )


def _check_credit(table, source_name):
    [credit] = table["attribution"]
    assert credit["name"] == source_name
    assert credit["license"] == ODBL
    assert credit["license_url"] == ODBL_URL


@pytest.mark.parametrize("name", SOURCES)
def test_the_api_lists_and_serves_the_table_with_its_credit(service, published, name):
    client, _, _ = service
    root, manifest = published
    series, source_name = SOURCES[name]
    listed = {item["name"]: item for item in client.get("/api/v1/tables").json()["tables"]}
    assert listed[name]["available"] is True
    _check_credit(listed[name], source_name)

    response = client.get(f"/api/v1/tables/{name}/file")
    entry = next(mart for mart in manifest["marts"] if mart["name"] == name)
    assert response.status_code == 200  # noqa: PLR2004
    assert response.content == (root / entry["path"]).read_bytes()
    assert response.headers["x-checksum-sha256"] == hashlib.sha256(response.content).hexdigest()
    link = response.headers["link"]
    # A file names its licence and points to the catalog, which has the licence's address.
    assert series in link
    assert source_name in link
    assert f"Licence: {ODBL}." in link
    assert 'rel="describedby"' in link


def test_mcp_lists_every_table_with_their_credit(live_mcp):  # noqa: F811
    url, _, headers = live_mcp

    async def exercise():
        async with session_at(url, headers) as session:
            return json.loads(tool_text(await session.call_tool("list_tables", {})))

    listed = {item["name"]: item for item in asyncio.run(exercise())["tables"]}
    for name, (_, source_name) in SOURCES.items():
        assert listed[name]["available"] is True
        assert listed[name]["file_url"].endswith(f"/api/v1/tables/{name}/file")
        _check_credit(listed[name], source_name)
