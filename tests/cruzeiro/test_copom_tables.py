"""Focus per meeting is public in the API and in MCP. What is computed from B3's prices is not, even once the site shows it."""

import asyncio
import json

import pytest
from test_mcp import live_mcp, session_at, tool_text  # noqa: F401

SURVEY = "mart_copom_survey"
FROM_B3 = ("mart_copom_meeting_daily", "mart_copom_option_prices", "mart_copom_decision_eve")
# A made-up number that no other table has, so that finding it anywhere would mean that a row left.
MARKER = "77.125"


@pytest.fixture
def extra_tables(monkeypatch):
    # The publisher holds B3's marts back today. This is the snapshot that it will write when they are released.
    monkeypatch.setattr("ofl.publish.UNRELEASED_MARTS", frozenset())
    return (
        "CREATE TABLE mart_copom_survey AS SELECT DATE '2026-12-18' AS survey_date, "
        "DATE '2026-12-21' AS published_date, 'R1/2027' AS meeting, DATE '2027-01-27' AS meeting_date, "
        "13.75::DOUBLE AS median, 13.5::DOUBLE AS minimum, 14.0::DOUBLE AS maximum, 147::BIGINT AS respondents",
        "CREATE TABLE mart_copom_meeting_daily AS SELECT DATE '2026-12-18' AS trade_date, "
        "'R1/2027' AS meeting, DATE '2027-01-27' AS meeting_date, 77.125::DOUBLE AS di_rate, "
        "NULL::VARCHAR AS di_missing, 0.5::DOUBLE AS largest_fit_error, 1.0::DOUBLE AS cut, "
        "77.125::DOUBLE AS keep, 2.0::DOUBLE AS hike, 80.125::DOUBLE AS total, "
        "10::BIGINT AS contracts_traded, NULL::VARCHAR AS chance_missing",
        "CREATE TABLE mart_copom_option_prices AS SELECT DATE '2026-12-18' AS trade_date, "
        "'R1/2027' AS meeting, 0::INTEGER AS change, 77.125::DOUBLE AS price",
        "CREATE TABLE mart_copom_decision_eve AS SELECT 'R8/2026' AS meeting, DATE '2026-12-08' AS trade_date, "
        "77.125::DOUBLE AS chance, NULL::VARCHAR AS chance_missing",
    )


def test_the_api_serves_the_survey_with_its_credit(service, published):
    client, _, _ = service
    root, manifest = published
    entry = next(mart for mart in manifest["marts"] if mart["name"] == SURVEY)
    response = client.get(f"/api/v1/tables/{SURVEY}/file")
    assert response.status_code == 200  # noqa: PLR2004
    assert response.content == (root / entry["path"]).read_bytes()
    assert "Banco Central do Brasil" in response.headers["link"]


@pytest.mark.parametrize("name", FROM_B3)
def test_the_api_refuses_the_files_computed_from_b3(service, published, name):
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


def test_mcp_offers_only_the_file_of_the_survey(live_mcp):  # noqa: F811
    url, _, headers = live_mcp

    async def exercise():
        async with session_at(url, headers) as session:
            return tool_text(await session.call_tool("list_tables", {}))

    text = asyncio.run(exercise())
    listed = {item["name"]: item for item in json.loads(text)["tables"]}
    assert listed[SURVEY]["file_url"].endswith(f"/api/v1/tables/{SURVEY}/file")
    for name in FROM_B3:
        assert listed.get(name, {"available": False})["available"] is False
        assert not listed.get(name, {}).get("file_url")
    assert MARKER not in text
