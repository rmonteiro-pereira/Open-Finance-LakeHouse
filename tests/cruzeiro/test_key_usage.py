# ruff: noqa: PLR2004
"""Count catalog-derived kinds through the public HTTP and MCP entry points."""

from datetime import UTC, datetime

from test_api import _problem
from test_mcp import rpc


def test_data_kinds_are_counted_without_storing_request_details(service, store):
    client, _, issued = service
    today = datetime.now(UTC).date()

    for key in ("selic", "ipca", "tesouro_direto", "divida_pib"):
        # Tesouro Direto is read one bond at a time.
        bond = "&bond=LTN:2028-01-01" if key == "tesouro_direto" else ""
        response = client.get(f"/api/v1/series/{key}/observations?from=2024-01-01&limit=1{bond}")
        assert response.status_code == 200
    _problem(client.get("/api/v1/series/unknown-series/observations"), 404, "not_found")

    assert client.get("/api/v1/tables/mart_macro_dashboard/file").status_code == 200
    # Both datasets appear in the catalog with redistribution restrictions.
    _problem(client.get("/api/v1/tables/mart_inflation_panel/file"), 403, "not_redistributable")
    _problem(client.get("/api/v1/tables/mart_equity_daily/file"), 403, "not_redistributable")
    _problem(client.get("/api/v1/tables/unknown-table/file"), 404, "not_found")

    for key, is_error in (("usd_brl", False), ("unknown-mcp-series", True)):
        response = client.post(
            "/mcp",
            json=rpc("get_observations", {"key": key}),
            headers={"Accept": "application/json, text/event-stream"},
        )
        assert response.status_code == 200
        assert response.json()["result"].get("isError", False) is is_error

    for path in ("/api/v1/status", "/api/v1/series?domain=rates", "/api/v1/series/selic"):
        assert client.get(path).status_code == 200

    with store.connect(migration=True) as connection:
        rows = connection.execute("SELECT to_jsonb(usage) FROM key_daily_usage AS usage").fetchall()
    assert rows == [
        (
            {
                "key_id": issued.key.id,
                "utc_day": today.isoformat(),
                "request_count": 14,
                "error_count": 4,
                "data_count": 8,
                "download_count": 4,
                "mcp_count": 2,
                "rates_count": 1,
                "inflation_count": 2,
                "fx_count": 1,
                "treasury_count": 1,
                "equities_count": 1,
                "other_count": 5,
                "catalog_count": 3,
            },
        )
    ]
