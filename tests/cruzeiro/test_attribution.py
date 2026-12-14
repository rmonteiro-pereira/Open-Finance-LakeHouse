# ruff: noqa: PLR2004
"""Every public answer says where the data came from and which licence condition follows it."""

import csv
import io
import json
from uuid import uuid4

import httpx
import pytest

from ofl.attribution import ODBL_URL
from ofl.attribution import attribution as series_attribution
from ofl.cruzeiro.keys import KeyRequest, create

SHARE_ALIKE = "under the same licence"


def test_series_answers_carry_their_source_licence(service):
    client, _, _ = service
    listed = {item["key"]: item for item in client.get("/api/v1/series").json()["series"]}
    detail = client.get("/api/v1/series/selic").json()
    observations = client.get("/api/v1/series/selic/observations").json()
    for attribution in (
        listed["selic"]["attribution"],
        detail["attribution"],
        observations["attribution"],
    ):
        assert attribution["license"] == "ODbL-1.0"
        assert attribution["license_url"] == ODBL_URL
        assert SHARE_ALIKE in attribution["condition"]
        assert attribution["name"] == "Banco Central do Brasil"


@pytest.mark.parametrize("key", ["ipca", "igp_m", "ibge"])
def test_a_series_without_a_declared_licence_never_claims_one(service, key):
    client, _, _ = service
    attribution = client.get(f"/api/v1/series/{key}").json()["attribution"]
    assert attribution["license"] is None
    assert attribution["license_url"] is None
    assert "No open licence was confirmed" in attribution["condition"]


@pytest.mark.parametrize("key", ["selic", "ipca"])
def test_csv_links_the_licence_without_changing_its_rows(service, key):
    client, app, _ = service
    response = client.get(f"/api/v1/series/{key}/observations?format=csv&limit=1")
    link = response.headers["link"]
    version = app.state.reader.acquire()
    assert link.startswith(f'<{version.catalog_url}>; rel="describedby"')
    terms = series_attribution(version.series[key].source, key)
    assert terms.name in link and terms.condition in link and key in link
    assert (ODBL_URL in link) == bool(terms.license_url)
    assert next(csv.reader(io.StringIO(response.text))) == ["date", "value"]
    with httpx.Client() as public:
        catalog = public.get(version.catalog_url)
    assert catalog.status_code == 200
    assert (
        next(item for item in catalog.json()["series"] if item["key"] == key)["attribution"]
        == terms.model_dump()
    )
    if key == "selic":
        assert response.headers["x-next-cursor"]
        following = client.get(
            f"/api/v1/series/{key}/observations",
            params={"format": "csv", "limit": 1, "cursor": response.headers["x-next-cursor"]},
        )
        assert following.text == "date,value\r\n2024-01-02,\r\n"


def test_a_table_lists_the_terms_of_each_input(service):
    client, _, _ = service
    tables = {item["name"]: item for item in client.get("/api/v1/tables").json()["tables"]}
    sources = tables["mart_macro_dashboard"]["attribution"]
    assert {source["license"] for source in sources} == {"ODbL-1.0", None}
    assert len({json.dumps(source, sort_keys=True) for source in sources}) == len(sources)
    response = client.get("/api/v1/tables/mart_macro_dashboard/file")
    assert 'rel="describedby"' in response.headers["link"]


def test_public_description_states_the_condition(service):
    client, _, _ = service
    description = client.get("/api/openapi.json").json()["info"]["description"]
    assert ODBL_URL in description
    assert SHARE_ALIKE in description


def test_published_catalog_carries_the_terms(published):
    root, manifest = published
    catalog = json.loads((root / manifest["catalog"]).read_text())
    terms = {item["key"]: item["attribution"] for item in catalog["series"]}
    assert terms["selic"]["license"] == "ODbL-1.0"
    assert terms["igp_m"]["license"] is None


def test_files_only_key_receives_public_credit_for_each_input(service, store, owner):
    client, app, _ = service
    with store.connect() as connection:
        issued = create(
            connection,
            owner,
            KeyRequest(name="files only", scopes=("files:read",)),
            store.settings,
            request_id=uuid4(),
        )
    headers = {"Authorization": "Bearer " + issued.credential.get_secret_value()}
    response = client.get("/api/v1/tables/mart_macro_dashboard/file", headers=headers)
    assert response.status_code == 200
    version = app.state.reader.acquire()
    link = response.headers["link"]
    assert f"<{version.catalog_url}>" in link
    for key in version.tables["mart_macro_dashboard"].inputs:
        terms = series_attribution(version.series[key].source, key)
        assert key in link and terms.name in link and terms.condition in link
        if terms.license:
            assert terms.license in link
    with httpx.Client() as public:
        for authorization in ({}, headers):
            catalog = public.get(version.catalog_url, headers=authorization)
            assert catalog.status_code == 200
    assert client.get("/api/v1/tables", headers=headers).status_code == 403
    assert client.get("/api/v1/series/igp_m/observations").status_code == 403


def test_b3_is_absent_from_public_series(service):
    client, _, _ = service
    listing = client.get("/api/v1/series").json()["series"]
    assert not any(item["source"].startswith("b3") for item in listing)
    assert client.get("/api/v1/series/b3_cotahist").status_code == 404
    assert client.get("/api/v1/series/b3_cotahist/observations").status_code == 404
