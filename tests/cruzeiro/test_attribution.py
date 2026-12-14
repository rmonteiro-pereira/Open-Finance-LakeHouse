"""Every public answer says where the data came from and which licence condition follows it."""

import csv
import io
import json

import pytest

from ofl.attribution import ODBL_URL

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


def test_csv_links_the_licence_without_changing_its_rows(service):
    client, _, _ = service
    licensed = client.get("/api/v1/series/selic/observations?format=csv")
    assert licensed.headers["link"] == f'<{ODBL_URL}>; rel="license"'
    assert next(csv.reader(io.StringIO(licensed.text))) == ["date", "value"]
    assert "link" not in client.get("/api/v1/series/ipca/observations?format=csv").headers


def test_a_table_lists_the_terms_of_each_input(service):
    client, _, _ = service
    tables = {item["name"]: item for item in client.get("/api/v1/tables").json()["tables"]}
    sources = tables["mart_macro_dashboard"]["attribution"]
    assert {source["license"] for source in sources} == {"ODbL-1.0", None}
    assert len({json.dumps(source, sort_keys=True) for source in sources}) == len(sources)
    response = client.get("/api/v1/tables/mart_macro_dashboard/file")
    assert response.headers["link"] == '</api/v1/tables>; rel="describedby"'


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
