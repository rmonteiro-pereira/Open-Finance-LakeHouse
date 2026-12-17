# ruff: noqa: PLR2004
"""Personal account lists through HTTP backed by isolated PostgreSQL databases."""

from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from types import SimpleNamespace
from uuid import uuid4

import pytest

from ofl.cruzeiro.queries import is_followable_stock_key, require_followable_series
from tests.cruzeiro.test_account_journey import _invite

FOLLOW = "/account-api/followed-series"
COMPARE = "/account-api/saved-comparisons"
COMPARISON = {"name": "Rates", "series": ["selic", "ipca"], "period": "all", "mode": "base_100"}


@pytest.fixture
def saved_service(account_service, server):
    """Load a verified local snapshot before account transactions begin."""
    client, app, headers = account_service
    reader = server[0]
    reader.refresh()
    app.state.reader = reader
    return client, app, headers


def _member(client, headers, subject):
    invitation = _invite(client, headers)
    response = client.post(
        "/account-api/invites/accept",
        headers=headers(subject),
        json={"credential": invitation["credential"]},
    )
    assert response.status_code == 204, response.text
    return client.get("/account-api/me", headers=headers(subject)).json()["id"]


def _post(client, headers, path, body, subject="first"):
    response = client.post(path, headers=headers(subject), json=body)
    assert response.status_code == 201, response.text
    return response.json()


def test_saved_lists_ownership_pagination_and_no_audit(saved_service, store, capsys):
    client, _, headers = saved_service
    first = _member(client, headers, "first")
    second = _member(client, headers, "second")
    with store.connect() as connection:
        before = connection.execute("SELECT count(*) FROM audit_log").fetchone()
    followed = _post(client, headers, FOLLOW, {"series": "selic"})
    assert _post(client, headers, FOLLOW, {"series": "selic"}) == followed
    _post(client, headers, FOLLOW, {"series": "ipca"})
    saved = _post(client, headers, COMPARE, COMPARISON)
    assert saved["series"] == ["selic", "ipca"]
    _post(client, headers, COMPARE, COMPARISON | {"series": ["ipca", "selic"]})
    for path, identifier in [(FOLLOW, "selic"), (COMPARE, saved["id"])]:
        full = client.get(path, headers=headers("first")).json()["items"]
        page = client.get(path, headers=headers("first"), params={"limit": 1}).json()
        assert page["items"] == full[:1]
        cursor = page["next_cursor"]
        next_page = client.get(
            path, headers=headers("first"), params={"limit": 1, "cursor": cursor}
        )
        assert next_page.json() == {"items": full[1:], "next_cursor": None}
        other = COMPARE if path == FOLLOW else FOLLOW
        assert (
            client.get(
                other, headers=headers("first"), params={"limit": 1, "cursor": cursor}
            ).status_code
            == 400
        )
        assert (
            client.get(
                path, headers=headers("second"), params={"limit": 1, "cursor": cursor}
            ).status_code
            == 400
        )
        assert client.get(path, headers=headers("second")).json()["items"] == []
        assert client.delete(f"{path}/{identifier}", headers=headers("second")).status_code == 404
        assert client.get(path, headers=headers("first")).json()["items"] == full
        assert all(
            "user_id" not in item and first not in str(item) and second not in str(item)
            for item in full
        )
        assert client.delete(f"{path}/{identifier}", headers=headers("first")).status_code == 204
        assert client.delete(f"{path}/{identifier}", headers=headers("first")).status_code == 404
    other_follow = _post(client, headers, FOLLOW, {"series": "selic"}, "second")
    other_saved = _post(client, headers, COMPARE, COMPARISON, "second")
    for path, item, identifier in [
        (FOLLOW, other_follow, "selic"),
        (COMPARE, other_saved, other_saved["id"]),
    ]:
        own_items = client.get(path, headers=headers("first")).json()["items"]
        assert item not in own_items
        assert client.delete(f"{path}/{identifier}", headers=headers("first")).status_code == 404
        assert client.get(path, headers=headers("second")).json()["items"] == [item]
    with store.connect() as connection:
        assert connection.execute("SELECT count(*) FROM audit_log").fetchone() == before
    printed = "".join(capsys.readouterr())
    assert "Rates" not in printed and "selic" not in printed


@pytest.mark.parametrize("status", ["pending", "refused", "suspended", "deleted", "active"])
def test_saved_status_and_origin(saved_service, store, status):
    client, _, headers = saved_service
    identifier = _member(client, headers, "first")
    with store.connect(migration=True) as connection:
        connection.execute(
            "UPDATE users SET status = %s, email = '', name = '', refusal_subject_hash = NULL WHERE id = %s",
            (status, identifier),
        )
    expected = 200 if status == "active" else 403
    for path, body in [(FOLLOW, {"series": "selic"}), (COMPARE, COMPARISON)]:
        assert client.get(path).status_code == 401
        assert client.post(path, json=body).status_code == 401
        missing = "selic" if path == FOLLOW else str(uuid4())
        assert client.delete(f"{path}/{missing}").status_code == 401
        assert client.get(path, headers=headers("first")).status_code == expected
        foreign = headers("first") | {"Origin": "https://foreign.example.test"}
        assert client.post(path, headers=foreign, json=body).status_code == 403
        assert (
            client.delete(
                path + "/" + ("selic" if path == FOLLOW else str(uuid4())), headers=foreign
            ).status_code
            == 403
        )
        response = client.post(path, headers=headers("first"), json=body)
        assert response.status_code == (201 if status == "active" else 403)
        response = client.delete(
            path + "/" + ("selic" if path == FOLLOW else str(uuid4())), headers=headers("first")
        )
        expected_removal = 403
        if status == "active":
            expected_removal = 204 if path == FOLLOW else 404
        assert response.status_code == expected_removal
    assert client.get(FOLLOW, headers=headers()).status_code == 200


@pytest.mark.parametrize(
    "body",
    [
        {"extra": True},
        {"series": ["selic", "selic"]},
        {"series": []},
        {"series": [str(index) for index in range(11)]},
        {"series": [None]},
        {"name": ""},
        {"name": " \t\n"},
        {"name": "x" * 121},
        {"name": "zero\x00byte"},
        {"period": "3y"},
        {"mode": "absolute"},
    ],
)
def test_saved_bad_bodies(saved_service, body):
    client, _, headers = saved_service
    response = client.post(COMPARE, headers=headers(), json=COMPARISON | body)
    assert response.status_code == 400, response.text
    assert response.json()["code"] == "invalid_request"
    assert (
        client.post(FOLLOW, headers=headers(), json={"series": "selic", "extra": True}).status_code
        == 400
    )


def test_unfollow_rejects_a_key_the_database_cannot_hold(saved_service):
    client, _, headers = saved_service
    response = client.delete(FOLLOW + "/zero%00byte", headers=headers())
    assert response.status_code == 400, response.text


def test_saved_visibility_and_missing_snapshot(saved_service):
    client, app, headers = saved_service
    version = app.state.reader.acquire()
    derived = next(item.key for item in version.series.values() if item.redistribution == "derived")
    private = next(item.key for item in version.series.values() if item.redistribution == "private")
    for path, body in [
        (FOLLOW, {"series": derived}),
        (COMPARE, COMPARISON | {"series": [derived]}),
    ]:
        _post(client, headers, path, body, "configured-owner")
        for key in [private, "not-in-catalog"]:
            invalid = body | {"series": key if path == FOLLOW else ["selic", key]}
            assert client.post(path, headers=headers(), json=invalid).status_code == 404

    class EmptyReader:
        def acquire(self):
            raise LookupError("no snapshot")

    app.state.reader = EmptyReader()
    for path, body in [(FOLLOW, {"series": "selic"}), (COMPARE, COMPARISON)]:
        assert client.post(path, headers=headers(), json=body).status_code == 503
        items = client.get(path, headers=headers()).json()["items"]
        assert len(items) == 1
        identifier = items[0]["series"] if path == FOLLOW else items[0]["id"]
        assert client.delete(f"{path}/{identifier}", headers=headers()).status_code == 204


def test_watchlist_stocks_can_be_followed_and_compared(saved_service):
    client, _, headers = saved_service
    _member(client, headers, "first")
    assert _post(client, headers, FOLLOW, {"series": "acao_PETR4"})["series"] == "acao_PETR4"
    comparison = COMPARISON | {"series": ["acao_PETR4", "selic", "acao_B3SA3"]}
    assert _post(client, headers, COMPARE, comparison)["series"] == comparison["series"]
    assert client.delete(f"{FOLLOW}/acao_PETR4", headers=headers("first")).status_code == 204


@pytest.mark.parametrize(
    "key", ["acao_XXXX9", "acao_petr4", "acao_ABCD1", "acao_PETR4 ", "PETR4", "acao_PETR444"]
)
def test_stock_keys_outside_the_rule_are_refused(saved_service, key):
    client, _, headers = saved_service
    _member(client, headers, "first")
    assert client.post(FOLLOW, headers=headers("first"), json={"series": key}).status_code == 404
    comparison = COMPARISON | {"series": ["selic", key]}
    assert client.post(COMPARE, headers=headers("first"), json=comparison).status_code == 404


def test_stock_key_rule_against_the_codes_of_the_snapshot():
    codes = frozenset({"PETR4", "B3SA3"})
    assert is_followable_stock_key("acao_PETR4", codes)
    assert is_followable_stock_key("acao_B3SA3", codes)
    for key in ["acao_petr4", "acao_MGLU3", "acao_XXXX9", "acao_PETR4\n", "PETR4", "acao_PETR444"]:
        assert not is_followable_stock_key(key, codes)


def test_the_snapshot_carries_only_the_stocks_of_its_site_slice(saved_service):
    _, app, _ = saved_service
    assert app.state.reader.acquire().stock_codes == {"PETR4", "B3SA3"}


def test_a_plain_series_never_depends_on_the_stock_codes(saved_service):
    _, app, _ = saved_service
    version = app.state.reader.acquire()

    class WithoutStockLookup:
        series = version.series

        @property
        def stock_codes(self):
            raise AssertionError("the stock codes were read for a catalog series")

    require_followable_series(WithoutStockLookup(), "selic")


def test_following_needs_no_repository_files(saved_service, tmp_path, monkeypatch):
    client, _, headers = saved_service
    _member(client, headers, "first")
    monkeypatch.chdir(tmp_path)
    assert _post(client, headers, FOLLOW, {"series": "selic"})["series"] == "selic"
    assert _post(client, headers, FOLLOW, {"series": "acao_PETR4"})["series"] == "acao_PETR4"
    assert _post(client, headers, COMPARE, COMPARISON | {"series": ["selic", "acao_B3SA3"]})[
        "series"
    ] == ["selic", "acao_B3SA3"]


@pytest.mark.parametrize("path,total", [(FOLLOW, 200), (COMPARE, 50)])
def test_saved_parallel_limits(saved_service, store, path, total):
    client, app, headers = saved_service
    identifier = _member(client, headers, "first")
    version = app.state.reader.acquire()
    series = {
        f"series-{index}": SimpleNamespace(redistribution="open") for index in range(total + 1)
    }
    app.state.reader = SimpleNamespace(
        acquire=lambda: SimpleNamespace(series=series | dict(version.series))
    )
    with store.connect() as connection:
        if path == FOLLOW:
            connection.execute(
                "INSERT INTO followed_series(user_id, series) SELECT %s, 'series-' || number FROM generate_series(1, %s) number",
                (identifier, total - 1),
            )
        else:
            connection.execute(
                "INSERT INTO saved_comparisons(id, user_id, name, series, period, mode) "
                "SELECT gen_random_uuid(), %s, 'Rates', ARRAY['selic'], 'all', 'base_100' FROM generate_series(1, %s)",
                (identifier, total - 1),
            )
    barrier = Barrier(2)

    def add(index):
        barrier.wait(timeout=5)
        body = {"series": f"series-{index}"} if path == FOLLOW else COMPARISON
        return client.post(path, headers=headers("first"), json=body)

    with ThreadPoolExecutor(max_workers=2) as workers:
        pending = [workers.submit(add, index) for index in [0, total]]
        responses = [future.result(timeout=15) for future in pending]
    assert sorted(response.status_code for response in responses) == [201, 409]
    assert len(client.get(path, headers=headers("first")).json()["items"]) == total
    if path == FOLLOW:
        winner = next(response.json() for response in responses if response.status_code == 201)
        assert _post(client, headers, path, {"series": winner["series"]}) == winner


def test_followed_page_continues_after_a_key_shaped_like_a_uuid(saved_service):
    client, app, headers = saved_service
    keys = ["6F9619FF-8B86-D011-B42D-00CF4FC964FF", "selic"]
    catalog = {key: SimpleNamespace(redistribution="open") for key in keys}
    app.state.reader = SimpleNamespace(acquire=lambda: SimpleNamespace(series=catalog))
    for key in keys:
        _post(client, headers, FOLLOW, {"series": key}, "configured-owner")
    first = client.get(FOLLOW, headers=headers(), params={"limit": 1}).json()
    second = client.get(
        FOLLOW, headers=headers(), params={"limit": 1, "cursor": first["next_cursor"]}
    )
    assert second.status_code == 200, second.text
    assert [item["series"] for item in first["items"] + second.json()["items"]] == keys


@pytest.mark.parametrize("direct", [False, True])
def test_saved_suspension_and_erasure(saved_service, store, direct):
    client, _, headers = saved_service
    identifier = _member(client, headers, "first")
    followed = _post(client, headers, FOLLOW, {"series": "selic"})
    comparison = _post(client, headers, COMPARE, COMPARISON)
    user_path = f"/account-api/admin/users/{identifier}"
    for status in ["suspended", "active"]:
        assert (
            client.patch(
                user_path, headers=headers(), json={"role": "member", "status": status}
            ).status_code
            == 200
        )
    assert client.get(FOLLOW, headers=headers("first")).json()["items"] == [followed]
    assert client.get(COMPARE, headers=headers("first")).json()["items"] == [comparison]
    if direct:
        with store.connect() as connection:
            connection.execute(
                "UPDATE users SET status = 'deleted', email = '', name = '', refusal_subject_hash = NULL WHERE id = %s",
                (identifier,),
            )
    else:
        assert client.delete("/account-api/me", headers=headers("first")).status_code == 204
    with store.connect() as connection:
        for table in ["followed_series", "saved_comparisons"]:
            assert (
                connection.execute(
                    f"SELECT count(*) FROM {table} WHERE user_id = %s", (identifier,)
                ).fetchone()[0]
                == 0
            )


def test_saved_catalog_removal(saved_service):
    client, app, headers = saved_service
    followed = _post(client, headers, FOLLOW, {"series": "selic"}, "configured-owner")
    saved = _post(client, headers, COMPARE, COMPARISON, "configured-owner")
    app.state.reader = SimpleNamespace(acquire=lambda: SimpleNamespace(series={}))
    assert client.get(FOLLOW, headers=headers()).json()["items"] == [followed]
    assert client.get(COMPARE, headers=headers()).json()["items"] == [saved]
    assert client.delete(FOLLOW + "/selic", headers=headers()).status_code == 204
    assert client.delete(COMPARE + "/" + saved["id"], headers=headers()).status_code == 204
