"""The existing CLI must invoke real migrations with isolated service settings."""

from datetime import UTC, datetime
from importlib.resources import files
from uuid import uuid4

from ofl.cli import main
from ofl.cruzeiro.keys import KeyRequest, create


def test_migration_command(empty_store, monkeypatch, capsys):
    monkeypatch.setenv("OFL_CRUZEIRO_DATABASE_URL", empty_store.migration_url)
    monkeypatch.delenv("OFL_CRUZEIRO_KEY_PEPPER", raising=False)
    monkeypatch.delenv("OFL_CRUZEIRO_FIRST_OWNER_SUBJECT", raising=False)
    arguments = ["cruzeiro-migrate", "--serving-role", empty_store.serving_role]
    assert main(arguments) == 0
    expected = len(list(files("ofl.cruzeiro").joinpath("migrations").iterdir()))
    assert f"migrations applied: {expected}" in capsys.readouterr().out
    assert main(arguments) == 0
    assert "migrations applied: 0" in capsys.readouterr().out


def test_usage_command_prints_weekly_table(store, owner, monkeypatch, capsys):
    monkeypatch.setenv("OFL_CRUZEIRO_DATABASE_URL", store.migration_url)
    today = datetime.now(UTC).date()
    with store.connect() as connection:
        issued = create(
            connection,
            owner,
            KeyRequest(name="pilot", scopes=("catalog:read",)),
            store.settings,
            request_id=uuid4(),
        )
        connection.execute(
            "SELECT record_key_usage(%s, %s, 'api_data', 'catálogo', false)", (issued.key.id, today)
        )
    assert main(["cruzeiro-usage", "--weeks", "4", "--prune"]) == 0
    header, usage = capsys.readouterr().out.splitlines()
    year, week, _ = today.isocalendar()
    assert header.split() == [
        "Key",
        "ID",
        "ISO",
        "week",
        "Days",
        "Requests",
        "Errors",
        "Families",
        "Kinds",
        "(requests)",
    ]
    assert usage.split() == [
        issued.key.id,
        f"{year:04}-W{week:02}",
        "1",
        "1",
        "0",
        "api_data",
        "catálogo=1",
    ]


def test_public_api_command_without_admission_owner(monkeypatch):
    import uvicorn  # noqa: PLC0415

    monkeypatch.setenv("OFL_CRUZEIRO_KEY_PEPPER", "cli-test-pepper-" * 3)
    monkeypatch.setenv("OFL_CRUZEIRO_SNAPSHOT_URL", "http://localhost/")
    monkeypatch.delenv("OFL_CRUZEIRO_FIRST_OWNER_SUBJECT", raising=False)
    calls = []

    def run(app, **options):
        calls.append(options)
        assert not hasattr(app.state.settings, "first_owner_subject")

    monkeypatch.setattr(uvicorn, "run", run)
    assert main(["cruzeiro-api", "--host", "127.0.0.1", "--port", "8123"]) == 0
    assert calls == [
        {
            "host": "127.0.0.1",
            "port": 8123,
            "workers": 1,
            "access_log": False,
            "server_header": False,
            "timeout_graceful_shutdown": 10,
        }
    ]
