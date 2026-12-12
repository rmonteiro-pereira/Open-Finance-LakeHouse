"""The existing CLI must invoke real migrations with isolated service settings."""

from importlib.resources import files

from ofl.cli import main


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
