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
