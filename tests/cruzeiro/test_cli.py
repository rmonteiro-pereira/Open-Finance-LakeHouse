"""The existing CLI must invoke real migrations with isolated service settings."""

from ofl.cli import main


def test_migration_command(empty_store, monkeypatch, capsys):
    monkeypatch.setenv("OFL_CRUZEIRO_DATABASE_URL", empty_store.migration_url)
    monkeypatch.setenv(
        "OFL_CRUZEIRO_KEY_PEPPER", empty_store.settings.key_pepper.get_secret_value()
    )
    monkeypatch.setenv("OFL_CRUZEIRO_FIRST_OWNER_SUBJECT", "configured-owner")
    arguments = ["cruzeiro-migrate", "--serving-role", empty_store.serving_role]
    assert main(arguments) == 0
    assert "migrations applied: 2" in capsys.readouterr().out
    assert main(arguments) == 0
    assert "migrations applied: 0" in capsys.readouterr().out
