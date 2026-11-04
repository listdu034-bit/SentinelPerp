import logging
from pathlib import Path

import pytest
from cryptography.fernet import Fernet

from backend.config import migrate_key
from backend.config.key_store import AIConfig, warn_encryption_key
from backend.config.settings import Settings


@pytest.fixture
def setup(tmp_path):
    old, new = Fernet.generate_key(), Fernet.generate_key()
    settings = Settings(
        _env_file=None,
        ai_settings_dir=str(tmp_path),
        openai_key_file=str(tmp_path / "external.enc"),
        settings_encryption_key=new.decode(),
    )
    (tmp_path / "fernet.key").write_bytes(old)
    store = settings.ai_store()
    store.save(AIConfig(api_key="secret-api-key", model="gpt-4o-mini"))
    return settings, old, new


def snapshot(directory):
    return {
        str(p.relative_to(directory)): p.read_bytes()
        for p in Path(directory).rglob("*")
        if p.is_file()
    }


def test_preview(setup):
    settings, _, _ = setup
    before = snapshot(settings.ai_settings_dir)
    migrate_key.migrate(settings)
    assert snapshot(settings.ai_settings_dir) == before


@pytest.mark.parametrize("same", [False, True])
def test_apply(setup, same, capsys):
    settings, old, new = setup
    if same:
        from pydantic import SecretStr

        settings.settings_encryption_key = SecretStr(old.decode())
    marker = settings.ai_store().disabled_path
    marker.touch()
    migrate_key.migrate(settings, True)
    assert not settings.ai_store().key_path.exists()
    assert marker.read_bytes() == b""
    assert settings.ai_store().load().api_key.get_secret_value() == "secret-api-key"
    output = capsys.readouterr().out
    for secret in (old.decode(), new.decode(), "secret-api-key"):
        assert secret not in output
    for backup in Path(settings.ai_settings_dir).glob("backup-*"):
        assert backup.stat().st_mode & 0o777 == 0o700
        assert all(
            p.stat().st_mode & 0o777 == 0o600 for p in backup.rglob("*") if p.is_file()
        )


def test_legacy(setup):
    settings, old, new = setup
    store = settings.ai_store()
    store.path.unlink()
    for path in store.legacy_paths:
        path.write_bytes(Fernet(old).encrypt(b"legacy-api-key"))
    migrate_key.migrate(settings, True)
    for path in store.legacy_paths:
        assert Fernet(new).decrypt(path.read_bytes()) == b"legacy-api-key"
    assert settings.ai_store().load().api_key.get_secret_value() == "legacy-api-key"


def test_corrupt_is_unchanged(setup):
    settings, _, _ = setup
    settings.ai_store().legacy_path.write_bytes(b"bad")
    before = snapshot(settings.ai_settings_dir)
    with pytest.raises(ValueError):
        migrate_key.migrate(settings, True)
    assert snapshot(settings.ai_settings_dir) == before


def test_retry_after_replace(setup, monkeypatch):
    settings, _, new = setup
    replace = migrate_key.os.replace

    def interrupted(source, target):
        if Path(source).name == "fernet.key":
            raise OSError("interrupted")
        return replace(source, target)

    monkeypatch.setattr(migrate_key.os, "replace", interrupted)
    with pytest.raises(OSError):
        migrate_key.migrate(settings, True)
    assert Fernet(new).decrypt(settings.ai_store().path.read_bytes())
    monkeypatch.setattr(migrate_key.os, "replace", replace)
    migrate_key.migrate(settings, True)
    assert settings.ai_store().load().api_key.get_secret_value() == "secret-api-key"


def test_key_only_and_no_key(setup):
    settings, _, _ = setup
    settings.ai_store().path.unlink()
    migrate_key.migrate(settings, True)
    before = snapshot(settings.ai_settings_dir)
    migrate_key.migrate(settings, True)
    assert snapshot(settings.ai_settings_dir) == before


@pytest.mark.parametrize("secret", ["", "invalid-sensitive-key"])
def test_invalid_environment(tmp_path, monkeypatch, capsys, secret):
    monkeypatch.setenv("AI_SETTINGS_DIR", str(tmp_path))
    monkeypatch.setenv("SETTINGS_ENCRYPTION_KEY", secret)
    assert migrate_key.main([]) == 1
    assert "invalid-sensitive-key" not in capsys.readouterr().out


@pytest.mark.parametrize("configured", [False, True])
def test_warnings(setup, caplog, configured):
    from pydantic import SecretStr

    settings, old, new = setup
    if not configured:
        settings.settings_encryption_key = SecretStr("")
    with caplog.at_level(logging.WARNING):
        warn_encryption_key(settings)
    assert ("ignored" if configured else "unset") in caplog.text
    assert old.decode() not in caplog.text
    assert new.decode() not in caplog.text
    assert "secret-api-key" not in caplog.text


def test_warning_check_failure(setup, monkeypatch):
    settings, _, _ = setup
    monkeypatch.setattr(Path, "exists", lambda self: (_ for _ in ()).throw(OSError()))
    warn_encryption_key(settings)


@pytest.mark.parametrize("apply", [False, True])
def test_invalid_config_keeps_key_and_retries_fail(setup, monkeypatch, capsys, apply):
    settings, old, new = setup
    store = settings.ai_store()
    invalid_plain = b'{"provider":"openai","api_key":"sensitive-invalid-key"}'
    original = Fernet(old).encrypt(invalid_plain)
    store.path.write_bytes(original)
    monkeypatch.setattr(migrate_key, "Settings", lambda **kwargs: settings)

    before = snapshot(store.directory)
    entries = sorted(
        str(p.relative_to(store.directory)) for p in store.directory.rglob("*")
    )
    for _ in range(2):
        assert migrate_key.main(["--apply"] if apply else []) == 1
        assert snapshot(store.directory) == before
        assert (
            sorted(
                str(p.relative_to(store.directory)) for p in store.directory.rglob("*")
            )
            == entries
        )
        assert not list(store.directory.glob("backup-*"))
        assert store.key_path.read_bytes() == old
        assert Fernet(old).decrypt(store.path.read_bytes()) == invalid_plain
        output = capsys.readouterr().out
        assert "Migration failed" in output
        assert "Migration complete" not in output
        assert "no migration needed" not in output
        for secret in (old.decode(), new.decode(), "sensitive-invalid-key"):
            assert secret not in output

    # Repairing the configuration allows the same migration to finish normally.
    store.save(AIConfig(api_key="repaired-api-key", model="gpt-4o-mini"))
    assert migrate_key.main(["--apply"]) == 0
    assert not store.key_path.exists()
    assert settings.ai_store().load().api_key.get_secret_value() == "repaired-api-key"
