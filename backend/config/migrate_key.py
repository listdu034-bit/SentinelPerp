"""Offline migration from a colocated Fernet key to the environment key."""

import argparse
import os
import tempfile
from datetime import datetime, timezone
from pathlib import Path

from cryptography.fernet import Fernet, InvalidToken

from backend.config.key_store import KeyStore
from backend.config.settings import Settings


def atomic_write(path, data):
    fd, temporary = tempfile.mkstemp(dir=path.parent)
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
    finally:
        Path(temporary).unlink(missing_ok=True)


def migrate(settings, apply=False):
    print("API and all processes sharing the settings directory must be stopped.")
    store = settings.ai_store()
    secret = settings.settings_encryption_key.get_secret_value()
    if not secret:
        raise ValueError("SETTINGS_ENCRYPTION_KEY is required")
    try:
        new = Fernet(secret.encode())
    except (ValueError, TypeError):
        raise ValueError("SETTINGS_ENCRYPTION_KEY must be a valid Fernet key") from None
    if not store.key_path.exists():
        print("No fernet.key; no migration needed.")
        return
    old = Fernet(store.key_path.read_bytes())
    originals = {store.key_path: store.key_path.read_bytes()}
    payloads = {}
    replacements = {}
    for path in dict.fromkeys([store.path, *store.legacy_paths]):
        if not path.exists():
            continue
        data = path.read_bytes()
        originals[path] = data
        try:
            plain = old.decrypt(data)
        except InvalidToken:
            try:
                plain = new.decrypt(data)
            except InvalidToken:
                raise ValueError(f"Cannot decrypt file: {path.name}") from None
        payloads[path] = plain
        # Preserve files already encrypted with the target key on retries.
        try:
            new.decrypt(data)
        except InvalidToken:
            encrypted = new.encrypt(plain)
            if new.decrypt(encrypted) != plain:
                raise ValueError("Encryption verification failed")
            replacements[path] = encrypted
    # Validate planned ciphertext before touching the settings directory, including
    # in preview mode. Legacy load() upgrades/deletes files, so isolate its writes.
    with tempfile.TemporaryDirectory() as temporary:
        for path, plain in payloads.items():
            encrypted = replacements.get(path, originals[path])
            if new.decrypt(encrypted) != plain:
                raise ValueError("Encryption verification failed")
            isolated = KeyStore(temporary, secret)
            target = isolated.path if path == store.path else isolated.legacy_path
            target.write_bytes(encrypted)
            isolated.load()
            isolated.path.unlink(missing_ok=True)
    for path in originals:
        print(f"Back up: {path.name}")
    for path in replacements:
        print(f"Re-encrypt: {path.name}")
    print("Configuration verified with KeyStore; move fernet.key into backup last.")
    if not apply:
        print("Preview only; use --apply to write files.")
        return
    backup = Path(
        tempfile.mkdtemp(
            prefix="backup-"
            + datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
            + "-",
            dir=store.directory,
        )
    )
    # Numbered subdirectories also handle legacy files with colliding basenames.
    for index, (path, data) in enumerate(originals.items()):
        parent = backup if path == store.key_path else backup / str(index)
        if parent != backup:
            parent.mkdir(mode=0o700)
        target = parent / path.name
        atomic_write(target, data)
        if target.read_bytes() != data:
            raise ValueError("Backup verification failed")
    for path, data in replacements.items():
        atomic_write(path, data)
    store.key_path.chmod(0o600)
    os.replace(store.key_path, backup / store.key_path.name)
    print(
        "Migration complete. Confirm AI functions work, then move the backup to a "
        "secure location and remove it from the volume: it contains the old key "
        "and ciphertext. Backups are not deleted by this tool."
    )


def main(argv=None):
    parser = argparse.ArgumentParser(
        description=__doc__,
        epilog=(
            "Stop the API and all processes sharing the settings directory "
            "before running."
        ),
    )
    parser.add_argument(
        "--apply", action="store_true", help="apply migration (default: preview)"
    )
    args = parser.parse_args(argv)
    try:
        migrate(Settings(_env_file=None), args.apply)
    except Exception:
        # Never print exception details: validation and IO errors may contain secrets.
        print(
            "Migration failed; check environment key, ciphertext "
            "and filesystem permissions. "
            "Keep the API stopped and retain all backups before retrying."
        )
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
