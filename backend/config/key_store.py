"""Encrypted, atomic operator configuration; the encryption key stays in env."""

import os
import tempfile
from pathlib import Path

from cryptography.fernet import Fernet, InvalidToken


class KeyStore:
    def __init__(self, settings):
        self.path = Path(settings.openai_key_file)
        self.secret = settings.settings_encryption_key.get_secret_value()

    def cipher(self):
        try:
            return Fernet(self.secret.encode())
        except (ValueError, TypeError):
            raise ValueError("请配置有效的 SETTINGS_ENCRYPTION_KEY") from None

    def read(self):
        if not self.path.exists():
            return None  # No override: use deployment environment.
        try:
            return self.cipher().decrypt(self.path.read_bytes()).decode()
        except (InvalidToken, UnicodeError):
            raise ValueError(
                "密钥配置无法解密，请检查 SETTINGS_ENCRYPTION_KEY"
            ) from None

    def write(self, key):
        encrypted = self.cipher().encrypt(key.encode())
        self.path.parent.mkdir(parents=True, exist_ok=True)
        fd, name = tempfile.mkstemp(dir=self.path.parent)
        try:
            with os.fdopen(fd, "wb") as output:
                output.write(encrypted)
                output.flush()
                os.fsync(output.fileno())
            os.replace(name, self.path)
        finally:
            if os.path.exists(name):
                os.unlink(name)


def load_openai_key(settings):
    """Apply a persisted override before constructing any AI clients."""
    from pydantic import SecretStr

    value = KeyStore(settings).read()
    if value is not None:
        settings.openai_api_key = SecretStr(value)
