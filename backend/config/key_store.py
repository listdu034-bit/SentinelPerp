"""Encrypted, atomic storage for the active AI provider configuration."""

import json
import logging
import os
import tempfile
from pathlib import Path
from typing import Literal
from urllib.parse import urlsplit

from cryptography.fernet import Fernet
from pydantic import BaseModel, Field, SecretStr, field_validator, model_validator

DEFAULT_URLS = {
    "openai": "https://api.openai.com/v1",
    "claude": "https://api.anthropic.com",
    "deepseek": "https://api.deepseek.com/v1",
}
MODELS = {
    "deepseek": ["deepseek-v4-pro", "deepseek-flash"],
    "openai": ["gpt-4o", "gpt-4o-mini", "gpt-4-turbo"],
    "claude": [
        "claude-3-5-sonnet-20241022",
        "claude-3-5-haiku-20241022",
        "claude-3-opus-20240229",
    ],
}


class AIConfig(BaseModel):
    provider: Literal["openai", "claude", "deepseek"] = "openai"
    api_key: SecretStr
    base_url: str = ""
    model: str = Field(min_length=1, max_length=200)

    @field_validator("api_key")
    @classmethod
    def validate_key(cls, value):
        key = value.get_secret_value()
        if not 8 <= len(key) <= 4096 or any(ord(c) < 33 or ord(c) > 126 for c in key):
            raise ValueError("API Key must contain 8–4096 non-whitespace characters")
        return value

    @field_validator("model")
    @classmethod
    def validate_model(cls, value):
        if not value.strip() or any(ord(c) < 32 for c in value):
            raise ValueError("Invalid model name")
        return value.strip()

    @model_validator(mode="after")
    def validate_url(self):
        self.base_url = (self.base_url.strip() or DEFAULT_URLS[self.provider]).rstrip(
            "/"
        )
        if any(c.isspace() or ord(c) < 33 for c in self.base_url):
            raise ValueError("Base URL cannot contain whitespace")
        url = urlsplit(self.base_url)
        if (
            url.scheme not in ("http", "https")
            or not url.hostname
            or url.username
            or url.password
            or url.query
            or url.fragment
        ):
            raise ValueError(
                "Base URL must be an HTTP(S) URL without credentials, query or fragment"
            )
        try:
            url.port
        except ValueError as exc:
            raise ValueError("Invalid Base URL port") from exc
        return self


class KeyStore:
    def __init__(
        self,
        directory="/app/settings",
        encryption_key="",
        legacy_path=None,
        legacy_model="gpt-4o-mini",
    ):
        self.directory = Path(directory)
        self.secret = encryption_key
        self.legacy_model = legacy_model
        self.path = self.directory / "ai_config.enc"
        self.key_path = self.directory / "fernet.key"
        self.disabled_path = self.directory / "ai_config.disabled"
        self.legacy_path = self.directory / "openai_key.enc"
        self.legacy_paths = tuple(
            dict.fromkeys(
                [
                    Path(legacy_path) if legacy_path else self.legacy_path,
                    self.legacy_path,
                    self.directory / "openai-key.enc",
                ]
            )
        )

    def _cipher(self):
        self.directory.mkdir(parents=True, exist_ok=True, mode=0o700)
        if self.secret and not self.key_path.exists():
            return Fernet(self.secret.encode())
        if not self.key_path.exists():
            fd, temporary = tempfile.mkstemp(dir=self.directory)
            try:
                with os.fdopen(fd, "wb") as stream:
                    stream.write(Fernet.generate_key())
                    stream.flush()
                    os.fsync(stream.fileno())
                try:
                    # Publish the complete key atomically, without replacing a
                    # key concurrently created by another API process.
                    os.link(temporary, self.key_path)
                except FileExistsError:
                    pass
            finally:
                Path(temporary).unlink(missing_ok=True)
        return Fernet(self.key_path.read_bytes())

    def save(self, config):
        payload = config.model_dump()
        payload["api_key"] = config.api_key.get_secret_value()
        encrypted = self._cipher().encrypt(json.dumps(payload).encode())
        fd, temporary = tempfile.mkstemp(dir=self.directory)
        try:
            with os.fdopen(fd, "wb") as stream:
                stream.write(encrypted)
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(temporary, self.path)
            self.disabled_path.unlink(missing_ok=True)
            for legacy in self.legacy_paths:
                legacy.unlink(missing_ok=True)
        finally:
            Path(temporary).unlink(missing_ok=True)

    def load(self):
        if self.path.exists():
            return AIConfig.model_validate_json(
                self._cipher().decrypt(self.path.read_bytes())
            )
        for legacy in self.legacy_paths:
            if not legacy.exists():
                continue
            cipher = Fernet(self.secret.encode()) if self.secret else self._cipher()
            key = cipher.decrypt(legacy.read_bytes()).decode()
            if not key:
                self.delete()
                return None
            config = AIConfig(api_key=key, model=self.legacy_model)
            self.save(config)
            return config
        return None

    def delete(self):
        self.directory.mkdir(parents=True, exist_ok=True, mode=0o700)
        self.disabled_path.touch(mode=0o600)
        self.path.unlink(missing_ok=True)
        for legacy in self.legacy_paths:
            legacy.unlink(missing_ok=True)


def load_openai_key(settings):
    """Compatibility for deployments whose startup still calls the legacy loader."""
    config = settings.ai_config()
    settings.openai_api_key = SecretStr(
        config.api_key.get_secret_value()
        if config is not None and config.provider == "openai"
        else ""
    )


def warn_encryption_key(settings):
    """Report deployment key selection without reading or logging secrets."""
    logger = logging.getLogger(__name__)
    try:
        store = settings.ai_store()
        if not store.secret:
            logger.warning(
                "SETTINGS_ENCRYPTION_KEY is unset; using colocated fernet.key "
                "(generated automatically if absent). "
                "Set an environment key in production."
            )
        elif store.key_path.exists():
            logger.warning(
                "SETTINGS_ENCRYPTION_KEY is ignored because fernet.key exists; "
                "use python -m backend.config.migrate_key with the API stopped."
            )
    except Exception:
        logger.warning("Unable to check encryption key deployment configuration")
