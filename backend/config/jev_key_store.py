"""Separate encrypted settings slot for the Jev (TypeSafe AI) API key.

Coexists with the DeepSeek/OpenAI/Claude AI key store (`ai_config.enc`) and
never modifies or overwrites it.
"""

import json
import os
import tempfile
from pathlib import Path
from urllib.parse import urlsplit

from pydantic import BaseModel, Field, SecretStr, field_validator, model_validator

DEFAULT_JEV_BASE_URL = "https://api.typesafe.ai"
DEFAULT_JEV_MODEL = "jev-latest"


class JevConfig(BaseModel):
    api_key: SecretStr
    base_url: str = DEFAULT_JEV_BASE_URL
    model: str = Field(default=DEFAULT_JEV_MODEL, min_length=1, max_length=200)

    @field_validator("api_key")
    @classmethod
    def validate_key(cls, value: SecretStr) -> SecretStr:
        key = value.get_secret_value()
        if not 8 <= len(key) <= 4096 or any(ord(c) < 33 or ord(c) > 126 for c in key):
            raise ValueError("API Key must contain 8–4096 non-whitespace characters")
        return value

    @field_validator("model")
    @classmethod
    def validate_model(cls, value: str) -> str:
        if not value.strip() or any(ord(c) < 32 for c in value):
            raise ValueError("Invalid model name")
        return value.strip()

    @model_validator(mode="after")
    def validate_url(self) -> "JevConfig":
        self.base_url = (self.base_url.strip() or DEFAULT_JEV_BASE_URL).rstrip("/")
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


class JevKeyStore:
    """Atomic Fernet-encrypted file store for the Jev API key."""

    def __init__(self, ai_store) -> None:
        self._ai_store = ai_store
        self.directory: Path = Path(ai_store.directory)
        self.path: Path = self.directory / "jev_config.enc"
        self.disabled_path: Path = self.directory / "jev_config.disabled"

    def save(self, config: JevConfig) -> None:
        payload = {
            "api_key": config.api_key.get_secret_value(),
            "base_url": config.base_url,
            "model": config.model,
        }
        encrypted = self._ai_store._cipher().encrypt(json.dumps(payload).encode())
        fd, temporary = tempfile.mkstemp(dir=self.directory)
        try:
            with os.fdopen(fd, "wb") as stream:
                stream.write(encrypted)
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(temporary, self.path)
            self.disabled_path.unlink(missing_ok=True)
        finally:
            Path(temporary).unlink(missing_ok=True)

    def load(self) -> JevConfig | None:
        if self.disabled_path.exists() or not self.path.exists():
            return None
        raw = self._ai_store._cipher().decrypt(self.path.read_bytes())
        return JevConfig.model_validate_json(raw)

    def delete(self) -> None:
        self.directory.mkdir(parents=True, exist_ok=True, mode=0o700)
        self.disabled_path.touch(mode=0o600)
        self.path.unlink(missing_ok=True)


def mask_jev_key(config: JevConfig) -> str:
    return "••••••••" + config.api_key.get_secret_value()[-4:]
