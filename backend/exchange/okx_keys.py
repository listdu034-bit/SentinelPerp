"""Encrypted storage for OKX account credentials."""

import json
import os
import tempfile
from datetime import datetime
from pathlib import Path
from typing import Literal

from pydantic import BaseModel, ConfigDict, SecretStr, field_validator

from backend.config.key_store import KeyStore

OkxEnv = Literal["demo", "live"]


class OkxKeys(BaseModel):
    model_config = ConfigDict(hide_input_in_errors=True)

    api_key: SecretStr
    secret_key: SecretStr
    passphrase: SecretStr

    @field_validator("api_key", "secret_key", "passphrase")
    @classmethod
    def validate_secret(cls, value: SecretStr) -> SecretStr:
        secret = value.get_secret_value().strip()
        if not 1 <= len(secret) <= 128:
            raise ValueError("请输入 1–128 个字符")
        return SecretStr(secret)

    @property
    def masked_api_key(self) -> str:
        key = self.api_key.get_secret_value()
        return "••••" + (key[-4:] if len(key) > 4 else "")


class SavedOkxKeys(BaseModel):
    model_config = ConfigDict(hide_input_in_errors=True)

    keys: OkxKeys
    perm: str | None = None
    ip: str | None = None
    label: str | None = None
    uid: str | None = None
    saved_at: datetime

    def status(self):
        return {
            "configured": True,
            "masked_api_key": self.keys.masked_api_key,
            "perm": self.perm,
            "ip_bound": bool(self.ip),
            "label": self.label,
            "saved_at": self.saved_at,
        }


class OkxKeyStore:
    def __init__(self, settings_store: KeyStore):
        self._settings_store = settings_store

    def _path(self, env: OkxEnv) -> Path:
        return (
            self._settings_store.directory
            / {
                "demo": "okx_demo.enc",
                "live": "okx_live.enc",
            }[env]
        )

    def save(self, env: OkxEnv, record: SavedOkxKeys) -> None:
        path = self._path(env)
        payload = record.model_dump(mode="json")
        payload["keys"] = {
            name: getattr(record.keys, name).get_secret_value()
            for name in OkxKeys.model_fields
        }
        encrypted = self._settings_store._cipher().encrypt(json.dumps(payload).encode())
        fd, temporary = tempfile.mkstemp(dir=path.parent)
        try:
            with os.fdopen(fd, "wb") as stream:
                stream.write(encrypted)
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(temporary, path)
        finally:
            Path(temporary).unlink(missing_ok=True)

    def load(self, env: OkxEnv) -> SavedOkxKeys | None:
        try:
            encrypted = self._path(env).read_bytes()
        except FileNotFoundError:
            return None
        return SavedOkxKeys.model_validate_json(
            self._settings_store._cipher().decrypt(encrypted)
        )

    def delete(self, env: OkxEnv) -> None:
        self._path(env).unlink(missing_ok=True)
