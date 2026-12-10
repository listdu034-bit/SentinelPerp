"""Encrypted credential storage shared by all exchange adapters."""

import json
import os
import re
import tempfile
from datetime import datetime
from pathlib import Path
from typing import Annotated

from pydantic import AfterValidator, BaseModel, ConfigDict, SecretStr, TypeAdapter

from backend.config.key_store import KeyStore


def _validate_secret(value: SecretStr) -> SecretStr:
    secret = value.get_secret_value().strip()
    if not 1 <= len(secret) <= 128:
        raise ValueError("请输入 1–128 个字符")
    return SecretStr(secret)


Credential = Annotated[SecretStr, AfterValidator(_validate_secret)]
Credentials = dict[str, Credential]
credentials_json = TypeAdapter(Credentials)


class SavedExchangeKeys(BaseModel):
    model_config = ConfigDict(hide_input_in_errors=True)

    keys: Credentials
    perm: str | None = None
    ip: str | None = None
    label: str | None = None
    uid: str | None = None
    saved_at: datetime

    def status(self, primary_field: str):
        value = self.keys[primary_field].get_secret_value()
        return {
            "configured": True,
            "masked_api_key": "••••" + (value[-4:] if len(value) > 4 else ""),
            "perm": self.perm,
            "ip_bound": bool(self.ip),
            "label": self.label,
            "saved_at": self.saved_at,
        }


class ExchangeKeyStore:
    def __init__(self, settings_store: KeyStore):
        self._settings_store = settings_store

    def _path(self, exchange: str, env: str) -> Path:
        if not all(re.fullmatch(r"[a-z0-9-]+", part) for part in (exchange, env)):
            raise ValueError("Invalid exchange slot")
        return self._settings_store.directory / f"exchange_{exchange}_{env}.enc"

    def save(self, exchange: str, env: str, record: SavedExchangeKeys) -> None:
        path = self._path(exchange, env)
        payload = record.model_dump(mode="json")
        payload["keys"] = {
            name: value.get_secret_value() for name, value in record.keys.items()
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

    def load(self, exchange: str, env: str) -> SavedExchangeKeys | None:
        try:
            encrypted = self._path(exchange, env).read_bytes()
        except FileNotFoundError:
            return None
        return SavedExchangeKeys.model_validate_json(
            self._settings_store._cipher().decrypt(encrypted)
        )

    def delete(self, exchange: str, env: str) -> None:
        self._path(exchange, env).unlink(missing_ok=True)
