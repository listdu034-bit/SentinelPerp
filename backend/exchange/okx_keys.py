"""Credential fields required by the OKX signing client."""

from typing import Literal

from pydantic import BaseModel, ConfigDict

from backend.exchange.key_store import Credential

OkxEnv = Literal["demo", "live"]


class OkxKeys(BaseModel):
    model_config = ConfigDict(hide_input_in_errors=True)

    api_key: Credential
    secret_key: Credential
    passphrase: Credential
