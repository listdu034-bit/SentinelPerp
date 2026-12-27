"""Exchange connections available to the API and settings page."""

from collections.abc import Callable
from dataclasses import dataclass

from backend.config.settings import Settings
from backend.exchange.binance_client import create_binance_client
from backend.exchange.contracts import ExchangeClient
from backend.exchange.key_store import Credentials
from backend.exchange.okx_adapter import create_okx_client


@dataclass(frozen=True)
class CredentialField:
    id: str
    label: str


@dataclass(frozen=True)
class ExchangeAdapter:
    id: str
    name: str
    envs: tuple[str, ...]
    fields: tuple[CredentialField, ...]
    factory: Callable[[Settings, Credentials, str], ExchangeClient] | None = None

    @property
    def supported(self) -> bool:
        return self.factory is not None


_API_KEYS = (
    CredentialField("api_key", "API Key"),
    CredentialField("secret_key", "Secret Key"),
)
_PASSPHRASE = CredentialField("passphrase", "Passphrase")
_ENVS = ("live",)

EXCHANGES = {
    adapter.id: adapter
    for adapter in (
        ExchangeAdapter(
            "okx", "OKX", _ENVS, (*_API_KEYS, _PASSPHRASE), create_okx_client
        ),
        ExchangeAdapter("binance", "Binance", _ENVS, _API_KEYS, create_binance_client),
        ExchangeAdapter("bybit", "Bybit", _ENVS, _API_KEYS),
        ExchangeAdapter("bitget", "Bitget", _ENVS, (*_API_KEYS, _PASSPHRASE)),
    )
}
