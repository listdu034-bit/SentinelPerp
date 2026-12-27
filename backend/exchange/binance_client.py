"""Read-only Binance USDⓈ-M futures balance client via ccxt.binanceusdm.

Hard rule: uses ccxt (no hand-written signing) and exposes ONLY fetch_balance.
No order, position-modifying, or leverage methods are wired anywhere.
"""

from __future__ import annotations

import math
from collections.abc import Callable
from typing import Any, TypedDict

import ccxt.async_support as ccxt

from backend.exchange.contracts import (
    AccountBalance,
    AccountConfig,
    ExchangeError,
    ExchangeUnavailable,
)
from backend.exchange.key_store import Credentials


class BinanceFuturesBalance(TypedDict):
    wallet: float | None
    upl: float | None
    equity: float | None
    available: float | None


def _finite(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        num = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return num if math.isfinite(num) else None


def parse_binance_futures_balance(raw: Any) -> BinanceFuturesBalance:
    """Normalize a ccxt binanceusdm fetch_balance() payload into futures totals."""
    if not isinstance(raw, dict):
        raise ExchangeError("币安余额响应格式无效")
    info = raw.get("info") if isinstance(raw.get("info"), dict) else {}
    usdt = raw.get("USDT") if isinstance(raw.get("USDT"), dict) else {}

    wallet = _finite(info.get("totalWalletBalance"))
    if wallet is None:
        wallet = _finite(usdt.get("total"))

    upl = _finite(info.get("totalUnrealizedProfit"))

    equity = _finite(info.get("totalMarginBalance"))
    if equity is None and wallet is not None and upl is not None:
        equity = wallet + upl
    elif equity is None:
        equity = wallet

    available = _finite(info.get("availableBalance"))
    if available is None:
        available = _finite(usdt.get("free"))

    return {
        "wallet": wallet,
        "upl": upl,
        "equity": equity,
        "available": available,
    }


def _default_ccxt_factory(config: dict[str, Any]) -> Any:
    return ccxt.binanceusdm(config)


class BinanceReadOnlyClient:
    """Strictly read-only Binance USDⓈ-M futures client (fetch_balance only)."""

    def __init__(
        self,
        keys: Credentials,
        env: str = "live",
        *,
        timeout_ms: int = 10_000,
        exchange_factory: Callable[[dict[str, Any]], Any] | None = None,
    ) -> None:
        if env != "live":
            raise ValueError("Invalid Binance environment")
        self._api_key = keys["api_key"].get_secret_value()
        self._secret_key = keys["secret_key"].get_secret_value()
        self._timeout_ms = int(timeout_ms)
        self._exchange_factory = exchange_factory or _default_ccxt_factory

    async def fetch_futures_balance(self) -> BinanceFuturesBalance:
        """Fetch USDⓈ-M futures wallet, unrealized PnL, equity, and available."""
        ex = self._exchange_factory(
            {
                "apiKey": self._api_key,
                "secret": self._secret_key,
                "enableRateLimit": True,
                "timeout": self._timeout_ms,
                "options": {"defaultType": "future"},
            }
        )
        try:
            raw = await ex.fetch_balance()
        except (ccxt.AuthenticationError, ccxt.PermissionDenied) as exc:
            raise ExchangeError(
                "币安密钥验证失败，请检查只读 API Key、Secret Key 和 IP 白名单。",
                auth_error=True,
            ) from exc
        except (
            ccxt.NetworkError,
            ccxt.ExchangeNotAvailable,
            ccxt.RequestTimeout,
            TimeoutError,
            OSError,
        ) as exc:
            raise ExchangeUnavailable(f"币安暂不可达：{type(exc).__name__}") from exc
        except ccxt.BaseError as exc:
            raise ExchangeError(f"币安接口返回错误：{str(exc)[:160]}") from exc
        finally:
            close = getattr(ex, "close", None)
            if close is not None:
                await close()
        return parse_binance_futures_balance(raw)

    async def account_config(self) -> AccountConfig:
        """Verify Binance read-only keys by invoking fetch_balance once."""
        await self.fetch_futures_balance()
        return {
            "uid": None,
            "acct_lv": None,
            "pos_mode": None,
            "perm": "read_only",
            "ip": None,
            "label": "USDⓈ-M 只读",
        }

    async def account_instruments(self) -> list[dict]:
        return []

    async def balance(self) -> AccountBalance:
        snap = await self.fetch_futures_balance()
        return {
            "total_eq": snap["equity"],
            "avail_usdt": snap["available"],
            "upl": snap["upl"],
        }

    async def positions(self) -> list[dict]:
        return []

    async def pending_orders(self) -> list[dict]:
        return []

    async def fills(self, days: int = 7) -> list[dict]:
        del days
        return []


def create_binance_client(
    settings: Any, keys: Credentials, env: str = "live"
) -> BinanceReadOnlyClient:
    del settings
    return BinanceReadOnlyClient(keys, env)
