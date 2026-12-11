"""Read-only exchange adapter contract used by the account API."""

from typing import Protocol, TypedDict


class AccountConfig(TypedDict):
    uid: str | None
    acct_lv: str | None
    pos_mode: str | None
    perm: str | None
    ip: str | None
    label: str | None


class AccountBalance(TypedDict):
    total_eq: float | None
    avail_usdt: float | None
    upl: float | None


class ExchangeClient(Protocol):
    async def account_config(self) -> AccountConfig: ...

    async def account_instruments(self) -> list[dict]: ...

    async def balance(self) -> AccountBalance: ...

    async def positions(self) -> list[dict]: ...

    async def pending_orders(self) -> list[dict]: ...

    async def fills(self, days: int = 7) -> list[dict]: ...


class ExchangeError(Exception):
    def __init__(self, message: str, *, auth_error: bool = False):
        self.auth_error = auth_error
        super().__init__(message)


class ExchangeUnavailable(Exception):
    pass
