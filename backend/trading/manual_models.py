"""Validated request shapes for manual OKX orders."""

from decimal import Decimal
from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

Positive = Annotated[Decimal, Field(gt=0, max_digits=24, decimal_places=12)]
Symbol = Annotated[str, Field(pattern=r"^[A-Z0-9]+-USDT-SWAP$", max_length=80)]
OrderID = Annotated[str, Field(pattern=r"^[0-9]{1,32}$")]
Side = Literal["long", "short"]
Env = Literal["demo", "live"]


class ManualModel(BaseModel):
    model_config = ConfigDict(extra="forbid", hide_input_in_errors=True)


class ManualSettings(ManualModel):
    enabled: Annotated[bool, Field(strict=True)] = False
    max_notional_usdt: Positive = Decimal(20)
    max_positions: Annotated[int, Field(strict=True, ge=1, le=2147483647)] = 2
    max_leverage: Annotated[int, Field(strict=True, ge=1, le=5)] = 1
    daily_loss_usdt: Positive = Decimal(10)


class Place(ManualModel):
    action: Literal["place"]
    symbol: Symbol
    side: Side
    type: Literal["market", "limit"]
    notional_usdt: Positive | None = None
    size: Positive | None = None
    px: Positive | None = None
    leverage: Annotated[int, Field(strict=True, ge=1, le=5)]
    sl_px: Positive
    tp_px: Positive | None = None

    @model_validator(mode="after")
    def validate_order(self):
        if (self.notional_usdt is None) == (self.size is None):
            raise ValueError("请选择金额或合约张数")
        if (self.type == "limit") != (self.px is not None):
            raise ValueError("限价单必须填写价格")
        return self


class Amend(ManualModel):
    action: Literal["amend"]
    ord_id: OrderID
    new_px: Positive | None = None
    new_size: Positive | None = None

    @model_validator(mode="after")
    def require_change(self):
        if self.new_px is None and self.new_size is None:
            raise ValueError("请填写新价格或新数量")
        return self


class Cancel(ManualModel):
    action: Literal["cancel"]
    ord_id: OrderID


class Close(ManualModel):
    action: Literal["close"]
    symbol: Symbol
    side: Side


class AmendTPSL(ManualModel):
    action: Literal["amend_tpsl"]
    algo_id: OrderID
    sl_px: Positive | None = None
    tp_px: Positive | None = None

    @model_validator(mode="after")
    def require_change(self):
        if self.sl_px is None and self.tp_px is None:
            raise ValueError("请填写新止损或止盈价")
        return self


class CancelTPSL(ManualModel):
    action: Literal["cancel_tpsl"]
    algo_id: OrderID


Action = Annotated[
    Place | Amend | Cancel | Close | AmendTPSL | CancelTPSL,
    Field(discriminator="action"),
]
