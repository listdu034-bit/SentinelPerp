"""Light V8 plain-Chinese text builders (stdlib only, safe without numba)."""

from __future__ import annotations

import math


def build_v8_entry_reason_text(
    *,
    rise_pct: float | None,
    oi_24h_pct: float | None,
) -> str:
    """Build one short plain-Chinese sentence strictly from recorded numbers."""
    parts: list[str] = []
    if rise_pct is not None and math.isfinite(rise_pct):
        parts.append(f"三天涨了 {round(rise_pct)}%")
    parts.append("反弹没过前高")
    if oi_24h_pct is not None and math.isfinite(oi_24h_pct):
        drop = abs(oi_24h_pct)
        drop_txt = f"{drop:.1f}%" if drop < 1.0 else f"{round(drop)}%"
        parts.append(f"持仓比昨天少 {drop_txt}")
    parts.append("又在净卖")
    return "，".join(parts)
