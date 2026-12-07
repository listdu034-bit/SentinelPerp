"""Phase bounds, metric definitions, nulls, displays and missing context."""

from datetime import datetime, timedelta, timezone

from backend.library.digest import (
    BTC,
    ETH,
    build_digest,
    compute_case_digest,
    phase_bounds,
    prompt_view,
    usable_metric_ids,
)

START = datetime(2026, 11, 28, 14, tzinfo=timezone.utc)
SYMBOL = "ALLO-USDT-SWAP"


def at(minutes):
    return START + timedelta(minutes=minutes)


def case(**changes):
    base = {
        "symbol": SYMBOL,
        "window_start": START,
        "window_end": at(24 * 60),
        "bottom_at": at(60),
        "top_at": at(180),
        "end_bottom_at": at(300),
        "context_symbols": [BTC, ETH],
    }
    base.update(changes)
    return base


def row(minute, symbol=SYMBOL, **fields):
    base = {
        "time": at(minute),
        "symbol": symbol,
        "price_close": None,
        "oi_usd": None,
        "oi_status": None,
        "funding_rate": None,
        "funding_status": None,
        "delta_usd": None,
        "volume_usd": None,
        "trade_status": None,
        "basis_mark_index_bps": None,
        "basis_status": None,
        "obi_10bps": None,
        "obi_10bps_status": None,
        "long_liq_usd": None,
        "short_liq_usd": None,
        "liq_status": None,
        "account_ls_ratio": None,
        "account_ls_status": None,
        "top_account_ls_ratio": None,
        "top_account_ls_status": None,
    }
    base.update(fields)
    return base


def metric(digest, identifier):
    phase, name = identifier.split(".", 1)
    return next(
        item for item in digest["phases"][phase]["metrics"] if item["id"] == identifier
    )


def context_metric(digest, identifier):
    key, phase, _name = identifier.split(".")
    return next(
        item
        for item in digest["context"][key]["phases"][phase]["metrics"]
        if item["id"] == identifier
    )


def test_pre_is_clipped_by_the_window_start():
    bounds = phase_bounds(at(0), at(400), at(30), at(90), at(120))
    assert bounds["pre"] == (at(0), at(30))
    wide = phase_bounds(at(0), at(3000), at(24 * 60 + 120), at(26 * 60), at(27 * 60))
    assert wide["pre"] == (at(120), at(24 * 60 + 120))
    assert wide["launch"] == (at(24 * 60 + 120), at(24 * 60 + 120 + 6 * 60))


def test_rise_price_uses_the_half_open_window():
    # The top minute is the first minute of fall, so rise excludes its close.
    rows = [
        row(60, price_close=10),
        row(179, price_close=12),
        row(180, price_close=30),
        row(299, price_close=15),
        row(300, price_close=9),
    ]
    digest = build_digest(
        rows,
        **{
            k: case()[k]
            for k in (
                "symbol",
                "window_start",
                "window_end",
                "bottom_at",
                "top_at",
                "end_bottom_at",
            )
        },
    )
    assert metric(digest, "rise.price")["value"] == 0.2
    assert metric(digest, "rise.price")["display"] == "+20.00%"
    assert metric(digest, "fall.price")["value"] == -0.5
    assert metric(digest, "fall.price")["display"] == "−50.00%"
    assert "metrics" not in digest["phases"]["after"]
    assert digest["phases"]["launch"]["start"] == "2026-11-28T15:00:00Z"


def test_each_metric_display_and_null_when_inputs_are_missing():
    rows = [
        row(
            60,
            price_close=10,
            oi_usd=100,
            oi_status="VALID",
            funding_rate=0.000011,
            funding_status="VALID",
            delta_usd=-1_000,
            volume_usd=50_000,
            trade_status="VALID",
            basis_mark_index_bps=-6,
            basis_status="VALID",
            obi_10bps=0.01,
            obi_10bps_status="VALID",
            long_liq_usd=4_000,
            short_liq_usd=0,
            liq_status="OBSERVED",
            account_ls_ratio=1.2,
            account_ls_status="INVALID",
            top_account_ls_ratio=0.8,
            top_account_ls_status="VALID",
        ),
        row(
            100,
            price_close=11,
            oi_usd=0,
            oi_status="VALID",
            funding_rate=0.00005,
            funding_status="VALID",
            delta_usd=-2_000,
            volume_usd=10_000,
            trade_status="VALID",
            basis_mark_index_bps=-4,
            basis_status="VALID",
            obi_10bps=-0.04,
            obi_10bps_status="VALID",
            liq_status="NONE_OBSERVED",
            account_ls_ratio=1.5,
            account_ls_status="VALID",
            top_account_ls_ratio=9,
            top_account_ls_status="INVALID",
        ),
        row(
            120,
            price_close=99,
            oi_usd=500,
            oi_status="STALE",
            funding_rate=0.01,
            funding_status="STALE",
            delta_usd=10**9,
            volume_usd=10**9,
            trade_status="INVALID",
            basis_mark_index_bps=100,
            basis_status="MISSING",
            obi_10bps=1,
            obi_10bps_status=None,
            long_liq_usd=10**9,
            short_liq_usd=10**9,
            liq_status="INVALID",
        ),
        row(0, price_close=8, volume_usd=30_000, trade_status="VALID", delta_usd=0),
    ]
    digest = build_digest(
        rows,
        symbol=SYMBOL,
        window_start=START,
        window_end=at(24 * 60),
        bottom_at=at(60),
        top_at=at(180),
        end_bottom_at=at(300),
        context_symbols=(),
    )
    rise = {item["id"]: item for item in digest["phases"]["rise"]["metrics"]}
    # One positive VALID print is a real 0% change. Zero and stale prints do not count.
    assert rise["rise.oi"]["value"] == 0
    assert rise["rise.oi"]["display"] == "+0.00%"
    assert rise["rise.funding_avg"]["display"] == "0.0031%"
    assert rise["rise.funding_max"]["value"] == 0.00005
    assert rise["rise.funding_min"]["display"] == "0.0011%"
    assert rise["rise.delta"]["value"] == -3000
    assert rise["rise.delta"]["display"] == "−$3.0K"
    # 60_000 USD over the two-hour rise.
    assert rise["rise.vol_per_hour"]["value"] == 30_000
    assert rise["rise.vol_per_hour"]["display"] == "$30.0K"
    # Pre volume is 30_000 in one hour, so the rise rate is the same and the ratio is 1.
    assert rise["rise.vol_ratio"]["display"] == "×1.0"
    assert rise["rise.basis_avg"]["value"] == -5
    assert rise["rise.basis_avg"]["display"] == "−5.00 bps"
    assert rise["rise.basis_min"]["value"] == -6
    assert rise["rise.obi_avg"]["display"] == "−0.015"
    assert rise["rise.liq_long"]["value"] == 4000
    assert rise["rise.liq_short"]["value"] == 0
    assert rise["rise.liq_short"]["display"] == "$0.00"
    assert rise["rise.ls_end"]["value"] == 1.5
    assert rise["rise.ls_end"]["display"] == "1.50"
    assert rise["rise.top_ls_end"]["value"] == 0.8
    assert rise["rise.excess_vs_btc"]["value"] is None
    quality = rise["rise.quality"]["value"]
    assert quality["minutes_expected"] == 120
    assert quality["minutes_present"] == 3
    assert quality["sources"]["trade"]["statuses"]["INVALID"] == 1
    assert "STALE" not in quality["sources"].get("funding", {}).get("statuses", {}) or (
        quality["sources"]["funding"]["statuses"]["STALE"] == 1
    )
    empty = build_digest(
        [],
        symbol=SYMBOL,
        window_start=START,
        window_end=at(120),
        bottom_at=at(60),
        top_at=at(80),
        end_bottom_at=at(100),
        context_symbols=(),
    )
    absent = metric(empty, "fall.delta")
    assert absent["value"] is None and absent["value"] != 0
    assert absent["reason"] == "没有有效成交"
    assert metric(empty, "fall.oi")["value"] is None
    assert metric(empty, "fall.oi")["reason"] == "没有有效的正持仓"


def test_zero_price_and_zero_oi_are_null_not_zero():
    rows = [row(60, price_close=0, oi_usd=0, oi_status="VALID"), row(80, price_close=5)]
    digest = build_digest(
        rows,
        symbol=SYMBOL,
        window_start=START,
        window_end=at(120),
        bottom_at=at(60),
        top_at=at(90),
        end_bottom_at=at(100),
        context_symbols=(),
    )
    assert metric(digest, "rise.price")["reason"] == "起始价格为 0"
    assert metric(digest, "rise.oi")["value"] is None


def test_liquidations_need_an_observation_and_ignore_invalid_amounts():
    none = build_digest(
        [row(60, liq_status="NONE_OBSERVED"), row(70, liq_status="OBSERVED")],
        symbol=SYMBOL,
        window_start=START,
        window_end=at(120),
        bottom_at=at(60),
        top_at=at(90),
        end_bottom_at=at(100),
        context_symbols=(),
    )
    assert metric(none, "rise.liq_long")["value"] == 0
    missing = build_digest(
        [row(60, liq_status="OBSERVED", long_liq_usd=None, short_liq_usd=None)],
        symbol=SYMBOL,
        window_start=START,
        window_end=at(120),
        bottom_at=at(60),
        top_at=at(90),
        end_bottom_at=at(100),
        context_symbols=(),
    )
    assert metric(missing, "rise.liq_long")["value"] is None


def test_context_symbols_can_be_missing_and_only_carry_price_and_oi():
    rows = [
        row(60, price_close=10),
        row(179, price_close=15),
        row(60, symbol=BTC, price_close=100, oi_usd=5, oi_status="VALID"),
        row(
            179,
            symbol=BTC,
            price_close=90,
            oi_usd=8,
            oi_status="VALID",
            funding_rate=0.01,
            funding_status="VALID",
        ),
    ]
    digest = build_digest(
        rows,
        symbol=SYMBOL,
        window_start=START,
        window_end=at(24 * 60),
        bottom_at=at(60),
        top_at=at(180),
        end_bottom_at=at(300),
        context_symbols=(BTC, ETH),
    )
    assert context_metric(digest, "btc.rise.price")["value"] == -0.1
    assert context_metric(digest, "btc.rise.oi")["display"] == "+60.00%"
    btc_ids = [
        item["id"] for item in digest["context"]["btc"]["phases"]["rise"]["metrics"]
    ]
    assert btc_ids == ["btc.rise.price", "btc.rise.oi"]
    assert context_metric(digest, "eth.rise.price")["value"] is None
    assert context_metric(digest, "eth.rise.price")["reason"] == "没有可用的收盘价"
    # 50% case rise minus a 10% BTC drop.
    assert metric(digest, "rise.excess_vs_btc")["value"] == 0.6
    assert metric(digest, "rise.excess_vs_btc")["display"] == "+60.00%"


def test_launch_uses_the_six_hours_after_the_bottom():
    rows = [
        row(60, price_close=10, volume_usd=360, trade_status="VALID", delta_usd=1),
        row(60 + 360, price_close=99),
    ]
    digest = build_digest(
        rows,
        symbol=SYMBOL,
        window_start=START,
        window_end=at(60 + 400),
        bottom_at=at(60),
        top_at=at(80),
        end_bottom_at=at(100),
        context_symbols=(),
    )
    launch = metric(digest, "launch.price")
    assert launch["value"] == 0
    assert digest["phases"]["launch"]["hours"] == 6
    assert digest["phases"]["launch"]["volume_usd"] == 360
    assert metric(digest, "launch.vol_per_hour")["value"] == 60


def test_hourly_series_is_capped_and_keeps_the_latest_hours():
    digest = build_digest(
        [row(0, price_close=10), row(15 * 24 * 60 - 1, price_close=12)],
        symbol=SYMBOL,
        window_start=START,
        window_end=at(15 * 24 * 60),
        bottom_at=at(60),
        top_at=at(120),
        end_bottom_at=at(180),
        context_symbols=(BTC,),
    )
    assert len(digest["hourly"]) == 336
    assert digest["hourly"][-1]["close"] == 12
    assert digest["hourly"][0]["close"] is None
    assert digest["hourly"][-1]["context"]["btc"] is None
    assert digest["hourly"][0]["hour"] != "2026-11-28T14:00:00Z"


def test_digest_key_tracks_markers_and_not_minute_values():
    from backend.library.digest import DIGEST_VERSION, digest_key

    assert DIGEST_VERSION == "digest-v2"
    first = digest_key(case())
    assert first == digest_key(case())
    assert len(first) == 64
    assert digest_key(case(top_at=at(200))) != first
    assert digest_key(case(symbol="BTC-USDT-SWAP")) == first
    assert digest_key(case(context_symbols=["ETH-USDT-SWAP"])) == first


def test_fingerprint_tracks_markers_and_values():
    rows = [
        row(60, price_close=10),
        row(179, price_close=12),
        row(180, price_close=11),
        row(299, price_close=9),
    ]
    first = compute_case_digest(case(), rows)
    again = compute_case_digest(case(), rows)
    assert first["fingerprint"] == again["fingerprint"]
    assert len(first["fingerprint"]) == 64
    assert first["tags_version"] == "case-tags-v1"
    moved = compute_case_digest(case(top_at=at(200)), rows)
    assert moved["fingerprint"] != first["fingerprint"]
    changed = compute_case_digest(case(), [*rows, row(100, price_close=20)])
    assert changed["fingerprint"] != first["fingerprint"]
    assert "rise.price" in usable_metric_ids(first)


def test_prompt_view_keeps_displays_and_drops_the_after_phase():
    rows = [
        row(
            60,
            price_close=10,
            oi_usd=100,
            oi_status="VALID",
            funding_rate=0.000011,
            funding_status="VALID",
            delta_usd=-250,
            volume_usd=1000,
            trade_status="VALID",
        ),
        row(179, price_close=12),
        row(180, price_close=11),
        row(299, price_close=9),
        row(400, price_close=8),
    ]
    digest = compute_case_digest(case(), rows)
    view = prompt_view(digest)
    after = digest["phases"]["after"]["start"]
    assert "after" not in view["phases"]
    assert "launch" in view["phases"]
    assert any(point["hour"] >= after for point in digest["hourly"])
    assert view["hourly"]
    assert all(point["hour"] < after for point in view["hourly"])
    price = next(
        item for item in view["phases"]["rise"]["metrics"] if item["id"] == "rise.price"
    )
    assert price["display"] == "+20.00%"
    assert "value" not in price
    quality = next(
        item
        for item in view["phases"]["rise"]["metrics"]
        if item["id"] == "rise.quality"
    )
    assert "value" not in quality
    assert quality["quality"]["minutes_present"] >= 1
    missing = next(
        item for item in view["phases"]["fall"]["metrics"] if item["id"] == "fall.oi"
    )
    assert missing["display"] is None
    assert missing["reason"] == "没有有效的正持仓"
    hour = next(point for point in view["hourly"] if point["close"] == "10")
    assert hour["funding_avg"] == "0.0011%"
    assert hour["delta_usd"] == "−$250.00"
    assert "value" not in hour


def _rise_window(**changes):
    base = dict(
        symbol=SYMBOL,
        window_start=START,
        window_end=at(24 * 60),
        bottom_at=at(60),
        top_at=at(180),
        end_bottom_at=at(300),
        context_symbols=(BTC,),
    )
    base.update(changes)
    return base


def test_not_collected_context_oi_is_blank_without_an_error_reason():
    rows = [
        row(60, price_close=10),
        row(179, price_close=12),
        row(60, symbol=BTC, price_close=100, oi_status="NOT_COLLECTED"),
        row(179, symbol=BTC, price_close=110, oi_status="NOT_COLLECTED"),
    ]
    digest = build_digest(rows, **_rise_window())
    item = context_metric(digest, "btc.rise.oi")
    assert item["value"] is None and item["display"] is None
    assert "reason" not in item
    view = prompt_view(digest)
    shown = next(
        metric
        for metric in view["context"]["btc"]["phases"]["rise"]["metrics"]
        if metric["id"] == "btc.rise.oi"
    )
    assert shown["display"] is None and "reason" not in shown
    empty = build_digest([], **_rise_window())
    assert context_metric(empty, "btc.rise.oi")["reason"] == "没有有效的正持仓"
    mixed = build_digest(
        [
            row(60, price_close=10),
            row(179, price_close=12),
            row(60, symbol=BTC, price_close=100, oi_status="NOT_COLLECTED"),
            row(179, symbol=BTC, price_close=110),
        ],
        **_rise_window(),
    )
    assert context_metric(mixed, "btc.rise.oi")["reason"] == "没有有效的正持仓"


def test_not_collected_liquidations_stay_null():
    digest = build_digest(
        [row(60, liq_status="NOT_COLLECTED", long_liq_usd=9, short_liq_usd=9)],
        **_rise_window(context_symbols=()),
    )
    assert metric(digest, "rise.liq_long")["value"] is None
    assert metric(digest, "rise.liq_long")["value"] != 0
