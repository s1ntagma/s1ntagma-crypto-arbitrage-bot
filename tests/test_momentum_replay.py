"""Offline momentum replay: the harness drives momentum.py and does not send orders."""
from __future__ import annotations

from datetime import datetime, timezone

import pytest

from latbot.basis.momentum import _Series
from latbot.basis.runner import VENUES
from tools.momentum_replay import PRESETS, Bar, Ring, _months, replay, series_move


def _flat(start: int, minutes: int, px: float) -> list[Bar]:
    return [Bar(start + i * 60, px, px, px, px) for i in range(minutes)]


def _ramp(start: int, minutes: int, p0: float, p1: float) -> list[Bar]:
    out = []
    for i in range(minutes):
        a = p0 + (p1 - p0) * i / minutes
        b = p0 + (p1 - p0) * (i + 1) / minutes
        lo, hi = min(a, b), max(a, b)
        out.append(Bar(start + i * 60, a, hi, lo, b))
    return out


def test_ring_move_matches_the_strategy_scan():
    series = _Series(5000)
    ring = Ring(5000)
    px = 100.0
    for i in range(4000):
        px *= 1.0002 if i % 40 < 25 else 0.9997
        series.points.append((float(1000 + i), px))
        ring.append((float(1000 + i), px))
    now = 1000 + 3999
    for window in (30.0, 120.0, 900.0, 3600.0, 5000.0):
        assert series_move(ring, now, window) == series.move(now, window)


def test_breakout_enters_a_fast_rise_and_pullback_does_not_chase_it():
    # windows short enough that the test does not need a 4 h EMA
    bars = {"BTC": _flat(1_700_000_000, 30, 100.0) + _ramp(1_700_000_000 + 30 * 60, 10, 100.0, 103.0)}
    common = dict(mom_htf_enabled=False, mom_vol_enabled=False, mom_window_s=120.0, mom_trend_s=240.0,
                  mom_entry_pct=0.6, mom_trend_pct=0.3, mom_trail_pct=0.4, mom_trail_arm_pct=5.0,
                  mom_max_hold_s=3600.0, fee_floor=True)
    broke = replay(bars, {**PRESETS["baseline"], **common}, label="breakout")
    pulled = replay(bars, {**PRESETS["pullback"], **common, "mom_pullback_pct": 0.3}, label="pullback")
    assert broke["trades"] >= 1 and broke["by_asset"]["BTC"]["n"] >= 1
    assert pulled["trades"] == 0
    assert broke["taker_fee"] == VENUES["binance"][3]
    assert broke["pnl_quote"] == broke["pnl_quote"]  # finite
    assert "stop" in broke["by_reason"] or "trailing" in broke["by_reason"] or "max hold" in broke["by_reason"] \
        or "end of data" in broke["by_reason"]


def test_a_long_replay_keeps_every_close_past_the_live_cap():
    import latbot.basis.momentum as mom_mod
    mom_mod._KEEP = 2  # the live bot would drop the oldest
    start = 1_700_000_000
    bars: list[Bar] = []
    t = start
    for _ in range(3):
        bars += _flat(t, 20, 100.0)
        t += 20 * 60
        bars += _ramp(t, 6, 100.0, 102.0)
        t += 6 * 60
        bars.append(Bar(t, 102.0, 102.0, 98.5, 99.0))  # through the 0.5 % stop
        t += 60
    try:
        report = replay({"BTC": bars}, dict(
            mom_htf_enabled=False, mom_vol_enabled=False, mom_window_s=120.0, mom_trend_s=240.0,
            mom_entry_pct=0.6, mom_trend_pct=0.3, mom_stop_pct=0.5, mom_trail_arm_pct=50.0,
            mom_trail_pct=0.4, mom_cooldown_s=0.0, mom_max_hold_s=10_000.0, fee_floor=True,
            mom_entry_mode="breakout",
        ), label="cap")
    finally:
        mom_mod._KEEP = 1000
    # three round trips fire more than once each; the live cap of 2 would have dropped them
    assert report["trades"] > 2


def test_a_full_ring_does_not_freeze_the_ema():
    from tools.momentum_replay import _ema_cache, _fast_ema
    _ema_cache.clear()
    ring = Ring(80)
    for i in range(80):
        ring.append((float(i), 100.0))
    first = _fast_ema(ring, 40.0)
    assert first == pytest.approx(100.0)
    for i in range(80, 160):
        ring.append((float(i), 200.0))
    assert len(ring) == 80  # full: length no longer changes
    later = _fast_ema(ring, 40.0)
    assert later is not None and later > 150.0


def test_baseline_wick_clamp_uses_the_unraised_arm():
    import latbot.basis.momentum as mom_mod
    from tools.momentum_replay import _clamp_mid
    saved = mom_mod.effective_trail_arm_pct

    class Trade:
        status = "open"
        entry_px = 100.0
        best_px = 100.45  # +0.45%: arms a 0.4% trail, not the ~0.50% fee floor
        direction = 1
        asset = "BTC"

    class Mom:
        sc = type("S", (), {"_pairs": {("binance", "BTC"): type("P", (), {"taker": {"perp": 0.0005}})()}})()

        def _f(self, name, default):
            return {"mom_trail_pct": 0.4, "mom_trail_arm_pct": 0.4, "mom_stop_pct": 0.5}[name]

    try:
        raised = _clamp_mid(Mom(), Trade(), 99.0)
        mom_mod.effective_trail_arm_pct = lambda arm, dist, fee: arm
        raw = _clamp_mid(Mom(), Trade(), 99.0)
    finally:
        mom_mod.effective_trail_arm_pct = saved
    # the 0.4% trail sits above the hard stop, so the baseline exits there
    assert raw > raised
    assert raw * (1.0 - 0.0001) == pytest.approx(100.45 * 0.996)


def test_one_symbol_going_quiet_does_not_turn_the_gap_into_a_move():
    start = 1_700_000_000
    btc = _flat(start, 12, 100.0)
    # one missing minute is past mom_stale_s, and the 110 print is still inside the entry window
    eth = _flat(start, 8, 100.0) + [Bar(start + 9 * 60, 110.0, 110.0, 110.0, 110.0)]
    report = replay({"BTC": btc, "ETH": eth}, dict(
        mom_htf_enabled=False, mom_vol_enabled=False, mom_window_s=120.0, mom_trend_s=240.0,
        mom_entry_pct=0.6, mom_trend_pct=0.3, mom_entry_mode="breakout", fee_floor=True,
    ), label="gap")
    assert report["gaps_over_stale"] >= 1
    assert report["trades"] == 0


def test_a_symbol_that_ends_early_is_still_closed():
    start = 1_700_000_000
    eth = _flat(start, 30, 100.0) + _ramp(start + 30 * 60, 10, 100.0, 103.0)
    btc = _flat(start, 80, 50.0)
    report = replay({"BTC": btc, "ETH": eth}, dict(
        mom_htf_enabled=False, mom_vol_enabled=False, mom_window_s=120.0, mom_trend_s=240.0,
        mom_entry_pct=0.6, mom_trend_pct=0.3, mom_trail_arm_pct=50.0, mom_max_hold_s=100_000.0,
        mom_entry_mode="breakout", fee_floor=True,
    ), label="tail")
    assert report["still_open"] == 0
    assert report["by_reason"]["end of data"]["n"] >= 1


def test_month_list_stops_before_an_exclusive_end_on_the_first():
    start = datetime(2026, 6, 1, tzinfo=timezone.utc)
    end = datetime(2026, 12, 1, tzinfo=timezone.utc)
    assert _months(start, end) == ["2026-06", "2026-07", "2026-08", "2026-09", "2026-10", "2026-11"]


def test_presets_keep_paper_mode_and_the_published_fee():
    assert PRESETS["new"]["paper_mode"] is True and PRESETS["new"]["live_mode"] is False
    assert PRESETS["new"]["mom_htf_enabled"] is True and PRESETS["new"]["mom_vol_min_pct"] == 0.04
    assert PRESETS["new"]["mom_trail_arm_pct"] == 1.0 and PRESETS["new"]["mom_trail_pct"] == 0.5
    assert PRESETS["baseline"]["mom_htf_enabled"] is False and PRESETS["baseline"]["fee_floor"] is False
    assert PRESETS["baseline"]["mom_trail_arm_pct"] == 0.4 and PRESETS["baseline"]["mom_trail_pct"] == 0.4
    assert PRESETS["pullback"]["mom_entry_mode"] == "pullback"
