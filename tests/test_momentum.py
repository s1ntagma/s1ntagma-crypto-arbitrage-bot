"""Momentum on BTC / ETH perpetuals (virtual): ride a 15-minute move that agrees with the 1-hour trend."""
from __future__ import annotations

import pytest

from latbot.basis.momentum import Momentum, background_vol_pct, effective_trail_arm_pct, ema_value, pullback_ready, trail_locked_pct
from latbot.basis.runner import VENUES
from latbot.config import Settings
from latbot.basis.scanner import BasisScanner
from latbot.clock import SimClock
from latbot.models import BookLevel, OrderBook, Timestamps
from latbot.storage.db import Database
from test_basis import settings

SPREAD = 0.01  # half spread in price units around the mid


class M:
    def __init__(self, db=None, clock=None, **over):
        base = dict(mom_enabled=True, mom_assets=["BTC"], mom_venues=["okx", "mexc"], mom_notional_quote=1000.0,
                    mom_window_s=900.0, mom_entry_pct=0.6, mom_trend_s=3600.0, mom_trend_pct=0.3,
                    mom_stop_pct=0.5, mom_trail_pct=0.4, mom_max_hold_s=3600.0, mom_cooldown_s=900.0,
                    mom_stale_s=60.0, carry_enabled=False, xfund_enabled=False,
                    # the cases below measure the original 15 m / 1 h breakout; the new gates have their own tests
                    mom_entry_mode="breakout", mom_htf_enabled=False, mom_vol_enabled=False,
                    basis_fut_upper_pct=50.0, basis_spot_lower_pct=50.0)
        base.update(over)
        self.clock = clock or SimClock()
        self.db = db if db is not None else Database(":memory:", clock=self.clock)
        self.s = settings(**base)
        self.sc = BasisScanner(self.s, self.clock, db=self.db)
        for v in ("okx", "mexc"):
            self.sc.register_pair(v, "BTC", "BTC/USDT", "BTC/USDT:USDT")
            self.sc.set_fee(v, "BTC", "perp", 0.0005)
        self.m = Momentum(self.sc, self.s, self.clock, db=self.db)
        self.mid = 100.0

    def book(self, venue, mid, size=1000.0):
        ts = Timestamps(recv_ts=self.clock.wall(), recv_mono=self.clock.mono())
        bids = [BookLevel(mid - SPREAD - i * 0.01, size) for i in range(3)]
        asks = [BookLevel(mid + SPREAD + i * 0.01, size) for i in range(3)]
        return OrderBook(exchange=f"{venue}.perp", symbol="BTC/USDT:USDT", bids=bids, asks=asks, asset="BTC", ts=ts)

    def step(self, mid=None, venue="okx", seconds=1.0):
        self.clock.advance(seconds)
        if mid is not None:
            self.mid = mid
            self.sc._pairs[(venue, "BTC")].books["perp"] = self.book(venue, mid)
        self.m.tick()

    def path(self, start, end, seconds, venue="okx"):
        n = int(seconds)
        for i in range(1, n + 1):
            self.step(start + (end - start) * i / n, venue)

    def trades(self):
        return self.m.trades()


def warm(m, seconds=3000, mid=100.0):
    m.path(mid, mid, seconds)


def test_a_15_minute_move_with_the_hour_trend_opens_a_long():
    m = M()
    warm(m)
    m.path(100.0, 100.8, 600)  # +0.8 % in 10 min, the hour is +0.8 % too
    [t] = m.trades()
    assert t["side"] == "long" and t["status"] == "open" and t["venue"] == "okx"
    assert t["move_window_pct"] >= 0.6 and t["move_trend_pct"] >= 0.3
    assert 100.6 < t["entry_px"] < 100.7  # bought on the ask as soon as the 15-minute move reached 0.6 %


def test_no_hour_trend_means_no_entry():
    m = M(mom_trend_pct=1.5)
    warm(m)
    m.path(100.0, 100.8, 600)
    assert m.trades() == []


def test_a_fall_opens_a_short():
    m = M()
    warm(m)
    m.path(100.0, 99.2, 600)
    [t] = m.trades()
    assert t["side"] == "short" and t["status"] == "open"


def test_the_trailing_stop_locks_in_a_profit_after_fees():
    m = M()
    warm(m)
    m.path(100.0, 100.8, 600)
    m.path(100.8, 102.0, 300)  # keeps going
    m.path(102.0, 101.4, 60)  # pulls back 0.6 % > trail 0.4 %
    t = m.trades()[0]
    assert t["status"] == "closed" and t["exit_reason"].startswith("trailing")
    assert t["net_quote"] > 0
    assert t["net_quote"] == pytest.approx(t["cash_quote"] - t["fees_quote"] + t["funding_quote"])
    assert t["fees_quote"] == pytest.approx(0.0005 * (t["entry_qty"] * t["entry_px"] + t["entry_qty"] * t["exit_px"]), rel=1e-6)


def test_the_hard_stop_cuts_a_loss():
    m = M()
    warm(m)
    m.path(100.0, 100.8, 600)
    entry = m.trades()[0]["entry_px"]
    m.path(100.8, 99.9, 30)  # below entry (~100.61) - 0.5 %
    t = m.trades()[0]
    assert t["status"] == "closed" and t["exit_reason"].startswith("stop")
    assert t["exit_px"] <= entry * (1 - 0.005) + 0.02 and t["net_quote"] < 0


def test_cooldown_and_one_position_per_coin():
    m = M()
    warm(m)
    m.path(100.0, 100.8, 600)
    m.path(100.8, 101.9, 400)  # still trending: no second position while one is open
    assert len(m.trades()) == 1
    m.path(101.9, 101.3, 30)  # trailing exit
    assert m.trades()[0]["status"] == "closed"
    m.path(101.3, 101.3, 120)
    m.path(101.3, 102.5, 200)  # a new move inside the cooldown: nothing
    assert len(m.trades()) == 1


def test_a_stale_book_gives_no_entry_and_a_stale_position_closes_as_no_data():
    m = M()
    warm(m)
    m.clock.advance(5.0)
    m.m.tick()  # okx book 5 s old: stale, nothing is sampled
    m.path(100.0, 100.8, 600)
    [t] = m.trades()
    for _ in range(70):
        m.step(None)  # no book updates any more
    t = m.trades()[0]
    assert t["status"] == "no_data" and t["net_quote"] is None
    assert m.m.stats()["closed"] == 0 and m.m.stats()["no_data"] == 1


def test_two_venues_are_never_mixed_into_one_move():
    m = M()
    warm(m, seconds=1000)
    for _ in range(70):
        m.step(None)  # okx goes silent
    m.step(102.0, venue="mexc")  # mexc is 2 % higher: a restart of the series, not a +2 % move
    st = m.m.status()[0]
    assert st["venue"] == "mexc" and st["move_window_pct"] is None and m.trades() == []


def test_a_pending_entry_is_dropped_after_a_restart(tmp_path):
    clock = SimClock()
    db = Database(str(tmp_path / "m.sqlite3"), clock=clock)
    m = M(db=db, clock=clock)
    warm(m)
    i = 0
    while not m.trades():  # stop at the tick the signal fires: the order is not filled yet
        i += 1
        m.step(100.0 + 0.8 * i / 600)
    assert [t["status"] for t in m.trades()] == ["pending"]
    again = Momentum(m.sc, m.s, clock, db=db)
    [t] = again.trades()
    assert t["status"] == "abandoned" and "restarted" in t["exit_reason"]


def test_off_means_nothing_happens():
    m = M(mom_enabled=False)
    warm(m)
    m.path(100.0, 100.8, 600)
    assert m.trades() == []


def test_a_silent_venue_does_not_reset_the_other_venues_history():
    m = M()
    for i in range(3000):  # both venues warm up in parallel (mexc 2 % higher: never mixed with okx)
        m.clock.advance(1.0)
        m.sc._pairs[("okx", "BTC")].books["perp"] = m.book("okx", 100.0)
        m.sc._pairs[("mexc", "BTC")].books["perp"] = m.book("mexc", 102.0)
        m.m.tick()
    for i in range(1, 601):  # okx goes silent; mexc rises 0.8 % in 10 minutes
        m.clock.advance(1.0)
        m.sc._pairs[("mexc", "BTC")].books["perp"] = m.book("mexc", 102.0 * (1 + 0.008 * i / 600))
        m.m.tick()
    [t] = m.trades()
    assert t["venue"] == "mexc" and t["side"] == "long" and t["status"] == "open"
    assert 0.6 <= t["move_window_pct"] < 0.7  # mexc's own move, not a jump from okx's 100 to 102
    st = m.m.status()[0]
    assert st["venue"] == "mexc" and st["warm_venues"] == 1  # okx restarted its own series only


def test_the_first_configured_venue_that_is_warm_and_fresh_gives_the_signal():
    m = M()
    for i in range(3000):
        m.clock.advance(1.0)
        m.sc._pairs[("okx", "BTC")].books["perp"] = m.book("okx", 100.0)
        m.sc._pairs[("mexc", "BTC")].books["perp"] = m.book("mexc", 102.0)
        m.m.tick()
    for i in range(1, 601):
        m.clock.advance(1.0)
        m.sc._pairs[("okx", "BTC")].books["perp"] = m.book("okx", 100.0 * (1 + 0.008 * i / 600))
        m.sc._pairs[("mexc", "BTC")].books["perp"] = m.book("mexc", 102.0 * (1 + 0.008 * i / 600))
        m.m.tick()
    [t] = m.trades()  # one position per coin, on the first venue of mom_venues
    assert t["venue"] == "okx"


def test_an_open_position_shows_its_result_if_closed_now_and_the_balance():
    m = M()
    warm(m)
    m.path(100.0, 100.8, 600)
    m.path(100.8, 101.0, 30)
    t = m.trades()[0]
    q = t["qty"]
    expected = q * ((101.0 - SPREAD) - t["entry_px"]) - t["fees_quote"] - q * (101.0 - SPREAD) * 0.0005
    assert t["status"] == "open" and t["open_net_quote"] == pytest.approx(expected, abs=1e-6)
    b = m.m.balance()
    assert b["open_n"] == 1 and b["open_quote"] == pytest.approx(expected, abs=1e-6)
    assert b["in_use_quote"] == pytest.approx(q * t["entry_px"])


def test_an_open_position_resumes_after_a_restart_and_its_stop_still_works(tmp_path):
    clock = SimClock()
    db = Database(str(tmp_path / "m.sqlite3"), clock=clock)
    m = M(db=db, clock=clock)
    warm(m)
    m.path(100.0, 100.8, 600)
    entry = m.trades()[0]["entry_px"]
    m.m = Momentum(m.sc, m.s, clock, db=db)  # the bot restarts
    [t] = m.trades()
    assert t["status"] == "open" and t["resumed"]
    m.path(100.8, 99.9, 30)  # through the stop
    t = m.trades()[0]
    assert t["status"] == "closed" and t["exit_reason"].startswith("stop") and t["exit_px"] < entry


def test_a_resumed_position_past_its_max_hold_closes_at_the_first_fresh_price(tmp_path):
    clock = SimClock()
    db = Database(str(tmp_path / "m.sqlite3"), clock=clock)
    m = M(db=db, clock=clock)
    warm(m)
    m.path(100.0, 100.8, 600)
    clock.advance(2 * 3600.0)  # the bot was off for two hours
    m.m = Momentum(m.sc, m.s, clock, db=db)
    m.step(100.7)
    t = m.trades()[0]
    assert t["status"] == "closed" and t["exit_reason"] == "max hold"


def test_close_all_closes_the_position_and_the_pause_blocks_new_entries():
    m = M(mom_cooldown_s=1.0)
    warm(m)
    m.path(100.0, 100.8, 600)
    m.m.paused = True
    assert m.m.close_all("closed by owner") == 1
    m.step(100.8)
    t = m.trades()[0]
    assert t["status"] == "closed" and t["exit_reason"] == "closed by owner" and t["position_quote"] == pytest.approx(1000.0, rel=1e-3)
    m.path(100.8, 102.5, 600)
    assert len(m.trades()) == 1  # paused


def test_open_now_enters_only_when_the_moves_meet_the_rule():
    m = M(mom_cooldown_s=900.0)
    warm(m)
    r = m.m.open_now()
    assert r["opened"] == 0 and "needs" in r["reason"] and m.trades() == []
    m.m.paused = True
    m.path(100.0, 100.8, 600)  # the rule is met, but the strategy is paused
    assert m.trades() == []
    r = m.m.open_now()
    assert r["opened"] == 1 and not m.m.paused and m.trades()[0]["side"] == "long"
    assert m.m.open_now()["opened"] == 0  # one position per coin


def test_default_trail_locks_more_than_the_round_trip_taker_fee():
    s = Settings()
    assert s.paper_mode is True and s.live_mode is False
    worst = max(spec[3] for spec in VENUES.values())  # published perp taker, fraction
    arm = effective_trail_arm_pct(s.mom_trail_arm_pct, s.mom_trail_pct, worst)
    assert arm == pytest.approx(s.mom_trail_arm_pct)  # 1.0 % / 0.5 % already clears the worst fee
    assert trail_locked_pct(arm, s.mom_trail_pct) > worst * 2.0 * 100.0


def test_a_trail_armed_at_the_old_0_4_percent_is_pushed_past_the_fees():
    assert trail_locked_pct(0.4, 0.4) < 0.0005 * 2.0 * 100.0  # the old pair locks nothing after fees
    arm = effective_trail_arm_pct(0.4, 0.4, 0.0005)
    assert arm > 0.5
    assert trail_locked_pct(arm, 0.4) > 0.0005 * 2.0 * 100.0


def test_the_trail_does_not_close_a_gain_the_fees_would_erase():
    m = M(mom_trail_pct=0.4, mom_trail_arm_pct=0.4)  # the old pair; the fee floor lifts the arm
    warm(m)
    m.path(100.0, 100.8, 600)
    entry = m.trades()[0]["entry_px"]
    m.path(m.mid, entry * 1.0045, 40)  # +0.45 %: the old trail would already be armed
    m.path(m.mid, entry * 1.0005, 20)  # back through the old 0.4 % trail, still above the hard stop
    assert m.trades()[0]["status"] == "open"
    m.path(m.mid, entry * 1.012, 40)  # past the fee-clearing arm
    m.path(m.mid, entry * 1.012 * 0.993, 20)  # more than 0.4 % off the peak
    t = m.trades()[0]
    assert t["status"] == "closed" and t["exit_reason"].startswith("trailing")
    assert t["net_pct"] > 0.0005 * 2.0 * 100.0


def test_higher_timeframe_ema_blocks_a_bounce_against_the_trend():
    # slow drift, so the 15 m / 1 h rules never fire on the way down, then a bounce that qualifies
    m = M(mom_htf_enabled=True, mom_htf_ema_s=2000.0, mom_vol_enabled=False,
          mom_window_s=60.0, mom_trend_s=120.0)
    m.path(110.0, 110.0, 1600)  # EMA warms at 110
    m.path(110.0, 102.0, 1000)  # ~0.44 % per minute: under the 0.6 % entry, EMA lags above price
    m.path(102.0, 102.0, 150)  # the short windows go flat at the low
    m.path(102.0, 102.9, 70)  # bounce: 15 m and 1 h qualify, price is still under the EMA
    assert m.trades() == []
    sep = m.m.status()[0]["htf_sep_pct"]
    assert sep is not None and sep < 0
    plain = M(mom_htf_enabled=False, mom_vol_enabled=False, mom_window_s=60.0, mom_trend_s=120.0)
    plain.path(102.0, 102.0, 200)
    plain.path(102.0, 102.9, 70)
    assert plain.trades()[0]["side"] == "long"


def test_higher_timeframe_ema_allows_a_move_with_the_trend():
    m = M(mom_htf_enabled=True, mom_htf_ema_s=120.0, mom_vol_enabled=False,
          mom_window_s=60.0, mom_trend_s=120.0)
    m.path(100.0, 100.0, 200)
    m.path(100.0, 101.0, 80)
    [t] = m.trades()
    assert t["side"] == "long" and t["htf_sep_pct"] > 0
    short = M(mom_htf_enabled=True, mom_htf_ema_s=120.0, mom_vol_enabled=False,
              mom_window_s=60.0, mom_trend_s=120.0)
    short.path(100.0, 100.0, 200)
    short.path(100.0, 99.0, 80)
    assert short.trades()[0]["side"] == "short" and short.trades()[0]["htf_sep_pct"] < 0


def test_low_background_volatility_blocks_the_entry_and_a_lively_tape_does_not():
    common = dict(mom_htf_enabled=False, mom_vol_enabled=True, mom_vol_min_pct=0.05,
                  mom_vol_lookback_s=120.0, mom_vol_exclude_s=90.0, mom_vol_bucket_s=10.0,
                  mom_window_s=60.0, mom_trend_s=120.0)
    quiet = M(**common)
    quiet.path(100.0, 100.0, 250)
    quiet.path(100.0, 102.0, 80)
    assert quiet.trades() == []
    assert quiet.m.status()[0]["vol_pct"] == pytest.approx(0.0, abs=1e-9)
    lively = M(**common)
    for i in range(200):  # ±0.10 % buckets: under the entry rule, over the volatility floor
        lively.step(100.0 * (1.001 if (i // 10) % 2 == 0 else 0.999))
    lively.path(100.0, 102.0, 80)
    [t] = lively.trades()
    assert t["side"] == "long" and t["vol_pct"] > 0.05


def test_pullback_mode_waits_for_a_retrace_instead_of_chasing():
    common = dict(mom_entry_mode="pullback", mom_htf_enabled=False, mom_vol_enabled=False,
                  mom_window_s=120.0, mom_trend_s=240.0, mom_pullback_pct=0.25,
                  mom_pullback_max_pct=0.80, mom_pullback_resume_pct=0.10)
    chase = M(**common)
    chase.path(100.0, 100.0, 250)
    chase.path(100.0, 101.0, 80)  # a clean breakout
    assert chase.trades() == []
    assert "pullback" in chase.m.open_now()["reason"]
    m = M(**common)
    m.path(100.0, 100.0, 250)
    m.path(100.0, 101.0, 80)
    m.path(101.0, 100.6, 20)  # ~0.4 % off the high
    m.path(100.6, 100.8, 20)  # turns back up
    [t] = m.trades()
    assert t["side"] == "long" and t["entry_mode"] == "pullback" and t["entry_px"] < 101.0
    deep = M(**{**common, "mom_pullback_max_pct": 0.50})
    deep.path(100.0, 100.0, 250)
    deep.path(100.0, 101.0, 80)
    deep.path(101.0, 100.2, 30)  # ~0.8 % retrace: the setup is cancelled
    deep.path(100.2, 100.5, 20)
    assert deep.trades() == []


def test_pullback_ready_and_background_vol_and_ema_are_stateless():
    flat = [(float(i), 100.0) for i in range(30)]
    up = flat + [(30.0 + i, 100.0 + i * 0.05) for i in range(1, 21)]  # to 101
    down = up + [(50.0 + i, 101.0 - i * 0.02) for i in range(1, 21)]  # to 100.6
    back = down + [(70.0 + i, 100.6 + i * 0.015) for i in range(1, 11)]  # to 100.75
    now = back[-1][0]
    assert pullback_ready(back, now, 80.0, 1, 0.6, 0.25, 0.80, 0.10)
    assert not pullback_ready(up, up[-1][0], 80.0, 1, 0.6, 0.25, 0.80, 0.10)  # still at the high
    quiet = [(float(i), 100.0) for i in range(200)]
    assert background_vol_pct(quiet, 199.0, 100.0, 60.0, 10.0) == pytest.approx(0.0, abs=1e-12)
    assert background_vol_pct(quiet[:10], 9.0, 100.0, 0.0, 10.0) is None
    chop = [(float(i), 100.2 if (i // 10) % 2 == 0 else 99.8) for i in range(200)]
    assert background_vol_pct(chop, 199.0, 100.0, 60.0, 10.0) > 0.2
    held = [(float(i), 110.0) for i in range(500)] + [(float(500 + i), 100.0) for i in range(40)]
    assert ema_value(held, 400.0) > 105.0
    assert ema_value(held[:100], 400.0) is None
    base = [(float(i), 100.0) for i in range(40)]
    fall = base + [(40.0 + i, 100.0 - i * 0.05) for i in range(1, 21)]  # down to 99
    rally = fall + [(60.0 + i, 99.0 + i * 0.02) for i in range(1, 21)]  # back to 99.4
    turn = rally + [(80.0 + i, 99.4 - i * 0.015) for i in range(1, 11)]  # turns down
    assert pullback_ready(turn, turn[-1][0], 90.0, -1, 0.6, 0.25, 0.80, 0.10)
    assert not pullback_ready(fall, fall[-1][0], 90.0, -1, 0.6, 0.25, 0.80, 0.10)
