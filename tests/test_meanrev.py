"""Mean reversion: fade a stretch of the average only after price has turned back toward it."""
from __future__ import annotations

import pytest

from latbot.basis.meanrev import MeanReversion, clears_costs
from latbot.basis.scanner import BasisScanner
from latbot.clock import SimClock
from latbot.config import Settings
from latbot.models import BookLevel, OrderBook, Timestamps
from latbot.storage.db import Database
from test_basis import settings


def test_the_default_move_clears_fees_and_the_slippage_cap_and_the_strategy_is_off():
    s = Settings()
    assert s.mr_enabled is False and s.mr_demo_enabled is False
    assert s.paper_mode is True and s.live_mode is False
    # 1.5 % deviation, exit 0.20 % from the mean: 1.30 % left.  Round-trip taker at the Bybit perp
    # fee the runner publishes (0.055 %) is 0.11 %, plus the 0.3 % slippage cap, times 1.25.
    assert clears_costs(s.mr_dev_pct, s.mr_exit_band_pct, 0.00055, s.basis_max_slippage_pct, s.mr_cost_multiple)
    assert not clears_costs(0.40, 0.15, 0.00055, 0.3, 1.25)


class R:
    def __init__(self, **over):
        base = dict(mr_enabled=True, mr_assets=["BTC"], mr_venues=["bybit"], mr_notional_quote=100.0,
                    mr_paper_balance_quote=1000.0, mr_use_1h=True, mr_use_2h=True,
                    mr_fast_s=60.0, mr_slow_s=120.0, mr_turn_window_s=30.0, mr_trend_s=120.0,
                    mr_dev_pct=1.5, mr_turn_pct=0.20, mr_exit_band_pct=0.20, mr_stop_pct=0.8,
                    mr_max_hold_s=7200.0, mr_cooldown_s=0.0, mr_trend_block_pct=50.0,
                    mr_vol_enabled=False, basis_latency_ms=0.0, basis_max_age_ms=10_000.0,
                    basis_max_slippage_pct=0.3, mom_enabled=False, copy_enabled=False,
                    carry_enabled=False, xfund_enabled=False)
        base.update(over)
        self.clock = SimClock()
        self.db = Database(":memory:", clock=self.clock)
        self.s = settings(**base)
        self.sc = BasisScanner(self.s, self.clock, db=self.db)
        self.sc.register_pair("bybit", "BTC", "BTC/USDT", "BTC/USDT:USDT")
        self.sc.set_fee("bybit", "BTC", "perp", 0.00055)
        self.mr = MeanReversion(self.sc, self.s, self.clock, db=self.db)
        self.mid = 100.0

    def step(self, mid, seconds=1.0):
        self.clock.advance(seconds)
        self.mid = mid
        ts = Timestamps(recv_ts=self.clock.wall(), recv_mono=self.clock.mono())
        bids = [BookLevel(mid - 0.01 - i * 0.01, 1000.0) for i in range(3)]
        asks = [BookLevel(mid + 0.01 + i * 0.01, 1000.0) for i in range(3)]
        self.sc._pairs[("bybit", "BTC")].books["perp"] = OrderBook(
            exchange="bybit.perp", symbol="BTC/USDT:USDT", bids=bids, asks=asks, asset="BTC", ts=ts)
        self.mr.tick()

    def path(self, start, end, seconds):
        n = max(1, int(seconds))
        for i in range(1, n + 1):
            self.step(start + (end - start) * i / n)

    def trades(self):
        return self.mr.trades()


def warm(r, seconds=130, mid=100.0):
    r.path(mid, mid, seconds)


def test_the_extreme_itself_is_not_an_entry_and_the_turn_is():
    r = R()
    warm(r)
    r.path(100.0, 104.0, 8)  # stretched, and the last print is the extreme
    assert r.trades() == []
    assert "turn" in r.mr.status()[0]["note"]
    r.path(104.0, 103.2, 4)  # gave back more than 0.2 % and is still far from the average
    [t] = r.trades()
    assert t["side"] == "short" and t["status"] == "open" and t["dev_pct"] >= 1.5


def test_a_reversion_to_the_mean_pays_more_than_the_fees():
    r = R()
    warm(r)
    r.path(100.0, 104.0, 8)
    r.path(104.0, 103.2, 4)
    assert r.trades()[0]["status"] == "open"
    r.path(103.2, 100.2, 40)
    t = r.trades()[0]
    assert t["status"] == "closed" and t["exit_reason"] == "near the mean"
    assert t["fees_quote"] > 0 and t["net_quote"] > t["fees_quote"]
    assert r.mr.balance()["paper_equity_quote"] == pytest.approx(1000 + t["net_quote"])
    assert r.db.list_meanrev_trades(5)[0]["status"] == "closed"
    assert r.db.list_copy_trades(5) == []


def test_a_trend_and_a_move_that_cannot_pay_the_fees_are_not_faded():
    r = R(mr_trend_s=20.0, mr_trend_block_pct=1.0)
    warm(r)
    r.path(100.0, 104.0, 12)  # +4 % inside the 20 s trend window
    r.path(104.0, 103.2, 4)
    assert r.trades() == []
    assert "trend" in r.mr.status()[0]["note"]

    cheap = R(mr_dev_pct=0.4, mr_exit_band_pct=0.2, mr_turn_pct=0.05, mr_trend_block_pct=50.0)
    warm(cheap)
    cheap.path(100.0, 102.0, 8)
    cheap.path(102.0, 101.5, 4)
    assert cheap.trades() == []
    assert "does not clear" in cheap.mr.status()[0]["note"]


def test_the_stop_cuts_a_fade_that_keeps_going():
    r = R()
    warm(r)
    r.path(100.0, 104.0, 8)
    r.path(104.0, 103.2, 4)
    entry = r.trades()[0]["entry_px"]
    r.path(103.2, entry * 1.02, 6)  # a short, and price runs further up through the 0.8 % stop
    t = r.trades()[0]
    assert t["status"] == "closed" and t["exit_reason"].startswith("stop") and t["net_quote"] < 0


def test_a_low_stretch_that_turns_up_is_a_long():
    r = R()
    warm(r)
    r.path(100.0, 96.0, 8)
    assert r.trades() == []
    r.path(96.0, 96.8, 4)
    [t] = r.trades()
    assert t["side"] == "long" and t["status"] == "open"


def test_max_hold_and_a_separate_book_from_copy():
    r = R(mr_max_hold_s=5.0, mr_exit_band_pct=0.01)
    warm(r)
    r.path(100.0, 104.0, 8)
    r.path(104.0, 103.2, 4)
    assert r.trades()[0]["status"] == "open"
    r.path(103.2, 103.0, 8)  # still far from the average, so the clock is what closes it
    t = r.trades()[0]
    assert t["status"] == "closed" and t["exit_reason"] == "max hold"
    from latbot.basis.copytrade import CopyTrading
    other = CopyTrading(r.sc, r.s, r.clock, db=r.db)
    assert other.trades() == []
    assert other.balance()["paper_equity_quote"] == 1000
    assert r.mr.balance()["paper_equity_quote"] != 1000
