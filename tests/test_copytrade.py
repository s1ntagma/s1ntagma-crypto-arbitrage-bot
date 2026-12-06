"""Copy trading on its own paper book.  The leader is a local event, never a Bybit follower call."""
from __future__ import annotations

import json

import pytest

from latbot.basis.copytrade import LIMITATIONS, CopyTrading, sized_notional
from latbot.basis.demo_mirror import StrategyDemo
from latbot.basis.runner import BasisRunner
from latbot.basis.scanner import BasisScanner
from latbot.clock import SimClock
from latbot.config import ExchangeCredentials, Settings
from latbot.execution.risk import RiskManager
from latbot.models import BookLevel, OrderBook, Timestamps
from latbot.storage.db import Database
from test_basis import settings
from test_momentum_demo import FakeDemo


def test_defaults_stay_off_and_paper():
    s = Settings()
    assert s.copy_enabled is False and s.copy_demo_enabled is False
    assert s.copy_sizing == "fixed" and s.copy_notional_quote == 100.0
    assert s.copy_max_leverage == 2.0 and s.copy_max_exposure_quote == 300.0
    assert s.copy_max_exposure_pct == 60.0
    assert s.paper_mode is True and s.live_mode is False
    assert "no follower API" in LIMITATIONS


def test_equity_ratio_and_the_leverage_cap():
    # 1000 paper / 10000 leader * 1000 leader order = 100, then 10x vs a 2x cap leaves 20
    n, scale, why = sized_notional("equity_ratio", 100, 1.0, 1000, 1000, 10000, 10, 100, 2)
    assert why == "" and n == pytest.approx(20) and scale == pytest.approx(0.2)
    n, _, why = sized_notional("fixed", 100, 1.0, 1000, None, None, None, 100, 2)
    assert why == "" and n == 100
    _, _, why = sized_notional("equity_ratio", 100, 1.0, 1000, None, None, None, 100, 2)
    assert "leader" in why


class C:
    def __init__(self, db=None, **over):
        base = dict(copy_enabled=True, copy_assets=["BTC", "ETH"], copy_venue="bybit", copy_leader_id="L",
                    copy_sizing="fixed", copy_notional_quote=100.0, copy_max_notional_quote=100.0,
                    copy_max_exposure_quote=300.0, copy_max_leverage=2.0, copy_max_slippage_pct=0.5,
                    copy_max_signal_age_s=3.0, copy_stop_pct=5.0, copy_max_hold_s=86400.0,
                    copy_paper_balance_quote=1000.0, copy_demo_enabled=False,
                    basis_latency_ms=0.0, basis_max_age_ms=10_000.0, basis_max_slippage_pct=0.3,
                    mom_enabled=False, mr_enabled=False, carry_enabled=False, xfund_enabled=False)
        base.update(over)
        self.clock = SimClock()
        self.db = db if db is not None else Database(":memory:", clock=self.clock)
        self.s = settings(**base)
        self.sc = BasisScanner(self.s, self.clock, db=self.db)
        for asset in ("BTC", "ETH"):
            self.sc.register_pair("bybit", asset, f"{asset}/USDT", f"{asset}/USDT:USDT")
            self.sc.set_fee("bybit", asset, "perp", 0.00055)
        self.ct = CopyTrading(self.sc, self.s, self.clock, db=self.db)
        self.mid = 100.0
        self._n = 0

    def quote(self, mid, asset="BTC"):
        self.mid = mid
        ts = Timestamps(recv_ts=self.clock.wall(), recv_mono=self.clock.mono())
        bids = [BookLevel(mid - 0.01 - i * 0.01, 1000.0) for i in range(3)]
        asks = [BookLevel(mid + 0.01 + i * 0.01, 1000.0) for i in range(3)]
        self.sc._pairs[("bybit", asset)].books["perp"] = OrderBook(
            exchange="bybit.perp", symbol=f"{asset}/USDT:USDT", bids=bids, asks=asks, asset=asset, ts=ts)

    def event(self, action="open", side="long", price=None, asset="BTC", **kw):
        self._n += 1
        ev = {"leader_id": "L", "event_id": kw.pop("event_id", f"e{self._n}"), "ts": self.clock.wall(),
              "asset": asset, "action": action, "side": side, "price": self.mid if price is None else price}
        ev.update(kw)
        return ev

    def fire(self, ev):
        assert self.ct.ingest(ev)["queued"] is True
        self.ct.tick()


def test_a_leader_open_and_close_is_a_paper_trade_with_its_own_balance():
    c = C()
    c.quote(100)
    c.fire(c.event())
    [t] = c.ct.trades()
    assert t["side"] == "long" and t["status"] == "open" and t["venue"] == "bybit"
    assert c.ct.balance()["paper_start_quote"] == 1000 and c.ct.balance()["in_use_quote"] == pytest.approx(100, abs=1)
    c.clock.advance(1)
    c.quote(101)
    c.fire(c.event(action="close", side=""))
    t = c.ct.trades()[0]
    assert t["status"] == "closed" and t["exit_reason"] == "leader closed" and t["net_quote"] > 0
    # the round trip paid the pair's taker, and the profit is larger than those fees
    assert t["fees_quote"] > 0 and t["net_quote"] > t["fees_quote"]
    assert c.ct.balance()["paper_equity_quote"] == pytest.approx(1000 + t["net_quote"])


def test_stale_slippage_wrong_leader_and_duplicates_are_not_copied():
    c = C()
    c.quote(100)
    old = c.event()
    old["ts"] = c.clock.wall() - 10
    c.fire(old)
    assert c.ct.trades() == [] and "old" in c.ct.stats()["last_skips"][-1]
    c.fire(c.event(price=102))  # 2 % from the mid, past the 0.5 % guard
    assert c.ct.trades() == [] and "mid" in c.ct.stats()["last_skips"][-1]
    other = c.event()
    other["leader_id"] = "someone-else"
    c.fire(other)
    assert c.ct.trades() == []
    ev = c.event()
    c.fire(ev)
    c.fire(dict(ev))  # same event id
    assert len(c.ct.trades()) == 1


def test_open_exposure_stops_at_60_percent_of_paper_equity():
    """The percent is of paper equity.  Exactly 60% is taken; 0.01 over is refused whole, not resized."""
    room = dict(copy_paper_balance_quote=1000.0, copy_max_exposure_pct=60.0,
                copy_max_exposure_quote=10_000.0, copy_max_notional_quote=10_000.0)
    exact = C(**room, copy_notional_quote=600.0)
    exact.quote(100)
    exact.fire(exact.event(price=100))
    assert len(exact.ct.trades()) == 1 and exact.ct.trades()[0]["status"] == "open"
    assert exact.ct.balance()["paper_equity_quote"] > 0

    over = C(**room, copy_notional_quote=600.01)
    over.quote(100)
    over.fire(over.event(price=100))
    assert over.ct.trades() == []
    assert over.ct.stats()["last_skips"][-1] == "BTC: open exposure 600.01 would pass 60% of paper equity (600.00)"

    both = C(**room, copy_notional_quote=400.0)
    both.quote(100)
    both.fire(both.event(price=100))
    both.quote(50, "ETH")
    both.fire(both.event(asset="ETH", price=50))
    assert [t["asset"] for t in both.ct.trades()] == ["BTC"]
    assert "60% of paper equity" in both.ct.stats()["last_skips"][-1]
    both.clock.advance(1)
    both.quote(100)
    both.fire(both.event(action="close", side="", price=100))
    assert both.ct.trades()[0]["status"] == "closed"
    both.quote(50, "ETH")
    both.fire(both.event(asset="ETH", price=50))
    assert [(t["asset"], t["status"]) for t in both.ct.trades()] == [("ETH", "open"), ("BTC", "closed")]


def test_exposure_cap_and_the_stop_override():
    c = C(copy_max_exposure_quote=150, copy_notional_quote=100, copy_max_notional_quote=100)
    c.quote(100)
    c.fire(c.event(price=100))
    c.quote(50, "ETH")
    c.fire(c.event(asset="ETH", price=50))
    assert len(c.ct.trades()) == 1 and "exposure" in c.ct.stats()["last_skips"][-1]
    c.clock.advance(1)
    c.quote(94)  # more than the 5 % stop on the open BTC long
    c.ct.tick()
    t = c.ct.trades()[0]
    assert t["status"] == "closed" and t["exit_reason"].startswith("stop") and t["net_quote"] < 0


def test_a_file_source_is_the_leader_and_the_book_is_not_momentums(tmp_path):
    path = tmp_path / "leader.jsonl"
    c = C(copy_source="file", copy_source_path=str(path), copy_leader_id="")
    c.quote(100)
    path.write_text(json.dumps(c.event()) + "\n", encoding="utf-8")
    c.ct.tick()
    assert c.ct.trades()[0]["status"] == "open"
    from latbot.basis.momentum import Momentum
    m = Momentum(c.sc, c.s, c.clock, db=c.db)
    assert m.trades() == []
    assert "paper_equity_quote" in c.ct.balance()
    assert c.db.list_copy_trades(10)[0]["id"] == c.ct.trades()[0]["id"]
    assert c.db.list_momentum_trades(10) == []


def test_disabled_ingests_nothing_until_it_is_on():
    c = C(copy_enabled=False)
    c.quote(100)
    c.fire(c.event())
    assert c.ct.trades() == []


async def test_demo_mirrors_a_paper_fill_and_refuses_a_live_adapter():
    c = C(copy_demo_enabled=True, copy_demo_notional_quote=100.0, max_risk_per_trade_pct=100.0,
          total_capital_quote=10_000.0)
    risk = RiskManager(c.s, c.db, c.clock, None)
    fake = FakeDemo()
    creds = ExchangeCredentials(name="bybit", api_key="k", api_secret="s")
    demo = StrategyDemo(c.ct, c.s, c.clock, risk, creds, enabled_key="copy_demo_enabled",
                        notional_key="copy_demo_notional_quote", cid_prefix="cp", label="copy", adapter=fake)
    await demo.start()
    c.quote(100)
    c.fire(c.event())
    await demo.step()
    assert len(fake.sent) == 1 and fake.sent[0][1] == "buy" and fake.sent[0][0].startswith("cp")
    assert c.ct.trades()[0]["demo"]["state"] == "open"
    c.clock.advance(1)
    c.quote(101)
    c.fire(c.event(action="close", side=""))
    await demo.step()
    assert len(fake.sent) == 2 and fake.sent[1][3] is True and c.ct.trades()[0]["demo"]["state"] == "closed"

    live = StrategyDemo(c.ct, c.s, c.clock, risk, creds, enabled_key="copy_demo_enabled",
                        notional_key="copy_demo_notional_quote", cid_prefix="cp", label="copy", adapter=FakeDemo(demo=False))
    await live.start()
    assert "demo" in live.status()["error"] and live.status()["ready"] is False


def test_the_runner_exposes_copy_on_its_own_ledger():
    clock = SimClock()
    r = BasisRunner(settings(basis_venues=[], basis_assets=["BTC"], copy_enabled=False, mr_enabled=False), clock,
                    leg_factory=lambda cfg, creds: None)
    assert r.ingest_copy({"event_id": "1", "asset": "BTC", "action": "open", "side": "long", "price": 1})["queued"]
    b = r.balance()
    assert b["copy"]["switched_off"] and b["copy"]["in_total"] is False
    assert b["copy"]["paper_start_quote"] == 1000
    assert b["meanrev"]["paper_start_quote"] == 1000
    assert "limitations" in r.snapshot()["copy"]
