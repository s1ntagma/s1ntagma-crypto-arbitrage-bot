"""Live data for the basis scanner: per venue a SPOT and a PERP ``CcxtAdapter`` (public, no keys) on a
PRIVATE event bus - the latency bot's pipeline, poller and diagnostics never see these books.

Perp books count contracts: their sizes are scaled to base units (``contract_size``) before the scanner
sees them.  Funding rates are polled every ``basis_funding_poll_s`` (then the funding carry reviews its positions);
the simulator ticks 4 times a second.
Research only: the runner never calls ``place_order``.
"""
from __future__ import annotations

import asyncio
import dataclasses
import time
import logging
from typing import Any, Callable

from .. import events
from ..config import ExchangeConfig, Settings
from ..events import EventBus
from ..models import BookLevel, ExchangeRole, OrderBook
from .scanner import BasisScanner
from .momentum import Momentum
from .xfund import FundingArb
from .copytrade import CopyTrading
from .meanrev import MeanReversion

log = logging.getLogger(__name__)

_TICK_S = 0.25
_ASSETS_REFRESH_S = 60.0
_HISTORY_REFRESH_S = 4 * 3600.0  # settled funding history of every pair (carry rate estimate, interval)  # the pool answers from its cache first, the full top-N a little later
# venue -> (spot ccxt id, perp ccxt id, spot taker, perp taker, quote).  Both legs use the SAME quote (no FX
# inside the basis): Kraken Futures perps settle in USD, so Kraken spot is BTC/USD, not BTC/USDT.
# Fees are replaced by the venue's own (adapter.fees) when known.
# Default taker fees are the published base tier (conservative: the higher of this and the library's
# market fee is charged, the account's own fee wins when keys are set).
VENUES: dict[str, tuple[str, str, float, float, str]] = {
    "binance": ("binance", "binance", 0.001, 0.0005, "USDT"),
    "okx": ("okx", "okx", 0.001, 0.0005, "USDT"),
    "mexc": ("mexc", "mexc", 0.0005, 0.0002, "USDT"),
    "gate": ("gate", "gate", 0.002, 0.0005, "USDT"),
    "bitget": ("bitget", "bitget", 0.001, 0.0006, "USDT"),
    "bybit": ("bybit", "bybit", 0.001, 0.00055, "USDT"),
    "htx": ("htx", "htx", 0.002, 0.0005, "USDT"),
    "kraken": ("kraken", "krakenfutures", 0.004, 0.0005, "USD"),
}

# venue -> (spot maker, perp maker): the published base tier, used until the venue's own fee is known
MAKER_FEES: dict[str, tuple[float, float]] = {
    "binance": (0.001, 0.0002), "okx": (0.0008, 0.0002), "bybit": (0.001, 0.0002), "mexc": (0.0, 0.0001),
    "gate": (0.002, 0.0002), "bitget": (0.001, 0.0002), "htx": (0.002, 0.0002), "kraken": (0.0025, 0.0002),
}

# perpetual-only venues: venue -> (ccxt id, perp taker, perp maker, quote).  No spot leg: no basis / carry
PERP_ONLY_VENUES: dict[str, tuple[str, float, float, str]] = {
    "hyperliquid": ("hyperliquid", 0.00045, 0.00015, "USDC"),
}


def venue_quote(venue: str) -> str:
    return VENUES[venue][4] if venue in VENUES else PERP_ONLY_VENUES[venue][3]


STRATEGIES = ("xfund", "momentum", "carry", "signals", "copy", "meanrev")
_PAUSED_KEY = "basis_paused"
_ARCHIVED_FLAG = "basis_signals_archived_v1"


def group_history(rows: list[tuple[str, str, float, float | None]]) -> dict[str, Any]:
    """Finished trades (strategy, coin, closed wall time, result or None = unknown) by local day and by
    coin.  Days newest first; coins worst result first."""
    days: dict[str, dict[str, Any]] = {}
    coins: dict[tuple[str, str], dict[str, Any]] = {}
    for strategy, coin, ts, net in rows:
        day = time.strftime("%Y-%m-%d", time.localtime(ts))
        d = days.setdefault(day, {"day": day, "trades": 0, "wins": 0, "unknown": 0, "total_quote": 0.0})
        s = d.setdefault(strategy, {"trades": 0, "wins": 0, "net_quote": 0.0})
        c = coins.setdefault((strategy, coin), {"strategy": strategy, "coin": coin, "trades": 0, "wins": 0,
                                                "unknown": 0, "net_quote": 0.0})
        d["trades"] += 1
        s["trades"] += 1
        c["trades"] += 1
        if net is None:
            d["unknown"] += 1
            c["unknown"] += 1
            continue
        won = 1 if net > 0 else 0
        d["wins"] += won
        s["wins"] += won
        c["wins"] += won
        d["total_quote"] += net
        s["net_quote"] += net
        c["net_quote"] += net
    return {"by_day": sorted(days.values(), key=lambda d: d["day"], reverse=True),
            "by_coin": sorted(coins.values(), key=lambda c: c["net_quote"])}

LegFactory = Callable[[ExchangeConfig, Any], Any]


def leg_name(venue: str, leg: str) -> str:
    return f"{venue}.{leg}"


def leg_configs(venue: str) -> dict[str, ExchangeConfig] | None:
    common = dict(role=ExchangeRole.SIGNAL, stream="book", book_depth=20, poll_tickers=False)
    po = PERP_ONLY_VENUES.get(venue)
    if po is not None:
        return {"perp": ExchangeConfig(name=leg_name(venue, "perp"), ccxt_id=po[0], market_type="swap",
                                       taker_fee=po[1], maker_fee=po[2], label=f"{venue} perp", **common)}
    spec = VENUES.get(venue)
    if spec is None:
        return None
    spot_id, perp_id, spot_fee, perp_fee, _quote = spec
    spot_maker, perp_maker = MAKER_FEES.get(venue, (spot_fee, perp_fee))
    return {
        "spot": ExchangeConfig(name=leg_name(venue, "spot"), ccxt_id=spot_id, market_type="spot",
                               taker_fee=spot_fee, maker_fee=spot_maker, label=f"{venue} spot", **common),
        "perp": ExchangeConfig(name=leg_name(venue, "perp"), ccxt_id=perp_id, market_type="swap",
                               taker_fee=perp_fee, maker_fee=perp_maker, label=f"{venue} perp", **common),
    }


class BasisRunner:
    def __init__(self, settings: Settings, clock: Any, db: Any | None = None, *,
                 leg_factory: LegFactory | None = None, asset_source: Callable[[], list[str]] | None = None,
                 risk: Any | None = None, demo_creds: Any | None = None, demo_key_report: str = "") -> None:
        self._settings = settings
        self._risk, self._demo_creds = risk, demo_creds
        self.demo: Any | None = None  # momentum on the Bybit DEMO account (built when a risk manager is given)
        self._asset_source = asset_source  # the bot's pool (market-cap order) when basis_assets is empty
        self._clock = clock
        self.bus = EventBus()  # private: these books never reach the latency pipeline
        self.scanner = BasisScanner(settings, clock, db=db)
        self.xfund = FundingArb(self.scanner, settings, clock, db=db)  # cross-venue funding on the same data
        self.momentum = Momentum(self.scanner, settings, clock, db=db)  # BTC / ETH momentum on the perp books
        self.copy = CopyTrading(self.scanner, settings, clock, db=db)  # leader events you supply, own paper book
        self.meanrev = MeanReversion(self.scanner, settings, clock, db=db)  # fade a stretch after it turns
        self.copy_demo: Any | None = None
        self.meanrev_demo: Any | None = None
        if risk is not None:
            from .demo_exec import MomentumDemo
            from .demo_mirror import StrategyDemo

            self.demo = MomentumDemo(self.momentum, settings, clock, risk, demo_creds, key_report=demo_key_report)
            self.copy_demo = StrategyDemo(
                self.copy, settings, clock, risk, demo_creds, enabled_key="copy_demo_enabled",
                notional_key="copy_demo_notional_quote", cid_prefix="cp", label="copy", key_report=demo_key_report)
            self.meanrev_demo = StrategyDemo(
                self.meanrev, settings, clock, risk, demo_creds, enabled_key="mr_demo_enabled",
                notional_key="mr_demo_notional_quote", cid_prefix="mr", label="meanrev", key_report=demo_key_report)
        self._db = db
        self.paused: dict[str, bool] = {k: False for k in STRATEGIES}
        self._load_paused()
        self._archive_once()
        self._factory = leg_factory or self._default_factory
        self.legs: dict[str, dict[str, Any]] = {}  # venue -> {"spot": adapter, "perp": adapter}
        self._route: dict[str, tuple[str, str]] = {}  # adapter name -> (venue, leg)
        self._tasks: list[asyncio.Task] = []
        self._known: set[str] = set()  # assets already offered to the legs
        self._unsub = self.bus.subscribe(events.BOOK, self._on_book)
        perp_only = [str(v).strip().lower() for v in (getattr(settings, "basis_perp_venues", None) or [])]
        wanted = [str(v).strip().lower() for v in settings.basis_venues if str(v).strip().lower() not in PERP_ONLY_VENUES]
        for venue in dict.fromkeys([*wanted, *(v for v in perp_only if v in PERP_ONLY_VENUES)]):
            cfgs = leg_configs(venue)
            if cfgs is None:
                log.warning("basis: unknown venue %s (known: %s)", venue, ", ".join(VENUES))
                continue
            legs: dict[str, Any] = {}
            for leg, cfg in cfgs.items():
                try:
                    legs[leg] = self._factory(cfg, None)
                    self._route[cfg.name] = (venue, leg)
                except Exception as exc:  # noqa: BLE001
                    log.error("basis: %s adapter not created: %s: %s", cfg.name, type(exc).__name__, str(exc)[:160])
            if len(legs) == len(cfgs):
                self.legs[venue] = legs

    def _default_factory(self, cfg: ExchangeConfig, creds: Any) -> Any:
        from ..exchanges.ccxt_adapter import CcxtAdapter  # lazy: ccxt.pro import is slow

        venue = cfg.name.split(".", 1)[0]
        quote = venue_quote(venue)
        # each leg resolves exactly the venue's quote, so both legs share it; the stream budget covers basis_top_n
        top_n = int(getattr(self._settings, "basis_top_n", 100) or 100)
        legs_settings = dataclasses.replace(self._settings, signal_quote_assets=[quote], quote_assets=[quote],
                                            ws_assets=max(int(self._settings.ws_assets), top_n))
        return CcxtAdapter(cfg, self.bus, self._clock, legs_settings, None)

    @property
    def assets(self) -> list[str]:
        """``basis_assets`` when set, else the first ``basis_top_n`` coins of the bot's pool."""
        explicit = [str(a).strip().upper() for a in (self._settings.basis_assets or []) if str(a).strip()]
        if explicit:
            return list(dict.fromkeys(explicit))
        source: list[str] = []
        if self._asset_source is not None:
            try:
                source = [str(a).upper() for a in (self._asset_source() or [])]
            except Exception:  # noqa: BLE001
                log.exception("basis: asset source failed")
        n = max(1, int(getattr(self._settings, "basis_top_n", 100) or 100))
        return list(dict.fromkeys(source))[:n]

    # ------------------------------------------------------------------ lifecycle
    async def start(self, wait_s: float = 120.0) -> None:
        if self.demo is not None or self.copy_demo is not None or self.meanrev_demo is not None:
            # at once: status must not wait for the venues below.  Demo adapters only; no live host.
            self._tasks.append(asyncio.create_task(self._demo_loop(), name="basis-demo"))
        assets = self.assets
        waited = 0.0
        while not assets and self._asset_source is not None and waited < wait_s:
            await asyncio.sleep(2.0)  # the pool answers a little after start (CoinGecko / cache)
            waited += 2.0
            assets = self.assets
        if not assets:
            log.warning("basis: no assets (basis_assets empty and the pool gave none); scanner idle")
        else:
            log.info("basis: %d assets (%s%s)", len(assets), ", ".join(assets[:10]), ", ..." if len(assets) > 10 else "")
        await asyncio.gather(*(self._start_venue(v, legs, assets) for v, legs in self.legs.items()),
                             return_exceptions=True)
        self._tasks += [asyncio.create_task(self._tick_loop(), name="basis-tick"),
                        asyncio.create_task(self._funding_loop(), name="basis-funding"),
                        asyncio.create_task(self._assets_loop(), name="basis-assets"),
                        asyncio.create_task(self._history_loop(), name="basis-funding-history")]

    async def _start_venue(self, venue: str, legs: dict[str, Any], assets: list[str]) -> None:
        self._known.update(assets)
        for leg, adapter in legs.items():
            try:
                await adapter.start(assets, ws_assets=len(assets))
            except Exception as exc:  # noqa: BLE001
                log.warning("basis: %s did not start: %s: %s", adapter.name, type(exc).__name__, str(exc)[:160])
        await self._register(venue, legs, assets)
        log.info("basis: %s ready (%s)", venue, ", ".join(p["asset"] for p in self.scanner.pairs() if p["venue"] == venue))

    async def refresh_assets_once(self) -> int:
        """Offer assets that entered the pool after start to every venue; running streams are kept.
        Returns the number of new assets offered."""
        new = [a for a in self.assets if a not in self._known]
        if not new:
            return 0
        self._known.update(new)
        for venue, legs in self.legs.items():
            for adapter in legs.values():
                try:
                    if getattr(adapter, "streamed_assets", lambda: [])():
                        await adapter.add_streams(new)
                    else:  # did not stream yet (start failed / empty pool): start with everything known
                        await adapter.start(sorted(self._known), ws_assets=len(self._known))
                except Exception as exc:  # noqa: BLE001
                    log.warning("basis: %s new streams failed: %s: %s", adapter.name, type(exc).__name__, str(exc)[:160])
            await self._register(venue, legs, new)
        log.info("basis: +%d assets (%s)", len(new), ", ".join(new[:10]))
        return len(new)

    async def _assets_loop(self) -> None:
        while True:
            await asyncio.sleep(_ASSETS_REFRESH_S)
            try:
                await self.refresh_assets_once()
            except asyncio.CancelledError:
                raise
            except Exception:  # noqa: BLE001
                log.exception("basis asset refresh failed")

    async def _register(self, venue: str, legs: dict[str, Any], assets: list[str]) -> None:
        spot, perp = legs.get("spot"), legs["perp"]
        if spot is None:  # a perp-only venue
            for asset in assets:
                ps = _symbol(perp, asset)
                if ps and self.scanner.register_perp(venue, asset, ps):
                    try:
                        fees = await perp.fees(ps)
                        self.scanner.set_fee(venue, asset, "perp", fees.taker, min(fees.maker, fees.taker))
                    except Exception as exc:  # noqa: BLE001
                        log.debug("basis: fees %s %s: %s", perp.name, ps, exc)
            return
        for asset in assets:
            ss, ps = _symbol(spot, asset), _symbol(perp, asset)
            if not ss or not ps:
                continue
            if self.scanner.register_pair(venue, asset, ss, ps):
                for leg, adapter, sym in (("spot", spot, ss), ("perp", perp, ps)):
                    try:
                        fees = await adapter.fees(sym)
                        self.scanner.set_fee(venue, asset, leg, fees.taker, min(fees.maker, fees.taker))
                    except Exception as exc:  # noqa: BLE001
                        log.debug("basis: fees %s %s: %s", adapter.name, sym, exc)

    async def stop(self) -> None:
        for t in self._tasks:
            t.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        self._tasks = []
        stops = [a.stop() for legs in self.legs.values() for a in legs.values() if hasattr(a, "stop")]
        for mirror in (self.demo, self.copy_demo, self.meanrev_demo):
            if mirror is not None:
                stops.append(mirror.stop())
        await asyncio.gather(*stops, return_exceptions=True)
        self.scanner.flush()

    # ------------------------------------------------------------------ data
    def _on_book(self, book: OrderBook) -> None:
        route = self._route.get(book.exchange)
        if route is None:
            return
        venue, leg = route
        if leg == "perp":
            adapter = self.legs.get(venue, {}).get("perp")
            size = _contract_size(adapter, book.symbol)
            if size != 1.0:
                book = dataclasses.replace(
                    book, bids=[BookLevel(lv.price, lv.size * size) for lv in book.bids],
                    asks=[BookLevel(lv.price, lv.size * size) for lv in book.asks])
        self.scanner.on_book(venue, leg, book)

    async def _tick_loop(self) -> None:
        while True:
            try:
                self.scanner.tick()
                self.xfund.tick()
                self.momentum.tick()
                self.copy.tick()
                self.meanrev.tick()
            except Exception:  # noqa: BLE001
                log.exception("basis tick failed")
            await asyncio.sleep(_TICK_S)

    def _mirrors(self) -> list[Any]:
        return [m for m in (self.demo, self.copy_demo, self.meanrev_demo) if m is not None]

    async def _demo_loop(self) -> None:
        mirrors = self._mirrors()
        await asyncio.gather(*(m.start() for m in mirrors))
        last_try = self._clock.mono()
        while True:
            try:
                if self._clock.mono() - last_try >= 60.0:
                    last_try = self._clock.mono()
                    for m in mirrors:
                        if not m._ready and not m._precheck():
                            await m.start()  # a failed connection (network, exchange) is tried again
                for m in mirrors:
                    await m.step()
            except asyncio.CancelledError:
                raise
            except Exception:  # noqa: BLE001
                log.exception("demo step failed")
            await asyncio.sleep(0.5)

    async def poll_funding_once(self) -> int:
        """Funding of every pair: all venues at once, one batch call per venue where it has one."""
        counts = await asyncio.gather(*(self._poll_venue_funding(v, legs["perp"]) for v, legs in self.legs.items()),
                                      return_exceptions=True)
        n = sum(c for c in counts if isinstance(c, int))
        try:
            self.scanner.carry_review()  # funding carry decides on fresh rates
            self.xfund.review()  # so does the cross-venue funding arbitrage
        except Exception:  # noqa: BLE001
            log.exception("basis: carry / xfund review failed")
        return n

    async def _poll_venue_funding(self, venue: str, perp: Any) -> int:
        fetch = getattr(perp, "fetch_funding_rate", None)
        pairs = [p for p in self.scanner.pairs() if p["venue"] == venue and p.get("quote_ok")]
        if fetch is None or not pairs:
            return 0
        batch: dict[str, Any] = {}
        many = getattr(perp, "fetch_funding_rates", None)
        if many is not None:
            try:
                batch = await many([p["perp_symbol"] for p in pairs]) or {}
            except Exception as exc:  # noqa: BLE001
                log.debug("basis: funding batch %s: %s", venue, exc)
        n = 0
        for p in pairs:
            r = batch.get(p["perp_symbol"])
            if r is None:
                try:
                    r = await fetch(p["perp_symbol"])
                except Exception as exc:  # noqa: BLE001
                    log.debug("basis: funding %s %s: %s", venue, p["perp_symbol"], exc)
                    continue
            self.scanner.set_funding(venue, p["asset"], r.get("rate"), r.get("interval_h"), r.get("next_ts"))
            n += 1
        return n

    async def poll_history_once(self) -> int:
        """Settled funding history of every pair (all venues at once, one pair after another per venue)."""
        async def venue_history(venue: str, perp: Any) -> int:
            fetch = getattr(perp, "fetch_funding_history", None)
            if fetch is None:
                return 0
            n = 0
            for p in [p for p in self.scanner.pairs() if p["venue"] == venue and p.get("quote_ok")]:
                try:
                    rows = await fetch(p["perp_symbol"], int(getattr(self._settings, "carry_history_n", 21) or 21))
                except Exception as exc:  # noqa: BLE001
                    log.debug("basis: funding history %s %s: %s", venue, p["perp_symbol"], exc)
                    continue
                if rows:
                    self.scanner.set_funding_history(venue, p["asset"], rows)
                    n += 1
            return n

        counts = await asyncio.gather(*(venue_history(v, legs["perp"]) for v, legs in self.legs.items()),
                                      return_exceptions=True)
        return sum(c for c in counts if isinstance(c, int))

    async def _history_loop(self) -> None:
        while True:
            try:
                n = await self.poll_history_once()
                log.info("basis: funding history of %d pairs", n)
            except asyncio.CancelledError:
                raise
            except Exception:  # noqa: BLE001
                log.exception("basis funding history failed")
            await asyncio.sleep(_HISTORY_REFRESH_S)

    async def _funding_loop(self) -> None:
        while True:
            try:
                await self.poll_funding_once()
            except asyncio.CancelledError:
                raise
            except Exception:  # noqa: BLE001
                log.exception("basis funding poll failed")
            await asyncio.sleep(max(30.0, float(self._settings.basis_funding_poll_s)))

    # ------------------------------------------------------------------ owner's buttons
    def _apply_paused(self) -> None:
        self.xfund.paused = self.paused["xfund"]
        self.momentum.paused = self.paused["momentum"]
        self.copy.paused = self.paused["copy"]
        self.meanrev.paused = self.paused["meanrev"]
        self.scanner.paused = {"carry": self.paused["carry"], "signals": self.paused["signals"]}

    def _load_paused(self) -> None:
        kv_get = getattr(self._db, "kv_get", None) if self._db is not None else None
        if kv_get is not None:
            try:
                saved = dict(kv_get(_PAUSED_KEY) or {})
                self.paused.update({k: bool(saved.get(k, False)) for k in STRATEGIES})
            except Exception:  # noqa: BLE001
                log.exception("basis: pause state not loaded")
        self._apply_paused()

    def _set_paused(self, strategy: str, value: bool) -> None:
        if strategy not in STRATEGIES:
            raise ValueError(f"unknown strategy {strategy!r} (known: {', '.join(STRATEGIES)})")
        self.paused[strategy] = value
        self._apply_paused()
        kv_set = getattr(self._db, "kv_set", None) if self._db is not None else None
        if kv_set is not None:
            try:
                kv_set(_PAUSED_KEY, dict(self.paused))
            except Exception:  # noqa: BLE001
                log.exception("basis: pause state not saved")

    def _archive_once(self) -> None:
        """Owner (2026-11-11): the switched-off spot/futures signal pairs go to the archive, once."""
        kv_get = getattr(self._db, "kv_get", None) if self._db is not None else None
        kv_set = getattr(self._db, "kv_set", None) if self._db is not None else None
        if kv_get is None or kv_set is None or bool(getattr(self._settings, "basis_train_all_signals", False)):
            return
        try:
            if not kv_get(_ARCHIVED_FLAG):
                self.scanner.archive_signals()
                kv_set(_ARCHIVED_FLAG, True)
        except Exception:  # noqa: BLE001
            log.exception("basis: archive of the signal pairs failed")

    def ingest_copy(self, raw: Any) -> dict[str, Any]:
        """Queue one leader event.  Paper only until a demo mirror (still demo-only) copies a fill."""
        return self.copy.ingest(raw)

    def open_now(self, strategy: str) -> dict[str, Any]:
        """Owner's button: lift the pause and open, now, what passes the strategy's own rules."""
        if strategy == "all":
            names = [s for s in ("xfund", "momentum", "carry", "copy", "meanrev")]
            return {"results": {s: self.open_now(s) for s in names}}
        self._set_paused(strategy, False)
        if strategy == "xfund":
            res = self.xfund.open_now()
        elif strategy == "momentum":
            res = self.momentum.open_now()
        elif strategy == "copy":
            res = self.copy.open_now()
        elif strategy == "meanrev":
            res = self.meanrev.open_now()
        elif strategy in ("carry", "signals"):
            res = self.scanner.open_now(carry=strategy == "carry")
        else:
            raise ValueError(f"unknown strategy {strategy!r}")
        log.info("basis: owner pressed open for %s: %s", strategy, res.get("reason"))
        return {**res, "paused": False}

    def close_all(self, strategy: str) -> dict[str, Any]:
        """Close every open (virtual) position of the strategy by market and stop its new entries."""
        if strategy == "all":
            res = {s: self.close_all(s) for s in STRATEGIES}
            return {"closed": sum(r["closed"] for r in res.values()), "paused": True, "results": res}
        self._set_paused(strategy, True)
        reason = "closed by owner"
        if strategy == "xfund":
            n = self.xfund.close_all(reason)
        elif strategy == "momentum":
            n = self.momentum.close_all(reason)
        elif strategy == "copy":
            n = self.copy.close_all(reason)
        elif strategy == "meanrev":
            n = self.meanrev.close_all(reason)
        elif strategy in ("carry", "signals"):
            n = self.scanner.close_all(carry=strategy == "carry", reason=reason)
        else:
            raise ValueError(f"unknown strategy {strategy!r}")
        log.info("basis: owner closed %d open position(s) of %s; new entries paused", n, strategy)
        return {"closed": n, "paused": True}

    def resume(self, strategy: str) -> dict[str, Any]:
        self._set_paused(strategy, False)
        log.info("basis: owner resumed %s", strategy)
        return {"paused": False}

    def history(self) -> dict[str, Any]:
        """What the bot did: finished trades of the strategies in use by day and by coin + the archive."""
        done = ("closed", "one_leg", "no_fill")
        rows: list[tuple[str, str, float, float | None]] = []
        rows += [("xfund", t.asset, t.closed_ts or t.signal_ts, t.net_quote)
                 for t in self.xfund._trades if t.status in done]
        rows += [("momentum", t.asset, t.closed_ts or t.signal_ts, t.net_quote if t.status == "closed" else None)
                 for t in self.momentum._trades if t.status in ("closed", "no_data", "abandoned")]
        rows += [("copy", t.asset, t.closed_ts or t.signal_ts, t.net_quote if t.status == "closed" else None)
                 for t in self.copy._trades if t.status in ("closed", "no_data", "abandoned")]
        rows += [("meanrev", t.asset, t.closed_ts or t.signal_ts, t.net_quote if t.status == "closed" else None)
                 for t in self.meanrev._trades if t.status in ("closed", "no_data", "abandoned")]
        rows += [("carry", t.asset, t.closed_ts or t.signal_ts, t.net_quote)
                 for t in self.scanner._trades if t.trigger == "carry" and t.status in done]
        return {**group_history(rows), "archive": self.scanner.archive()}

    def balance(self) -> dict[str, Any]:
        """One plus / minus number per strategy (finished trades + open positions if closed now) and the
        total of the strategies that are in use (a switched-off one stays visible, outside the total)."""
        parts = {"xfund": self.xfund.balance(), "momentum": self.momentum.balance(),
                 "carry": self.scanner.balance(carry=True), "signals": self.scanner.balance(carry=False),
                 "copy": self.copy.balance(), "meanrev": self.meanrev.balance()}
        parts["signals"]["switched_off"] = not bool(getattr(self._settings, "basis_train_all_signals", False))
        parts["copy"]["switched_off"] = not self.copy.enabled
        parts["meanrev"]["switched_off"] = not self.meanrev.enabled
        for name, p in parts.items():
            p["in_total"] = not p.get("switched_off", False)
            p["paused"] = self.paused[name]
        keys = ("closed_quote", "open_quote", "total_quote", "in_use_quote")
        parts["total"] = {k: sum(p[k] for p in parts.values() if p["in_total"]) for k in keys}
        return parts

    def snapshot(self, history_limit: int = 300) -> dict[str, Any]:
        pairs = self.scanner.pairs()
        return {
            "enabled": True,
            "venues": sorted(self.legs),
            "assets": self.assets,
            "pairs": pairs,
            "stats": self.scanner.stats(),
            "trades": self.scanner.trades(200),
            "balance": self.balance(),
            "paused": dict(self.paused),
            "history_days": self.history(),
            "auto_paused": [*self.xfund.auto_paused(), *self.scanner.auto_paused()],
            "xfund": {"stats": self.xfund.stats(), "candidates": self.xfund.candidates,
                      "trades": self.xfund.trades(100)},
            "momentum_demo": self.demo.status() if self.demo is not None else None,
            "momentum": {"stats": self.momentum.stats(), "status": self.momentum.status(),
                         "trades": self.momentum.trades(100)},
            "copy_demo": self.copy_demo.status() if self.copy_demo is not None else None,
            "copy": {"stats": self.copy.stats(), "trades": self.copy.trades(100),
                     "limitations": self.copy.limitations()},
            "meanrev_demo": self.meanrev_demo.status() if self.meanrev_demo is not None else None,
            "meanrev": {"stats": self.meanrev.stats(), "status": self.meanrev.status(),
                        "trades": self.meanrev.trades(100)},
            "history": {f"{p['venue']}:{p['asset']}": self.scanner.history(p["venue"], p["asset"], history_limit)
                        for p in pairs},
            "settings": {k: getattr(self._settings, k) for k in (
                "basis_mode", "basis_notional_quote", "basis_fut_upper_pct", "basis_spot_lower_pct",
                "basis_ref_window_s", "basis_exit_basis_pct", "basis_min_convergence_pct", "basis_max_hold_s", "basis_latency_ms",
                "basis_max_skew_ms", "basis_max_age_ms", "basis_max_slippage_pct", "carry_enabled",
                "carry_notional_quote", "carry_horizon_h", "carry_min_edge_pct", "carry_exit_rate",
                "carry_confirm_polls", "carry_max_hold_h", "carry_max_positions", "carry_leverage",
                "carry_maint_margin", "carry_liq_guard_pct", "carry_history_n", "carry_min_positive_share",
                "carry_exit_horizon_h", "carry_exec", "xfund_exec", "maker_wait_s", "basis_perp_venues", "auto_pause_losses", "auto_pause_days", "xfund_enabled", "xfund_notional_quote", "xfund_horizon_h",
                "xfund_min_edge_pct", "xfund_max_positions", "xfund_leverage", "xfund_liq_guard_pct",
                "xfund_exit_horizon_h", "xfund_max_hold_h", "mom_enabled", "mom_assets", "mom_venues",
                "mom_notional_quote", "mom_window_s", "mom_entry_pct", "mom_trend_s", "mom_trend_pct",
                "mom_stop_pct", "mom_trail_pct", "mom_trail_arm_pct", "mom_entry_mode",
                "mom_pullback_pct", "mom_pullback_max_pct", "mom_pullback_resume_pct",
                "mom_htf_enabled", "mom_htf_ema_s", "mom_htf_min_sep_pct",
                "mom_vol_enabled", "mom_vol_lookback_s", "mom_vol_exclude_s", "mom_vol_bucket_s",
                "mom_vol_min_pct", "mom_max_hold_s", "mom_cooldown_s", "mom_demo_enabled",
                "mom_demo_notional_quote",
                "copy_enabled", "copy_leader_id", "copy_source", "copy_source_path", "copy_venue", "copy_assets",
                "copy_sizing", "copy_notional_quote", "copy_equity_ratio", "copy_max_notional_quote",
                "copy_max_exposure_quote", "copy_max_exposure_pct", "copy_max_leverage", "copy_max_slippage_pct", "copy_max_signal_age_s",
                "copy_stop_pct", "copy_max_hold_s", "copy_paper_balance_quote", "copy_demo_enabled",
                "copy_demo_notional_quote",
                "mr_enabled", "mr_assets", "mr_venues", "mr_notional_quote", "mr_use_1h", "mr_use_2h",
                "mr_fast_s", "mr_slow_s", "mr_dev_pct", "mr_turn_window_s", "mr_turn_pct", "mr_exit_band_pct",
                "mr_stop_pct", "mr_max_hold_s", "mr_cooldown_s", "mr_trend_s", "mr_trend_block_pct",
                "mr_vol_enabled", "mr_vol_max_pct", "mr_paper_balance_quote", "mr_demo_enabled",
                "mr_demo_notional_quote", "mr_cost_multiple")},
        }


def _symbol(adapter: Any, asset: str) -> str | None:
    fn = getattr(adapter, "symbol_for", None)
    try:
        return fn(asset) if callable(fn) else None
    except Exception:  # noqa: BLE001
        return None


def _contract_size(adapter: Any, symbol: str) -> float:
    fn = getattr(adapter, "contract_size", None)
    try:
        size = float(fn(symbol)) if callable(fn) else 1.0
    except Exception:  # noqa: BLE001
        return 1.0
    return size if size > 0 else 1.0


__all__ = ["BasisRunner", "PERP_ONLY_VENUES", "VENUES", "leg_configs", "leg_name", "venue_quote"]
