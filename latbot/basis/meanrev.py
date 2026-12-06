"""Mean reversion on a perp book (virtual).  Enter only after price has turned back toward the average.

The stretch is the perp mid versus its 1h average, its 2h average, or both (``mr_use_1h``,
``mr_use_2h``).  A print that is merely far from the average is not an entry: inside
``mr_turn_window_s`` the extreme must have given back ``mr_turn_pct``, and the price must still be
at least ``mr_dev_pct`` beyond every average that is switched on.  That is a fade of a stretch, not
a fade of a print that is still running.

Exit when the mid is within ``mr_exit_band_pct`` of the average of the averages in use, or on
``mr_stop_pct``, or at ``mr_max_hold_s``.

Two guards refuse a fade of a trend.  The return over ``mr_trend_s`` in the same direction as the
stretch, at or above ``mr_trend_block_pct``, blocks the entry.  Background volatility (mean absolute
bucket move, the same measure Momentum uses) above ``mr_vol_max_pct`` blocks it too.

The distance from the entry back to the exit band has to clear the round trip that this bot already
assumes.  Round-trip taker is ``2 * pair taker fee``.  Slippage is the existing
``basis_max_slippage_pct`` cap (not a new one).  An entry is refused unless

    mr_dev_pct - mr_exit_band_pct  >  mr_cost_multiple * (round-trip taker percent + basis_max_slippage_pct)

with ``mr_cost_multiple`` defaulting to 1.25.  The fee rate and the slippage cap are read, never
written.  Fills still go through the scanner's book walk after ``basis_latency_ms``.

The paper book starts at ``mr_paper_balance_quote`` and is not shared with Momentum or with copy
trading.  ``mr_demo_enabled`` mirrors filled paper positions onto Bybit Demo only.
"""
from __future__ import annotations

import itertools
import logging
from collections import deque
from dataclasses import asdict, dataclass, field
from typing import Any

from ..models import Side
from .momentum import background_vol_pct

log = logging.getLogger(__name__)

_ACTIVE = ("pending", "open", "closing")
_KEEP = 1000
_EPS = 1e-12
_SAMPLE_S = 1.0


def clears_costs(dev_pct: float, exit_band_pct: float, taker_fee: float, slippage_cap_pct: float,
                 multiple: float) -> bool:
    """True when the distance from a threshold entry to the exit band beats fees and the slippage cap.

    ``taker_fee`` is a fraction (0.00055).  ``slippage_cap_pct`` and the deviations are in percent,
    matching ``basis_max_slippage_pct`` and ``mr_dev_pct``.  ``multiple`` > 1 demands a margin on top
    of that sum so a trade is not sized to land on the fee.
    """
    remaining = float(dev_pct) - float(exit_band_pct)
    cost = 2.0 * max(0.0, float(taker_fee)) * 100.0 + max(0.0, float(slippage_cap_pct))
    return remaining > max(1.0, float(multiple)) * cost


def sma(points, now: float, window_s: float) -> float | None:
    """Simple average of samples inside the window.  None until the window is 80 % covered."""
    if window_s <= 0 or not points:
        return None
    start = now - window_s
    window = [px for t, px in points if t >= start and px > 0]
    if len(window) < 2:
        return None
    first = next(t for t, px in points if t >= start)
    if now - first < 0.8 * window_s:
        return None
    return sum(window) / len(window)


def turned(points, now: float, window_s: float, extension: int, turn_pct: float) -> bool:
    """True when the window's extreme has given back ``turn_pct`` and price is no longer at it.

    ``extension`` +1 means the stretch was upward (the fade is a short).  The extreme and the
    give-back are both inside the window, so a restart cannot invent a turn that is not in the prices.
    """
    if window_s <= 0 or turn_pct < 0 or not points:
        return False
    start = now - window_s
    seq = [(t, px) for t, px in points if t >= start and px > 0]
    if len(seq) < 2 or now - seq[0][0] < 0.8 * window_s:
        return False
    ext = max(px for _, px in seq) if extension > 0 else min(px for _, px in seq)
    cur = seq[-1][1]
    if ext <= 0 or abs(cur - ext) <= _EPS * ext:
        return False
    retrace = (ext - cur) / ext * 100.0 * (1 if extension > 0 else -1)
    return retrace + 1e-12 >= turn_pct


@dataclass
class MrTrade:
    id: str
    asset: str
    venue: str
    direction: int
    signal_ts: float
    dev_pct: float
    target_qty: float
    status: str = "pending"
    opened_ts: float | None = None
    closed_ts: float | None = None
    qty: float = 0.0
    entry_qty: float = 0.0
    entry_px: float = 0.0
    exit_px: float = 0.0
    cash_quote: float = 0.0
    fees_quote: float = 0.0
    funding_quote: float = 0.0
    funding_applied: float | None = None
    partial: bool = False
    exit_reason: str = ""
    net_quote: float | None = None
    net_pct: float | None = None
    open_net_quote: float | None = None
    open_net_ts: float | None = None
    resumed: bool = False
    demo: dict = field(default_factory=dict)
    due_mono: float | None = None
    opened_mono: float | None = None
    last_fresh_mono: float | None = None

    def to_dict(self) -> dict[str, Any]:
        d = asdict(self)
        d["side"] = "long" if self.direction > 0 else "short"
        d["position_quote"] = (self.entry_qty or self.target_qty) * self.entry_px if self.entry_px else None
        return d


class _Series:
    def __init__(self, maxlen: int) -> None:
        self.venue: str | None = None
        self.points: deque = deque(maxlen=maxlen)
        self.last_fresh_mono: float | None = None
        self.armed = {1: False, -1: False}


class MeanReversion:
    def __init__(self, scanner: Any, settings: Any, clock: Any, db: Any | None = None) -> None:
        self.sc = scanner
        self._s = settings
        self._clock = clock
        self._db = db
        self._trades: list[MrTrade] = []
        self._ids = itertools.count(1)
        self._series: dict[tuple[str, str], _Series] = {}
        self._cooldown: dict[str, float] = {}
        self._blocked: dict[str, str] = {}
        self.paused = False
        self._load()

    def _f(self, name: str, default: float) -> float:
        try:
            return float(getattr(self._s, name, default))
        except (TypeError, ValueError):
            return default

    def _flag(self, name: str, default: bool = False) -> bool:
        return bool(getattr(self._s, name, default))

    @property
    def enabled(self) -> bool:
        return bool(getattr(self._s, "mr_enabled", False))

    def _assets(self) -> list[str]:
        return [str(a).upper() for a in (getattr(self._s, "mr_assets", None) or ["BTC", "ETH"])]

    def _venues(self) -> list[str]:
        return [str(v).lower() for v in (getattr(self._s, "mr_venues", None) or ["bybit"])]

    def _windows(self) -> list[float]:
        out = []
        if self._flag("mr_use_1h", True):
            out.append(self._f("mr_fast_s", 3600.0))
        if self._flag("mr_use_2h", True):
            out.append(self._f("mr_slow_s", 7200.0))
        return out

    def _maxlen(self) -> int:
        span = max(self._windows() or [3600.0])
        span = max(span, self._f("mr_trend_s", 7200.0), self._f("mr_turn_window_s", 900.0))
        if self._flag("mr_vol_enabled", True):
            span = max(span, self._f("mr_vol_lookback_s", 3600.0))
        return int(span / _SAMPLE_S) + 120

    def _book(self, venue: str, asset: str, now: float) -> tuple[Any, Any] | tuple[None, None]:
        p = self.sc._pairs.get((venue, asset))
        if p is None:
            return None, None
        b = self.sc._leg_book(p, "perp", now)
        return (p, b) if b is not None and b.mid else (None, None)

    def _series_of(self, asset: str, venue: str) -> _Series:
        n = self._maxlen()
        sr = self._series.get((asset, venue))
        if sr is None:
            sr = self._series[(asset, venue)] = _Series(n)
            sr.venue = venue
        elif sr.points.maxlen is not None and sr.points.maxlen < n:
            sr.points = deque(sr.points, maxlen=n)
        return sr

    def _sample(self, asset: str, now: float) -> None:
        stale_s = self._f("mr_stale_s", 60.0)
        for v in self._venues():
            _, b = self._book(v, asset, now)
            if b is None:
                sr = self._series.get((asset, v))
                if sr is not None and sr.points and sr.last_fresh_mono is not None and now - sr.last_fresh_mono > stale_s:
                    sr.points.clear()
                    sr.armed = {1: False, -1: False}
                continue
            sr = self._series_of(asset, v)
            sr.last_fresh_mono = now
            if not sr.points or now - sr.points[-1][0] >= _SAMPLE_S:
                sr.points.append((now, b.mid))

    def _fresh(self, sr: _Series, now: float) -> bool:
        return bool(sr.points) and sr.last_fresh_mono is not None and now - sr.last_fresh_mono <= 2.0 * _SAMPLE_S

    def _means(self, sr: _Series, now: float) -> list[float] | None:
        windows = self._windows()
        if not windows:
            return None
        out = []
        for w in windows:
            m = sma(sr.points, now, w)
            if m is None:
                return None
            out.append(m)
        return out

    def _extension(self, sr: _Series, now: float) -> tuple[int, float] | None:
        """``(extension sign, smallest |deviation| percent)`` when every average agrees, else None."""
        means = self._means(sr, now)
        if not means or not sr.points:
            return None
        px = sr.points[-1][1]
        devs = [(px / m - 1.0) * 100.0 for m in means]
        need = self._f("mr_dev_pct", 1.5)
        if all(d >= need for d in devs):
            return 1, min(devs)
        if all(d <= -need for d in devs):
            return -1, min(abs(d) for d in devs)
        return None

    def _ref(self, sr: _Series, now: float) -> float | None:
        means = self._means(sr, now)
        if not means:
            return None
        return sum(means) / len(means)

    def _trend_blocks(self, sr: _Series, now: float, extension: int) -> bool:
        window = self._f("mr_trend_s", 7200.0)
        block = self._f("mr_trend_block_pct", 3.0)
        if window <= 0 or block <= 0:
            return False
        start = now - window
        old = next((pt for pt in sr.points if pt[0] >= start), None)
        if old is None or now - old[0] < 0.8 * window or old[1] <= 0:
            return True  # the trend is not known yet: do not fade
        move = (sr.points[-1][1] / old[1] - 1.0) * 100.0
        return move * extension >= block

    def _vol_blocks(self, sr: _Series, now: float) -> bool:
        if not self._flag("mr_vol_enabled", True):
            return False
        vol = background_vol_pct(sr.points, now, self._f("mr_vol_lookback_s", 3600.0), 0.0, self._f("mr_vol_bucket_s", 60.0))
        if vol is None:
            return True
        return vol > self._f("mr_vol_max_pct", 0.25) + 1e-12

    def _cost_blocks(self, venue: str, asset: str) -> str:
        p = self.sc._pairs.get((venue, asset))
        taker = p.taker["perp"] if p is not None else 0.00055
        if clears_costs(self._f("mr_dev_pct", 1.5), self._f("mr_exit_band_pct", 0.20), taker,
                        self._f("basis_max_slippage_pct", 0.3), self._f("mr_cost_multiple", 1.25)):
            return ""
        return (f"{asset}: distance to the mean ({self._f('mr_dev_pct', 1.5):g}% minus the "
                f"{self._f('mr_exit_band_pct', 0.2):g}% exit band) does not clear "
                f"{self._f('mr_cost_multiple', 1.25):g}x the round-trip taker plus the slippage cap")

    def _setup(self, sr: _Series, now: float) -> tuple[int, float] | None:
        """Direction to trade (+1 long) and the deviation, or None."""
        if not self._fresh(sr, now):
            return None
        ext = self._extension(sr, now)
        if ext is None:
            return None
        extension, dev = ext
        if not turned(sr.points, now, self._f("mr_turn_window_s", 900.0), extension, self._f("mr_turn_pct", 0.20)):
            return None
        return -extension, dev  # fade: short a high stretch, long a low one

    def _why(self, asset: str, sr: _Series, now: float) -> str:
        cost = self._cost_blocks(sr.venue or "", asset)
        if cost:
            return cost
        ext = self._extension(sr, now)
        if ext is None:
            return f"{asset}: price is inside the {self._f('mr_dev_pct', 1.5):g}% band of the average, or the average is still warming up"
        extension, _dev = ext
        if not turned(sr.points, now, self._f("mr_turn_window_s", 900.0), extension, self._f("mr_turn_pct", 0.20)):
            return f"{asset}: stretched, waiting for a {self._f('mr_turn_pct', 0.2):g}% turn back toward the average"
        if self._trend_blocks(sr, now, extension):
            return f"{asset}: the {self._f('mr_trend_s', 7200):g}s move is a trend ({self._f('mr_trend_block_pct', 3):g}%); not fading it"
        if self._vol_blocks(sr, now):
            return f"{asset}: volatility is above {self._f('mr_vol_max_pct', 0.25):g}% or still warming up"
        return f"{asset}: no entry"

    def tick(self, now: float | None = None) -> None:
        active = any(t.status in _ACTIVE for t in self._trades)
        if not self.enabled and not active:
            return
        now = self._clock.mono() if now is None else now
        for asset in self._assets():
            self._sample(asset, now)
            if self.enabled:
                self._signal(asset, now)
        for t in list(self._trades):
            if t.status in _ACTIVE:
                self._manage(t, now)

    def _lead(self, asset: str, now: float) -> _Series | None:
        for v in self._venues():
            sr = self._series.get((asset, v))
            if sr is not None and self._fresh(sr, now) and self._means(sr, now) is not None:
                return sr
        return None

    def _signal(self, asset: str, now: float) -> None:
        lead = self._lead(asset, now)
        for v in self._venues():
            sr = self._series.get((asset, v))
            if sr is None or not self._fresh(sr, now):
                continue
            setup = self._setup(sr, now)
            # guards sit in the edge, not after it: a stretch that is still too violent stays unarmed
            # and can fire later, once the guard lifts, without a second trip through the extreme
            blocked = setup is not None and (
                self._trend_blocks(sr, now, -setup[0]) or self._vol_blocks(sr, now) or bool(self._cost_blocks(sr.venue or "", asset)))
            for d in (1, -1):
                cond = setup is not None and setup[0] == d and not blocked
                fired = cond and not sr.armed[d]
                sr.armed[d] = cond
                if not fired or sr is not lead or self.paused:
                    continue
                if now < self._cooldown.get(asset, float("-inf")):
                    continue
                if any(t.asset == asset and t.status in _ACTIVE for t in self._trades):
                    continue
                self._enter(asset, sr, d, setup[1], now)

    def _enter(self, asset: str, sr: _Series, direction: int, dev: float, now: float) -> str:
        """Open, or return the reason it was refused.  Callers have already seen a valid setup."""
        cost = self._cost_blocks(sr.venue or "", asset)
        if cost:
            self._blocked[asset] = cost
            return cost
        extension = -direction
        if self._trend_blocks(sr, now, extension):
            why = f"{asset}: trend guard ({self._f('mr_trend_block_pct', 3):g}% over {self._f('mr_trend_s', 7200):g}s)"
            self._blocked[asset] = why
            return why
        if self._vol_blocks(sr, now):
            why = f"{asset}: volatility guard ({self._f('mr_vol_max_pct', 0.25):g}%)"
            self._blocked[asset] = why
            return why
        mid = sr.points[-1][1]
        notional = self._f("mr_notional_quote", 100.0)
        free = self.balance()["paper_free_quote"]
        if notional > free + 1e-9:
            why = f"{asset}: paper free ${free:.0f} is below the ${notional:.0f} order"
            self._blocked[asset] = why
            return why
        self._blocked.pop(asset, None)
        t = MrTrade(id=f"mr-{asset}-{sr.venue}-{int(self._clock.wall() * 1000)}-{next(self._ids)}",
                    asset=asset, venue=sr.venue or "", direction=direction, signal_ts=self._clock.wall(),
                    dev_pct=dev, target_qty=notional / mid)
        t.due_mono = now + self._f("basis_latency_ms", 300.0) / 1000.0
        self._trades.append(t)
        del self._trades[:-_KEEP]
        self._save(t)
        log.info("meanrev %s %s on %s: deviation %.2f%%", "LONG" if direction > 0 else "SHORT", asset, sr.venue, dev)
        return ""

    def open_now(self) -> dict[str, Any]:
        self.paused = False
        if not self.enabled:
            return {"opened": 0, "reason": "the strategy is switched off (mr_enabled)"}
        now = self._clock.mono()
        opened, notes = 0, []
        for asset in self._assets():
            self._sample(asset, now)
            if any(t.asset == asset and t.status in _ACTIVE for t in self._trades):
                notes.append(f"{asset}: a position is already open")
                continue
            sr = self._lead(asset, now)
            if sr is None:
                notes.append(f"{asset}: the average is still warming up")
                continue
            setup = self._setup(sr, now)
            if setup is None:
                notes.append(self._why(asset, sr, now))
                continue
            why = self._enter(asset, sr, setup[0], setup[1], now)
            if why:
                notes.append(why)
            else:
                opened += 1
                notes.append(f"{asset}: {'long' if setup[0] > 0 else 'short'} opened")
        return {"opened": opened, "reason": "; ".join(notes) or "no coins configured"}

    def _fill(self, t: MrTrade, side: Side, qty: float, now: float) -> tuple[float, float]:
        p = self.sc._pairs.get((t.venue, t.asset))
        if p is None:
            return 0.0, 0.0
        q, px = self.sc._fill(p, "perp", side, qty, now)
        if q > 0:
            notional = q * px
            t.cash_quote += notional if side == Side.SELL else -notional
            t.fees_quote += notional * p.taker["perp"]
        return q, px

    def _manage(self, t: MrTrade, now: float) -> None:
        if t.status == "pending":
            if now < (t.due_mono or 0.0):
                return
            q, px = self._fill(t, Side.BUY if t.direction > 0 else Side.SELL, t.target_qty, now)
            if q <= _EPS:
                t.status, t.exit_reason = "no_fill", "no fresh book or no depth within the slippage cap"
                self._close(t)
                return
            t.qty, t.entry_qty, t.entry_px = q, q, px
            t.partial = q < t.target_qty * (1.0 - 1e-9)
            t.status, t.opened_ts, t.opened_mono, t.last_fresh_mono = "open", self._clock.wall(), now, now
            if self.paused:
                t.status, t.exit_reason = "closing", "closed by owner"
            self._save(t)
            return
        p = self.sc._pairs.get((t.venue, t.asset))
        b = self.sc._leg_book(p, "perp", now) if p is not None else None
        if b is None or not b.bids or not b.asks:
            if now - (t.last_fresh_mono or now) > self._f("mr_stale_s", 60.0):
                t.status, t.exit_reason = "no_data", f"no fresh price for {self._f('mr_stale_s', 60.0):g} s: outcome unknown"
                self._close(t)
            return
        t.last_fresh_mono = now
        self._funding(t, p)
        if t.status == "closing":
            self._exit(t, now)
            return
        px = b.bids[0].price if t.direction > 0 else b.asks[0].price
        out = t.qty * px
        t.open_net_quote = t.cash_quote + (out if t.direction > 0 else -out) - t.fees_quote - out * p.taker["perp"] + t.funding_quote
        t.open_net_ts = self._clock.wall()
        ref = None
        sr = self._series.get((t.asset, t.venue))
        if sr is not None:
            ref = self._ref(sr, now)
        reason = ""
        if ref and abs(px / ref - 1.0) * 100.0 <= self._f("mr_exit_band_pct", 0.20):
            reason = "near the mean"
        elif t.entry_px and (px / t.entry_px - 1.0) * 100.0 * t.direction <= -self._f("mr_stop_pct", 0.8):
            reason = f"stop {self._f('mr_stop_pct', 0.8):g}% hit"
        elif now - (t.opened_mono or now) >= self._f("mr_max_hold_s", 7200.0):
            reason = "max hold"
        if reason:
            t.status, t.exit_reason = "closing", reason
            self._exit(t, now)

    def _exit(self, t: MrTrade, now: float) -> None:
        q, px = self._fill(t, Side.SELL if t.direction > 0 else Side.BUY, t.qty, now)
        if q > 0:
            t.exit_px = px
            t.qty = max(0.0, t.qty - q)
        if t.qty <= _EPS:
            t.status = "closed"
            self._close(t)
        else:
            t.partial = True
            self._save(t)

    def _funding(self, t: MrTrade, p: Any) -> None:
        ts = p.funding_next_ts
        if not ts or p.funding_rate is None or t.opened_ts is None or t.funding_applied == ts:
            return
        if t.opened_ts < ts <= self._clock.wall():
            b = p.books.get("perp")
            px = b.mid if b is not None and b.mid else t.entry_px
            t.funding_quote += -t.direction * p.funding_rate * t.qty * px
            t.funding_applied = ts

    def _close(self, t: MrTrade) -> None:
        t.closed_ts = self._clock.wall()
        t.due_mono = None
        if t.status == "closed":
            t.net_quote = t.cash_quote - t.fees_quote + t.funding_quote
            notional = t.entry_px * t.entry_qty
            t.net_pct = t.net_quote / notional * 100.0 if notional > 0 else None
        self._save(t)
        if t.status in ("closed", "no_data"):
            self._cooldown[t.asset] = self._clock.mono() + self._f("mr_cooldown_s", 1800.0)

    def _save(self, t: MrTrade) -> None:
        fn = getattr(self._db, "save_meanrev_trade", None) if self._db is not None else None
        if fn is None:
            return
        try:
            fn(t.to_dict())
        except Exception:  # noqa: BLE001
            log.exception("meanrev trade %s not saved", t.id)

    def _load(self) -> None:
        fn = getattr(self._db, "list_meanrev_trades", None) if self._db is not None else None
        if fn is None:
            return
        try:
            rows = fn(_KEEP)
        except Exception:  # noqa: BLE001
            log.exception("meanrev trades not loaded")
            return
        known = set(MrTrade.__dataclass_fields__)
        for r in reversed(rows):
            try:
                t = MrTrade(**{k: v for k, v in r.items() if k in known})
            except TypeError:
                continue
            if t.status in ("open", "closing") and t.opened_ts is not None and t.qty > _EPS:
                now = self._clock.mono()
                t.status, t.resumed, t.exit_reason = "open", True, ""
                t.opened_mono = now - max(0.0, self._clock.wall() - t.opened_ts)
                t.last_fresh_mono, t.due_mono = now, None
                self._save(t)
            elif t.status in _ACTIVE:
                t.status, t.closed_ts, t.exit_reason = "abandoned", self._clock.wall(), "process restarted: outcome unknown"
                t.due_mono = t.opened_mono = t.last_fresh_mono = None
                self._save(t)
            else:
                t.due_mono = t.opened_mono = t.last_fresh_mono = None
            self._trades.append(t)

    def trades(self, limit: int = 100) -> list[dict[str, Any]]:
        now = self._clock.wall()
        out = []
        for t in reversed(self._trades[-max(0, int(limit)):]):
            d = t.to_dict()
            live = t.status in ("open", "closing") and t.open_net_ts is not None
            d["open_net_age_s"] = max(0.0, now - t.open_net_ts) if live else None
            if not live:
                d["open_net_quote"] = None
            out.append(d)
        return out

    def close_all(self, reason: str = "closed by owner") -> int:
        n = 0
        for t in self._trades:
            if t.status == "open":
                t.status, t.exit_reason = "closing", reason
                self._save(t)
                n += 1
        return n

    def balance(self) -> dict[str, Any]:
        done = [t for t in self._trades if t.status == "closed" and t.net_quote is not None]
        live = [t for t in self._trades if t.status in ("open", "closing")]
        priced = [t for t in live if t.open_net_quote is not None]
        closed_q = sum(t.net_quote or 0.0 for t in done)
        open_q = sum(t.open_net_quote or 0.0 for t in priced)
        start = self._f("mr_paper_balance_quote", 1000.0)
        in_use = sum(t.qty * t.entry_px for t in live)
        return {"closed_quote": closed_q, "closed_n": len(done), "wins": sum(1 for t in done if (t.net_quote or 0) > 0),
                "open_quote": open_q, "open_n": len(live), "open_priced": len(priced),
                "unknown": sum(1 for t in self._trades if t.status in ("no_data", "abandoned")),
                "in_use_quote": in_use, "total_quote": closed_q + open_q,
                "paper_start_quote": start, "paper_equity_quote": start + closed_q + open_q,
                "paper_free_quote": start + closed_q - in_use}

    def status(self) -> list[dict[str, Any]]:
        now = self._clock.mono()
        out = []
        for asset in self._assets():
            sr = self._lead(asset, now)
            means = self._means(sr, now) if sr else None
            ext = self._extension(sr, now) if sr else None
            out.append({
                "asset": asset, "venue": sr.venue if sr else None,
                "mid": sr.points[-1][1] if sr and sr.points else None,
                "dev_pct": ext[1] * (1 if ext[0] > 0 else -1) if ext else None,
                "means": means, "series_s": (sr.points[-1][0] - sr.points[0][0]) if sr and len(sr.points) > 1 else 0.0,
                "blocked": self._blocked.get(asset, ""),
                "note": "" if sr is None or ext is None else self._why(asset, sr, now),
            })
        return out

    def stats(self) -> dict[str, Any]:
        closed = [t for t in self._trades if t.status == "closed"]
        wins = [t for t in closed if (t.net_quote or 0.0) > 0]
        exits: dict[str, int] = {}
        for t in closed:
            key = t.exit_reason.split(" ")[0] if t.exit_reason else "?"
            exits[key] = exits.get(key, 0) + 1
        return {
            "enabled": self.enabled, "closed": len(closed), "open": sum(1 for t in self._trades if t.status in _ACTIVE),
            "wins": len(wins), "win_rate": len(wins) / len(closed) if closed else None,
            "avg_net_pct": sum(t.net_pct or 0.0 for t in closed) / len(closed) if closed else None,
            "pnl_quote": sum(t.net_quote or 0.0 for t in closed), "fees_quote": sum(t.fees_quote for t in closed),
            "exits": exits, "no_fill": sum(1 for t in self._trades if t.status == "no_fill"),
        }


__all__ = ["MeanReversion", "MrTrade", "clears_costs", "sma", "turned"]
