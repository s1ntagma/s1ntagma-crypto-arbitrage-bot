"""Momentum on BTC / ETH perpetuals (virtual, research only - never sends an order).

Owner (2026-11-09): "BTC and ETH rose ~1 % in 15 min - ride it".  This module measures on live books, with
fees, latency and slippage, whether riding such moves pays.  Fixed rules (settings ``mom_*``, never fitted
to past trades):

* Price series: the perp mid of each coin, sampled once a second on EVERY venue of ``mom_venues``, one
  series per venue (two venues' prices are never mixed into one move).  The signal comes from the first
  configured venue whose series is warm and fresh; a venue silent for ``mom_stale_s`` restarts only its
  own series.
* Entry, ``mom_entry_mode``:
  - ``breakout`` (the original rule): LONG when the move over ``mom_window_s`` >= ``mom_entry_pct`` AND the
    move over ``mom_trend_s`` >= ``mom_trend_pct`` (same direction); SHORT is the mirror.
  - ``pullback``: the same trend filter, but the position is opened only after that window has already
    travelled ``mom_entry_pct`` and then retraced ``mom_pullback_pct``..``mom_pullback_max_pct`` from the
    extreme, and price has turned back by ``mom_pullback_resume_pct``.  The breakout itself is not bought.
  Both modes also require the higher-timeframe EMA (``mom_htf_*``, when enabled) and a background
  volatility floor (``mom_vol_*``, when enabled).  No reading yet → no entry.
* The higher-timeframe filter is an EMA of the mid over ``mom_htf_ema_s`` (default 4 h, the next timeframe
  above the 1 h trend).  A further raw return would flip when one spike enters the window; the EMA weights
  the whole path, so a bounce that has not reclaimed the higher-timeframe trend stays on the wrong side of
  the average and is not traded.  Long only above the EMA, short only below it.
* Background volatility is the mean absolute bucket-to-bucket move over ``mom_vol_lookback_s`` ending
  ``mom_vol_exclude_s`` ago (the entry window itself is not the background).  Below ``mom_vol_min_pct``
  the market is too quiet for the stop, and the entry is skipped.
* Edge-triggered (one entry per setup), one position per coin, ``mom_cooldown_s`` after an exit.  A series
  shorter than 80 % of a window gives no signal (warming up).  The same 80 % rule covers the EMA and the
  volatility window.
* Fill: market on the perp ``basis_latency_ms`` after the signal, on the book of that moment, size
  ``mom_notional_quote`` at 1x, walked within ``basis_max_slippage_pct`` (a partial fill keeps its size).
* Exit (market, on the exit side of the book): hard stop ``mom_stop_pct`` against the entry price; a trailing
  stop ``mom_trail_pct`` from the best price, armed once the position was ``mom_trail_arm_pct`` in profit
  (raised, if needed, so the stop at the moment it arms locks more than the round-trip taker fee); or
  ``mom_max_hold_s``.  No fresh book: no stop
  check; ``mom_stale_s`` without one closes the position as "no data" (outcome unknown, not a result).
* NET = cash of the fills - 2 taker fees - funding paid (+ received) at a settlement while open.
  Positions open at shutdown are "abandoned" (outcome unknown).
"""
from __future__ import annotations

import itertools
import logging
from collections import deque
from dataclasses import asdict, dataclass, field
from typing import Any

from ..models import Side

log = logging.getLogger(__name__)

_ACTIVE = ("pending", "open", "closing")
_KEEP = 1000
_EPS = 1e-12
_SAMPLE_S = 1.0
_ENTRY_MODES = ("breakout", "pullback")
# added on top of the fee-clearing arm so the lock is strictly above the round trip, not equal to it
_ARM_MARGIN_PCT = 0.001


def trail_locked_pct(arm_pct: float, distance_pct: float) -> float:
    """Gross percent still in hand when the trail arms and price is exactly at the stop.

    For a long: best = entry * (1 + arm/100), stop = best * (1 - distance/100).  The percent from
    entry to that stop is what the exit locks before the taker fees.  A wider trail distance lowers
    it; a later arm raises it.
    """
    return ((1.0 + arm_pct / 100.0) * (1.0 - distance_pct / 100.0) - 1.0) * 100.0


def effective_trail_arm_pct(arm_pct: float, distance_pct: float, taker_fee: float) -> float:
    """Arm level that locks more than the round-trip taker fee (``taker_fee`` is a fraction).

    The configured arm is kept when it already clears ``2 * taker_fee``.  Otherwise the arm is moved
    up so that, the instant the trail starts, the stop sits further from entry than the two fees.
    Fee rates are not chosen here: the caller passes the pair's own taker fee.
    """
    dist = min(max(float(distance_pct), 0.0), 90.0)
    arm = max(float(arm_pct), 0.0)
    fee_pct = max(0.0, float(taker_fee)) * 2.0 * 100.0
    if trail_locked_pct(arm, dist) > fee_pct:
        return arm
    keep = 1.0 - dist / 100.0
    # (1 + arm/100) * keep - 1 = fee_pct/100  →  the arm that locks exactly the fee
    min_arm = ((1.0 + fee_pct / 100.0) / keep - 1.0) * 100.0
    return min_arm + _ARM_MARGIN_PCT


def ema_value(points, span_s: float, sample_s: float = _SAMPLE_S) -> float | None:
    """EMA of the sampled mids.  None until the series covers 80 % of ``span_s`` (still warming up)."""
    if span_s <= 0 or sample_s <= 0:
        return None
    need = max(2, int(0.8 * span_s / sample_s))
    if len(points) < need:
        return None
    alpha = 2.0 / (span_s / sample_s + 1.0)
    it = iter(points)
    try:
        ema = float(next(it)[1])
    except StopIteration:
        return None
    for _, px in it:
        ema = alpha * float(px) + (1.0 - alpha) * ema
    return ema


def background_vol_pct(points, now: float, lookback_s: float, exclude_s: float, bucket_s: float) -> float | None:
    """Mean absolute percent change between consecutive buckets on ``[now - exclude - lookback, now - exclude]``.

    The excluded tail is the entry window, so the move being judged does not count as its own proof of
    volatility.  None when that background is not at least 80 % covered.
    """
    if lookback_s <= 0 or bucket_s <= 0:
        return None
    end = now - max(0.0, exclude_s)
    start = end - lookback_s
    window = [(t, px) for t, px in points if start <= t <= end]
    if len(window) < 2 or window[-1][0] - window[0][0] < 0.8 * lookback_s:
        return None
    closes: list[float] = []
    current: int | None = None
    last_px = 0.0
    for t, px in window:
        bucket = int((t - start) / bucket_s)
        if current is None:
            current = bucket
            last_px = px
            continue
        if bucket != current:
            closes.append(last_px)
            current = bucket
        last_px = px
    closes.append(last_px)
    if len(closes) < 2:
        return None
    total = 0.0
    n = 0
    for left, right in zip(closes, closes[1:]):
        if left <= 0:
            continue
        total += abs(right / left - 1.0) * 100.0
        n += 1
    if n < 1:
        return None
    return total / n


def pullback_ready(points, now: float, window_s: float, direction: int, entry_pct: float,
                   pullback_pct: float, pullback_max_pct: float, resume_pct: float) -> bool:
    """True when ``window_s`` holds an impulse of ``entry_pct`` that has retraced and turned back.

    The extreme and the retrace are both inside the window (stateless: a restart cannot invent a
    pullback that is not in the prices).  A new extreme clears the retrace, so the breakout itself
    is never the entry.  A retrace deeper than ``pullback_max_pct`` cancels the setup.
    """
    if window_s <= 0 or not points:
        return False
    start = now - window_s
    seq = [(t, px) for t, px in points if t >= start]
    if len(seq) < 2 or now - seq[0][0] < 0.8 * window_s or seq[0][1] <= 0:
        return False
    start_px = seq[0][1]
    d = 1 if direction >= 0 else -1
    ext_i = 0
    ext_px = seq[0][1]
    for i, (_, px) in enumerate(seq):
        if (px - ext_px) * d > 0:
            ext_i = i
            ext_px = px
    if ext_i == 0 or ext_px <= 0:
        return False
    impulse = (ext_px / start_px - 1.0) * 100.0 * d
    if impulse < entry_pct:
        return False
    adverse = ext_px
    for _, px in seq[ext_i:]:
        if (px - adverse) * d < 0:
            adverse = px
    if adverse <= 0:
        return False
    retrace = (ext_px - adverse) / ext_px * 100.0 * d
    current = seq[-1][1]
    if d > 0:
        bounce = (current - adverse) / adverse * 100.0 if adverse else 0.0
    else:
        bounce = (adverse - current) / adverse * 100.0 if adverse else 0.0
    return pullback_pct <= retrace <= pullback_max_pct and bounce >= resume_pct


@dataclass
class MomTrade:
    id: str
    asset: str
    venue: str
    direction: int  # +1 long, -1 short
    signal_ts: float
    move_window_pct: float
    move_trend_pct: float
    target_qty: float
    entry_mode: str = ""
    htf_sep_pct: float | None = None  # price vs the higher-timeframe EMA, percent; None when the filter is off
    vol_pct: float | None = None  # background volatility at the signal; None when the filter is off
    status: str = "pending"  # pending | open | closing | closed | no_fill | no_data | abandoned
    opened_ts: float | None = None
    closed_ts: float | None = None
    qty: float = 0.0  # still open
    entry_qty: float = 0.0  # filled at the entry
    entry_px: float = 0.0
    exit_px: float = 0.0
    best_px: float = 0.0
    cash_quote: float = 0.0
    fees_quote: float = 0.0
    funding_quote: float = 0.0
    funding_applied: float | None = None
    partial: bool = False
    exit_reason: str = ""
    net_quote: float | None = None
    net_pct: float | None = None
    open_net_quote: float | None = None  # result if closed now (exit side of the book, exit fee included)
    open_net_ts: float | None = None
    resumed: bool = False  # the bot was restarted while this position was open (it was unwatched meanwhile)
    demo: dict = field(default_factory=dict)  # the same position on the Bybit DEMO account (demo_exec.py)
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
        self.points: deque = deque(maxlen=maxlen)  # (mono, mid)
        self.last_fresh_mono: float | None = None
        self.armed = {1: False, -1: False}  # condition state per direction (edge trigger)
        self.cooldown_until = float("-inf")

    def move(self, now: float, window: float) -> float | None:
        if not self.points:
            return None
        start = now - window
        old = next((pt for pt in self.points if pt[0] >= start), None)
        if old is None or now - old[0] < 0.8 * window or old[1] <= 0:
            return None  # warming up
        return (self.points[-1][1] / old[1] - 1.0) * 100.0


class Momentum:
    def __init__(self, scanner: Any, settings: Any, clock: Any, db: Any | None = None) -> None:
        self.sc = scanner
        self._s = settings
        self._clock = clock
        self._db = db
        self._trades: list[MomTrade] = []
        self._ids = itertools.count(1)
        self._series: dict[tuple[str, str], _Series] = {}  # (asset, venue)
        self._cooldown: dict[str, float] = {}  # asset -> mono time until which no new entry
        self.paused = False  # owner's button: no new entries until resumed
        self._load()

    def _f(self, name: str, default: float) -> float:
        try:
            return float(getattr(self._s, name, default))
        except (TypeError, ValueError):
            return default

    @property
    def enabled(self) -> bool:
        return bool(getattr(self._s, "mom_enabled", False))

    def _assets(self) -> list[str]:
        return [str(a).upper() for a in (getattr(self._s, "mom_assets", None) or ["BTC", "ETH"])]

    def _venues(self) -> list[str]:
        return [str(v).lower() for v in (getattr(self._s, "mom_venues", None) or [])]

    def _flag(self, name: str, default: bool = False) -> bool:
        return bool(getattr(self._s, name, default))

    def _entry_mode(self) -> str:
        mode = str(getattr(self._s, "mom_entry_mode", "breakout") or "breakout").strip().lower()
        return mode if mode in _ENTRY_MODES else "breakout"

    def _htf_enabled(self) -> bool:
        return self._flag("mom_htf_enabled", True)

    def _vol_enabled(self) -> bool:
        return self._flag("mom_vol_enabled", True)

    # ------------------------------------------------------------------ data
    def _book(self, venue: str, asset: str, now: float) -> tuple[Any, Any] | tuple[None, None]:
        p = self.sc._pairs.get((venue, asset))
        if p is None:
            return None, None
        b = self.sc._leg_book(p, "perp", now)
        return (p, b) if b is not None and b.mid else (None, None)

    def _maxlen(self) -> int:
        span = max(self._f("mom_trend_s", 3600.0), self._f("mom_window_s", 900.0))
        if self._htf_enabled():
            span = max(span, self._f("mom_htf_ema_s", 14400.0))
        if self._vol_enabled():
            span = max(span, self._f("mom_vol_lookback_s", 3600.0) + self._f("mom_vol_exclude_s", 900.0))
        return int(span / _SAMPLE_S) + 120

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
        """One series per venue, sampled in parallel and never mixed: a venue that goes silent keeps its
        own gap and does not cost the others their history."""
        stale_s = self._f("mom_stale_s", 60.0)
        for v in self._venues():
            _, b = self._book(v, asset, now)
            if b is None:
                sr = self._series.get((asset, v))
                if sr is not None and sr.points and sr.last_fresh_mono is not None \
                        and now - sr.last_fresh_mono > stale_s:
                    sr.points.clear()  # a gap this long: the series starts again when the venue is back
                    sr.armed = {1: False, -1: False}
                continue
            sr = self._series_of(asset, v)
            sr.last_fresh_mono = now
            if not sr.points or now - sr.points[-1][0] >= _SAMPLE_S:
                sr.points.append((now, b.mid))

    def _fresh_now(self, sr: _Series, now: float) -> bool:
        return bool(sr.points) and sr.last_fresh_mono is not None and now - sr.last_fresh_mono <= 2.0 * _SAMPLE_S

    def _htf_sep(self, sr: _Series) -> float | None:
        if not self._htf_enabled():
            return None
        ema = ema_value(sr.points, self._f("mom_htf_ema_s", 14400.0))
        if ema is None or ema <= 0 or not sr.points:
            return None
        return (sr.points[-1][1] / ema - 1.0) * 100.0

    def _vol(self, sr: _Series, now: float) -> float | None:
        if not self._vol_enabled():
            return None
        return background_vol_pct(
            sr.points, now, self._f("mom_vol_lookback_s", 3600.0), self._f("mom_vol_exclude_s", 900.0),
            self._f("mom_vol_bucket_s", 60.0))

    def _htf_allows(self, sr: _Series, direction: int) -> bool:
        if not self._htf_enabled():
            return True
        sep = self._htf_sep(sr)
        if sep is None:
            return False
        signed = sep * direction
        # min separation 0 still requires price strictly on the trend side of the EMA
        return signed > 0.0 and signed >= self._f("mom_htf_min_sep_pct", 0.0)

    def _vol_allows(self, sr: _Series, now: float) -> bool:
        if not self._vol_enabled():
            return True
        vol = self._vol(sr, now)
        if vol is None:
            return False
        return vol + 1e-12 >= self._f("mom_vol_min_pct", 0.04)

    def _windows_ready(self, sr: _Series, now: float) -> bool:
        return sr.move(now, self._f("mom_trend_s", 3600.0)) is not None \
            and sr.move(now, self._f("mom_window_s", 900.0)) is not None

    def _filters_ready(self, sr: _Series, now: float) -> bool:
        if self._htf_enabled() and self._htf_sep(sr) is None:
            return False
        if self._vol_enabled() and self._vol(sr, now) is None:
            return False
        return True

    def _can_signal(self, sr: _Series, now: float) -> bool:
        return self._fresh_now(sr, now) and self._windows_ready(sr, now) and self._filters_ready(sr, now)

    def _lead(self, asset: str, now: float) -> _Series | None:
        """The first configured venue whose series is warm (windows and the enabled filters) and fresh."""
        for v in self._venues():
            sr = self._series.get((asset, v))
            if sr is not None and self._can_signal(sr, now):
                return sr
        return None

    def _price_ok(self, sr: _Series, now: float, direction: int, window_move: float) -> bool:
        if self._entry_mode() == "pullback":
            return pullback_ready(
                sr.points, now, self._f("mom_window_s", 900.0), direction, self._f("mom_entry_pct", 0.6),
                self._f("mom_pullback_pct", 0.30), self._f("mom_pullback_max_pct", 0.80),
                self._f("mom_pullback_resume_pct", 0.15))
        return window_move * direction >= self._f("mom_entry_pct", 0.6)

    def _trend_ok(self, trend_move: float, direction: int) -> bool:
        return trend_move * direction >= self._f("mom_trend_pct", 0.3)

    def _entry_cond(self, sr: _Series, now: float, direction: int, window_move: float, trend_move: float) -> bool:
        return self._trend_ok(trend_move, direction) and self._price_ok(sr, now, direction, window_move) \
            and self._htf_allows(sr, direction) and self._vol_allows(sr, now)

    # ------------------------------------------------------------------ main loop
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

    def _signal(self, asset: str, now: float) -> None:
        lead = self._lead(asset, now)
        for v in self._venues():  # every warm venue keeps its own edge state (no re-fire after a switch)
            sr = self._series.get((asset, v))
            if sr is None or not self._fresh_now(sr, now):
                continue
            w = sr.move(now, self._f("mom_window_s", 900.0))
            tr = sr.move(now, self._f("mom_trend_s", 3600.0))
            if w is None or tr is None:
                continue
            for d in (1, -1):
                cond = self._entry_cond(sr, now, d, w, tr)
                fired = cond and not sr.armed[d]
                sr.armed[d] = cond
                if not fired or sr is not lead or self.paused:
                    continue
                if now < self._cooldown.get(asset, float("-inf")) or \
                        any(t.asset == asset and t.status in _ACTIVE for t in self._trades):
                    continue
                self._enter(asset, sr, d, w, tr, now)

    def _enter(self, asset: str, sr: _Series, d: int, w: float, tr: float, now: float) -> None:
        mid = sr.points[-1][1]
        t = MomTrade(id=f"mom-{asset}-{sr.venue}-{int(self._clock.wall() * 1000)}-{next(self._ids)}",
                     asset=asset, venue=sr.venue, direction=d, signal_ts=self._clock.wall(),
                     move_window_pct=w, move_trend_pct=tr, target_qty=self._f("mom_notional_quote", 1000.0) / mid,
                     entry_mode=self._entry_mode(), htf_sep_pct=self._htf_sep(sr), vol_pct=self._vol(sr, now))
        t.due_mono = now + self._f("basis_latency_ms", 300.0) / 1000.0
        self._trades.append(t)
        del self._trades[:-_KEEP]
        self._save(t)
        log.info("momentum %s %s on %s (%s): %+.2f%% / %gs, trend %+.2f%%", "LONG" if d > 0 else "SHORT",
                 asset, sr.venue, t.entry_mode, w, self._f("mom_window_s", 900.0), tr)

    def _why_not(self, asset: str, sr: _Series, now: float, w: float, tr: float) -> str:
        """Why this coin was not opened.  Price rule first, then the filter that blocked a valid setup."""
        entry, trend = self._f("mom_entry_pct", 0.6), self._f("mom_trend_pct", 0.3)
        for d in (1, -1):
            if not (self._trend_ok(tr, d) and self._price_ok(sr, now, d, w)):
                continue
            if self._vol_enabled():
                vol = self._vol(sr, now)
                floor = self._f("mom_vol_min_pct", 0.04)
                if vol is None:
                    return f"{asset}: background volatility is still warming up"
                if vol < floor:
                    return f"{asset}: volatility {vol:.3f}% below {floor:g}%"
            if self._htf_enabled() and not self._htf_allows(sr, d):
                sep = self._htf_sep(sr)
                if sep is None:
                    return f"{asset}: higher-timeframe EMA is still warming up"
                side = "long" if d > 0 else "short"
                return f"{asset}: higher-timeframe EMA is {sep:+.2f}% from the price, {side} is against it"
        if self._entry_mode() == "pullback":
            return (f"{asset}: 15 m {w:+.2f}% / 1 h {tr:+.2f}%, pullback mode needs a retrace of "
                    f"{self._f('mom_pullback_pct', 0.3):g}–{self._f('mom_pullback_max_pct', 0.8):g}% "
                    f"and a turn of {self._f('mom_pullback_resume_pct', 0.15):g}%")
        return f"{asset}: 15 m {w:+.2f}% / 1 h {tr:+.2f}%, needs {entry:g}% and {trend:g}% the same way"

    def open_now(self) -> dict[str, Any]:
        """Owner's button: lift the pause and enter a coin that meets the entry rule right now (only the
        "already fired" state and the cooldown are skipped).  The higher-timeframe filter, the volatility
        floor and the pullback geometry are not skipped.  Otherwise the reason is reported."""
        self.paused = False
        if not self.enabled:
            return {"opened": 0, "reason": "the strategy is switched off in the settings (mom_enabled)"}
        now = self._clock.mono()
        opened, notes = 0, []
        for asset in self._assets():
            self._sample(asset, now)
            if any(t.asset == asset and t.status in _ACTIVE for t in self._trades):
                notes.append(f"{asset}: a position is already open")
                continue
            sr = self._lead(asset, now)
            if sr is None:
                waiting = ["the entry window", "the trend"]
                if self._htf_enabled():
                    waiting.append("the higher-timeframe EMA")
                if self._vol_enabled():
                    waiting.append("background volatility")
                notes.append(f"{asset}: still collecting prices ({', '.join(waiting)})")
                continue
            w = sr.move(now, self._f("mom_window_s", 900.0))
            tr = sr.move(now, self._f("mom_trend_s", 3600.0))
            d = next((d for d in (1, -1) if w is not None and tr is not None and self._entry_cond(sr, now, d, w, tr)), 0)
            if d and w is not None and tr is not None:
                self._enter(asset, sr, d, w, tr, now)
                opened += 1
                notes.append(f"{asset}: {'long' if d > 0 else 'short'} opened")
            else:
                notes.append(self._why_not(asset, sr, now, w or 0.0, tr or 0.0))
        return {"opened": opened, "reason": "; ".join(notes) or "no coins configured"}

    def _fill(self, t: MomTrade, side: Side, qty: float, now: float) -> tuple[float, float, Any]:
        p = self.sc._pairs.get((t.venue, t.asset))
        if p is None:
            return 0.0, 0.0, None
        q, px = self.sc._fill(p, "perp", side, qty, now)
        if q > 0:
            notional = q * px
            t.cash_quote += notional if side == Side.SELL else -notional
            t.fees_quote += notional * p.taker["perp"]
        return q, px, p

    def _manage(self, t: MomTrade, now: float) -> None:
        if t.status == "pending":
            if now < (t.due_mono or 0.0):
                return
            q, px, _ = self._fill(t, Side.BUY if t.direction > 0 else Side.SELL, t.target_qty, now)
            if q <= _EPS:
                t.status, t.exit_reason = "no_fill", "no fresh book or no depth within the slippage cap"
                self._close(t)
                return
            t.qty, t.entry_qty, t.entry_px, t.best_px = q, q, px, px
            t.partial = q < t.target_qty * (1.0 - 1e-9)
            t.status, t.opened_ts, t.opened_mono, t.last_fresh_mono = "open", self._clock.wall(), now, now
            if self.paused:  # the owner closed everything while this entry was filling
                t.status, t.exit_reason = "closing", "closed by owner"
            self._save(t)
            return
        p = self.sc._pairs.get((t.venue, t.asset))
        b = self.sc._leg_book(p, "perp", now) if p is not None else None
        if b is None or not b.bids or not b.asks:
            if now - (t.last_fresh_mono or now) > self._f("mom_stale_s", 60.0):
                t.status, t.exit_reason = "no_data", f"no fresh price for {self._f('mom_stale_s', 60.0):g} s: outcome unknown"
                self._close(t)
            return
        t.last_fresh_mono = now
        self._funding(t, p)
        if t.status == "closing":
            self._exit(t, now)
            return
        px = b.bids[0].price if t.direction > 0 else b.asks[0].price  # what the position would sell at
        out = t.qty * px
        t.open_net_quote = t.cash_quote + (out if t.direction > 0 else -out) - t.fees_quote \
            - out * p.taker["perp"] + t.funding_quote
        t.open_net_ts = self._clock.wall()
        t.best_px = max(t.best_px, px) if t.direction > 0 else min(t.best_px, px)
        dist = self._f("mom_trail_pct", 0.5)
        configured_arm = self._f("mom_trail_arm_pct", 1.0)
        arm = effective_trail_arm_pct(configured_arm, dist, p.taker["perp"])
        stop = t.entry_px * (1.0 - t.direction * self._f("mom_stop_pct", 0.5) / 100.0)
        trail = t.best_px * (1.0 - t.direction * dist / 100.0)
        favor = (t.best_px / t.entry_px - 1.0) * 100.0 * t.direction if t.entry_px else 0.0
        reason = ""
        if (px - stop) * t.direction <= 0:
            reason = f"stop {self._f('mom_stop_pct', 0.5):g}% hit"
        elif (px - trail) * t.direction <= 0 and favor >= arm:
            # armed only once the locked stop clears the round-trip taker fee (see effective_trail_arm_pct)
            if arm > configured_arm + 0.01:
                reason = f"trailing stop {dist:g}% from the best price (armed at {arm:.2f}% to clear fees)"
            else:
                reason = f"trailing stop {dist:g}% from the best price"
        elif now - (t.opened_mono or now) >= self._f("mom_max_hold_s", 3600.0):
            reason = "max hold"
        if reason:
            t.status, t.exit_reason = "closing", reason
            self._exit(t, now)

    def _exit(self, t: MomTrade, now: float) -> None:
        q, px, _ = self._fill(t, Side.SELL if t.direction > 0 else Side.BUY, t.qty, now)
        if q > 0:
            t.exit_px = px  # the last exit fill's VWAP
            t.qty = max(0.0, t.qty - q)
        if t.qty <= _EPS:
            t.status = "closed"
            self._close(t)
        else:
            t.partial = True
            self._save(t)  # the rest sells on the next tick

    def _funding(self, t: MomTrade, p: Any) -> None:
        ts = p.funding_next_ts
        if not ts or p.funding_rate is None or t.opened_ts is None or t.funding_applied == ts:
            return
        if t.opened_ts < ts <= self._clock.wall():
            b = p.books.get("perp")
            px = b.mid if b is not None and b.mid else t.entry_px
            t.funding_quote += -t.direction * p.funding_rate * t.qty * px  # a long pays a positive rate
            t.funding_applied = ts

    def _close(self, t: MomTrade) -> None:
        t.closed_ts = self._clock.wall()
        t.due_mono = None
        if t.status == "closed":
            t.net_quote = t.cash_quote - t.fees_quote + t.funding_quote
            notional = t.entry_px * t.entry_qty
            t.net_pct = t.net_quote / notional * 100.0 if notional > 0 else None
        self._save(t)
        if t.status in ("closed", "no_data"):
            self._cooldown[t.asset] = self._clock.mono() + self._f("mom_cooldown_s", 900.0)

    # ------------------------------------------------------------------ persistence
    def _save(self, t: MomTrade) -> None:
        fn = getattr(self._db, "save_momentum_trade", None) if self._db is not None else None
        if fn is None:
            return
        try:
            fn(t.to_dict())
        except Exception:  # noqa: BLE001
            log.exception("momentum trade %s not saved", t.id)

    def _load(self) -> None:
        fn = getattr(self._db, "list_momentum_trades", None) if self._db is not None else None
        if fn is None:
            return
        try:
            rows = fn(_KEEP)
        except Exception:  # noqa: BLE001
            log.exception("momentum trades not loaded")
            return
        known = set(MomTrade.__dataclass_fields__)
        for r in reversed(rows):
            try:
                t = MomTrade(**{k: v for k, v in r.items() if k in known})
            except TypeError:
                continue
            if t.status in ("open", "closing") and t.opened_ts is not None and t.qty > _EPS:
                # the position is still there (the stop is the bot's own, so nothing closed it while the bot
                # was down): it is managed again from the first fresh book, at whatever the price is now
                now = self._clock.mono()
                t.status, t.resumed, t.exit_reason = "open", True, ""
                t.opened_mono = now - max(0.0, self._clock.wall() - t.opened_ts)
                t.last_fresh_mono, t.due_mono = now, None
                self._save(t)
            elif t.status in _ACTIVE:  # an entry that never filled
                t.status, t.closed_ts, t.exit_reason = "abandoned", self._clock.wall(), "process restarted: outcome unknown"
                t.due_mono = t.opened_mono = t.last_fresh_mono = None
                self._save(t)
            else:
                t.due_mono = t.opened_mono = t.last_fresh_mono = None
            self._trades.append(t)

    # ------------------------------------------------------------------ queries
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
        """Owner's button: every open position sells by market on its next fresh book."""
        n = 0
        for t in self._trades:
            if t.status == "open":
                t.status, t.exit_reason = "closing", reason
                self._save(t)
                n += 1
        return n

    def balance(self) -> dict[str, Any]:
        """Plus or minus of the strategy in one number: finished trades + open positions if closed now."""
        done = [t for t in self._trades if t.status == "closed" and t.net_quote is not None]
        live = [t for t in self._trades if t.status in ("open", "closing")]
        priced = [t for t in live if t.open_net_quote is not None]
        closed_q, open_q = sum(t.net_quote for t in done), sum(t.open_net_quote for t in priced)
        return {"closed_quote": closed_q, "closed_n": len(done), "wins": sum(1 for t in done if t.net_quote > 0),
                "open_quote": open_q, "open_n": len(live), "open_priced": len(priced),
                "unknown": sum(1 for t in self._trades if t.status in ("no_data", "abandoned")),
                "in_use_quote": sum(t.qty * t.entry_px for t in live), "total_quote": closed_q + open_q}

    def status(self) -> list[dict[str, Any]]:
        now = self._clock.mono()
        out = []
        for asset in self._assets():
            all_sr = [sr for (a, _), sr in self._series.items() if a == asset and sr.points]
            warm = [sr for sr in all_sr if sr.move(now, self._f("mom_trend_s", 3600.0)) is not None
                    and self._filters_ready(sr, now)]
            # shown: the venue that would give the signal, else the one with the longest history
            sr = self._lead(asset, now) or max(all_sr, key=lambda x: x.points[-1][0] - x.points[0][0], default=None)
            out.append({
                "asset": asset, "venue": sr.venue if sr else None,
                "mid": sr.points[-1][1] if sr else None,
                "move_window_pct": sr.move(now, self._f("mom_window_s", 900.0)) if sr else None,
                "move_trend_pct": sr.move(now, self._f("mom_trend_s", 3600.0)) if sr else None,
                "series_s": (sr.points[-1][0] - sr.points[0][0]) if sr and len(sr.points) > 1 else 0.0,
                "venues": len(all_sr), "warm_venues": len(warm),
                "cooldown_s": max(0.0, self._cooldown.get(asset, float("-inf")) - now),
                "entry_mode": self._entry_mode(),
                "htf_enabled": self._htf_enabled(),
                "htf_sep_pct": self._htf_sep(sr) if sr else None,
                "vol_enabled": self._vol_enabled(),
                "vol_pct": self._vol(sr, now) if sr else None,
            })
        return out

    def stats(self) -> dict[str, Any]:
        closed = [t for t in self._trades if t.status == "closed"]
        wins = [t for t in closed if (t.net_quote or 0.0) > 0]
        peak = cum = dd = 0.0
        for t in sorted(closed, key=lambda x: x.closed_ts or 0.0):
            cum += t.net_quote or 0.0
            peak = max(peak, cum)
            dd = max(dd, peak - cum)
        exits: dict[str, int] = {}
        for t in closed:
            key = t.exit_reason.split(" ")[0] if t.exit_reason else "?"
            exits[key] = exits.get(key, 0) + 1

        def side(d: int) -> dict[str, Any]:
            rows = [t for t in closed if t.direction == d]
            return {"closed": len(rows), "wins": sum(1 for t in rows if (t.net_quote or 0) > 0),
                    "pnl_quote": sum(t.net_quote or 0.0 for t in rows)}

        return {
            "enabled": self.enabled, "closed": len(closed), "open": sum(1 for t in self._trades if t.status in _ACTIVE),
            "wins": len(wins), "win_rate": len(wins) / len(closed) if closed else None,
            "avg_net_pct": sum(t.net_pct or 0.0 for t in closed) / len(closed) if closed else None,
            "pnl_quote": sum(t.net_quote or 0.0 for t in closed), "fees_quote": sum(t.fees_quote for t in closed),
            "max_drawdown_quote": dd, "long": side(1), "short": side(-1), "exits": exits,
            "no_data": sum(1 for t in self._trades if t.status == "no_data"),
            "no_data_cost_quote": sum(t.fees_quote for t in self._trades if t.status == "no_data"),
            "no_fill": sum(1 for t in self._trades if t.status == "no_fill"),
            "abandoned": sum(1 for t in self._trades if t.status == "abandoned"),
            "entry_mode": self._entry_mode(),
        }


__all__ = ["Momentum", "MomTrade", "trail_locked_pct", "effective_trail_arm_pct", "ema_value",
           "background_vol_pct", "pullback_ready"]
