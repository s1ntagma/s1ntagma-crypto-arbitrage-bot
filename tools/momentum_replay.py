"""Replay Momentum on public 1-minute klines. No network orders, no accounts.

The decision path is ``latbot.basis.momentum`` (signal, stop, trail, fill, fees).
Each 1-minute close is held for 60 one-second samples, which is the series the
strategy would have stored if the mid had printed that close once a second.
Stops also see the bar's open, high and low, in an order fixed by the bar's
direction, and a wick that runs through a stop is filled at the stop: a
one-second bot would have exited on the way through, not at the far end of the
wick. High and low are not written into the signal series (that would be a
lookahead). Funding is not applied: the klines have no settlement rate.

Fees and the slippage cap are the bot's own: Binance USD-M perp taker from
``basis.runner.VENUES`` and ``basis_max_slippage_pct``. The book is the same
shape as ``tests/test_momentum.py`` (1 bp half-spread, size past the notional),
so the cap does not bind and the fill is the touch.

The pre-change trail (arm 0.4 %, distance 0.4 %) is replayed with the fee floor
turned off. The current code would raise that arm, which is the new behaviour,
not the old one.
"""
from __future__ import annotations

import argparse
import csv
import io
import json
import logging
import sys
import zipfile
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.request import urlopen

from latbot.basis.momentum import Momentum, _Series
from latbot.basis.runner import VENUES
from latbot.basis.scanner import BasisScanner
from latbot.clock import SimClock
from latbot.config import Settings
from latbot.models import BookLevel, OrderBook, Timestamps

log = logging.getLogger(__name__)

VENUE = "binance"
# tests/test_momentum.py: SPREAD = 0.01 around a mid of 100 -> 1 bp half-spread
HALF_SPREAD = 0.01 / 100.0
BOOK_SIZE = 1e6
BAR_S = 60
KLINE_URL = "https://data.binance.vision/data/futures/um/monthly/klines/{sym}/1m/{sym}-1m-{month}.zip"

# Explicit copies of the settings the study compares. "new" / "pullback" are the
# defaults shipped with the higher-timeframe / volatility / trail change.
_SHARED: dict[str, Any] = dict(
    paper_mode=True, live_mode=False, mom_enabled=True, mom_venues=[VENUE],
    mom_notional_quote=1000.0, mom_window_s=900.0, mom_entry_pct=0.6,
    mom_trend_s=3600.0, mom_trend_pct=0.3, mom_stop_pct=0.5, mom_max_hold_s=3600.0,
    mom_cooldown_s=900.0, mom_stale_s=60.0, basis_latency_ms=300.0,
    basis_max_slippage_pct=0.3, carry_enabled=False, xfund_enabled=False,
)
NEW: dict[str, Any] = dict(
    _SHARED,
    mom_entry_mode="breakout",
    mom_htf_enabled=True, mom_htf_ema_s=14400.0, mom_htf_min_sep_pct=0.0,
    mom_vol_enabled=True, mom_vol_lookback_s=3600.0, mom_vol_exclude_s=900.0,
    mom_vol_bucket_s=60.0, mom_vol_min_pct=0.04,
    mom_trail_arm_pct=1.0, mom_trail_pct=0.5,
    mom_pullback_pct=0.30, mom_pullback_max_pct=0.80, mom_pullback_resume_pct=0.15,
)
PRESETS: dict[str, dict[str, Any]] = {
    "baseline": dict(
        NEW, mom_entry_mode="breakout", mom_htf_enabled=False, mom_vol_enabled=False,
        mom_trail_pct=0.4, mom_trail_arm_pct=0.4, fee_floor=False,
    ),
    "new": dict(NEW, fee_floor=True),
    "pullback": dict(NEW, mom_entry_mode="pullback", fee_floor=True),
}


@dataclass(frozen=True)
class Bar:
    open_time: int  # unix seconds, start of the minute
    open: float
    high: float
    low: float
    close: float


class Ring:
    """Append-only series with O(1) indexing. Same contents a maxlen deque would keep."""

    def __init__(self, maxlen: int) -> None:
        self.maxlen = maxlen
        self.data: list[tuple[float, float]] = []
        self.start = 0

    def append(self, item: tuple[float, float]) -> None:
        self.data.append(item)
        overflow = len(self.data) - self.start - self.maxlen
        if overflow > 0:
            self.start += overflow
        if self.start > self.maxlen:
            self.data = self.data[self.start:]
            self.start = 0

    def __len__(self) -> int:
        return len(self.data) - self.start

    def __bool__(self) -> bool:
        return len(self) > 0

    def __getitem__(self, i: int) -> tuple[float, float]:
        n = len(self)
        if i < 0:
            i += n
        if i < 0 or i >= n:
            raise IndexError(i)
        return self.data[self.start + i]

    def __iter__(self):
        data = self.data
        for i in range(self.start, len(data)):
            yield data[i]


def series_move(points: Any, now: float, window: float) -> float | None:
    """``_Series.move`` without scanning from the left. Same result when stamps are ~1 s apart."""
    n = len(points)
    if n == 0 or window <= 0:
        return None
    start = now - window
    last = points[-1]
    if last[0] < start or last[1] <= 0:
        return None
    first = points[0]
    if now - first[0] < 0.8 * window and first[0] >= start:
        return None  # the whole series is shorter than 80 % of the window
    if first[0] >= start:
        old = first
    else:
        span = last[0] - first[0]
        step = span / (n - 1) if n > 1 and span > 0 else 1.0
        idx = int((start - first[0]) / step)
        if idx < 0:
            idx = 0
        elif idx >= n:
            idx = n - 1
        while idx > 0 and points[idx - 1][0] >= start:
            idx -= 1
        while idx < n and points[idx][0] < start:
            idx += 1
        if idx >= n:
            return None
        old = points[idx]
    if old[0] < start or now - old[0] < 0.8 * window or old[1] <= 0:
        return None
    return (last[1] / old[1] - 1.0) * 100.0


def _patched_move(self: _Series, now: float, window: float) -> float | None:
    return series_move(self.points, now, window)


_ema_cache: dict[tuple, float | None] = {}


def _fast_ema(points: Any, span_s: float, sample_s: float = 1.0) -> float | None:
    """The strategy EMA, walked on the ring's buffer instead of a Python iterator.

    One signal evaluates the EMA several times on the same series. The cache keeps that
    from repeating the walk. The key includes the newest stamp: once the ring is full its
    length no longer changes, and a length-only key would freeze the 4 h average.
    """
    if span_s <= 0 or sample_s <= 0:
        return None
    need = max(2, int(0.8 * span_s / sample_s))
    n = len(points)
    if n < need:
        return None
    if isinstance(points, Ring):
        stamp = points.data[-1][0] if points.data else 0.0
        origin = points.start
    else:
        stamp = points[-1][0]
        origin = 0
    key = (id(points), n, float(span_s), origin, stamp)
    if key in _ema_cache:
        return _ema_cache[key]
    alpha = 2.0 / (span_s / sample_s + 1.0)
    one = 1.0 - alpha
    if isinstance(points, Ring):
        data = points.data
        i = points.start
        end = len(data)
        ema = float(data[i][1])
        i += 1
        while i < end:
            ema = alpha * float(data[i][1]) + one * ema
            i += 1
    else:
        it = iter(points)
        try:
            ema = float(next(it)[1])
        except StopIteration:
            return None
        for _, px in it:
            ema = alpha * float(px) + one * ema
    _ema_cache.clear()
    _ema_cache[key] = ema
    return ema


def _months(start: datetime, end: datetime) -> list[str]:
    """Months that overlap ``[start, end)``. An end on the 1st does not pull that month."""
    months = []
    y, m = start.year, start.month
    while True:
        month_start = datetime(y, m, 1, tzinfo=timezone.utc)
        if month_start >= end:
            break
        months.append(f"{y:04d}-{m:02d}")
        m += 1
        if m == 13:
            y, m = y + 1, 1
    return months


def _parse_time(raw: str) -> int:
    t = int(float(raw))
    if t > 10**14:  # microseconds
        return t // 1_000_000
    if t > 10**11:  # milliseconds
        return t // 1_000
    return t


def load_klines(symbol: str, start: datetime, end: datetime, cache: Path) -> list[Bar]:
    """Monthly USD-M 1-minute klines from data.binance.vision, cached as the zip."""
    start_s = int(start.timestamp())
    end_s = int(end.timestamp())
    out: list[Bar] = []
    cache.mkdir(parents=True, exist_ok=True)
    for month in _months(start, end):
        name = f"{symbol}-1m-{month}.zip"
        path = cache / name
        if not path.is_file() or path.stat().st_size == 0:
            url = KLINE_URL.format(sym=symbol, month=month)
            log.info("download %s", url)
            with urlopen(url, timeout=120) as resp:  # noqa: S310 - public market data, no credentials
                path.write_bytes(resp.read())
        with zipfile.ZipFile(path) as zf:
            raw = zf.read(zf.namelist()[0]).decode("utf-8")
        rows = csv.reader(io.StringIO(raw))
        for row in rows:
            if not row or not row[0][:1].isdigit():
                continue
            ts = _parse_time(row[0])
            if ts < start_s or ts >= end_s:
                continue
            out.append(Bar(ts, float(row[1]), float(row[2]), float(row[3]), float(row[4])))
    out.sort(key=lambda b: b.open_time)
    return out


def _book(mid: float, mono: float) -> OrderBook:
    bid = mid * (1.0 - HALF_SPREAD)
    ask = mid * (1.0 + HALF_SPREAD)
    ts = Timestamps(recv_ts=mono, recv_mono=mono)
    return OrderBook(exchange=f"{VENUE}.perp", symbol="", bids=[BookLevel(bid, BOOK_SIZE)],
                     asks=[BookLevel(ask, BOOK_SIZE)], asset="", ts=ts)


def _publish(scanner: BasisScanner, clock: SimClock, asset: str, mid: float, mono: float) -> None:
    clock.set(wall=mono, mono=mono)
    scanner._pairs[(VENUE, asset)].books["perp"] = _book(mid, mono)


def _active(mom: Momentum, asset: str) -> list[Any]:
    return [t for t in mom._trades if t.asset == asset and t.status in ("pending", "open", "closing")]


def _clamp_mid(mom: Momentum, trade: Any, mid: float) -> float:
    """Show the stop the bot would have traded, when this print is already past it."""
    if trade.status != "open" or trade.entry_px <= 0 or trade.best_px <= 0:
        return mid
    dist = mom._f("mom_trail_pct", 0.5)
    # looked up on the module so a baseline run with the fee floor disabled clamps at the
    # same arm ``_manage`` uses. A direct import would keep the raised arm.
    import latbot.basis.momentum as mom_mod
    arm = mom_mod.effective_trail_arm_pct(mom._f("mom_trail_arm_pct", 1.0), dist, _taker(mom, trade.asset))
    stop_pct = mom._f("mom_stop_pct", 0.5)
    d = trade.direction
    if d > 0:
        px = mid * (1.0 - HALF_SPREAD)
        best = max(trade.best_px, px)
        stop = trade.entry_px * (1.0 - stop_pct / 100.0)
        trail = best * (1.0 - dist / 100.0)
        favor = (best / trade.entry_px - 1.0) * 100.0
        level = max(stop, trail) if favor >= arm else stop
        if px < level:
            return level / (1.0 - HALF_SPREAD)
        return mid
    px = mid * (1.0 + HALF_SPREAD)
    best = min(trade.best_px, px)
    stop = trade.entry_px * (1.0 + stop_pct / 100.0)
    trail = best * (1.0 + dist / 100.0)
    favor = (best / trade.entry_px - 1.0) * 100.0 * -1.0
    level = min(stop, trail) if favor >= arm else stop
    if px > level:
        return level / (1.0 + HALF_SPREAD)
    return mid


def _expire_series(mom: Momentum, scanner: BasisScanner, clock: SimClock, asset: str,
                   prev_end: int, stale_s: float) -> None:
    """No book for longer than ``mom_stale_s``: close like the live sampler and drop the series."""
    pair = scanner._pairs[(VENUE, asset)]
    pair.books["perp"] = None
    when = float(prev_end + stale_s + 1.0)
    clock.set(wall=when, mono=when)
    for t in _active(mom, asset):
        mom._manage(t, when)
    sr = mom._series.get((asset, VENUE))
    if sr is not None:
        sr.points = Ring(sr.points.maxlen or 10_000)
        sr.armed = {1: False, -1: False}
        sr.last_fresh_mono = None


def _taker(mom: Momentum, asset: str) -> float:
    p = mom.sc._pairs.get((VENUE, asset))
    return float(p.taker["perp"]) if p is not None else 0.0


def _manage_at(mom: Momentum, clock: SimClock, scanner: BasisScanner, asset: str, mono: float, mid: float) -> None:
    trades = _active(mom, asset)
    if not trades:
        return
    shown = mid
    for t in trades:
        shown = _clamp_mid(mom, t, shown)
    _publish(scanner, clock, asset, shown, mono)
    for t in trades:
        if t.status in ("pending", "open", "closing"):
            mom._manage(t, mono)


def _path(bar: Bar) -> list[tuple[int, float]]:
    """Intrabar prints, then the close. Up bar: open, low, high, close. Down bar: open, high, low, close."""
    if bar.close >= bar.open:
        seq = (bar.open, bar.low, bar.high, bar.close)
    else:
        seq = (bar.open, bar.high, bar.low, bar.close)
    out: list[tuple[int, float]] = []
    seen: set[float] = set()
    for i, px in enumerate(seq):
        if px in seen and i < 3:
            continue
        seen.add(px)
        out.append((bar.open_time + min(i, 3) * 19, px))
    out[-1] = (bar.open_time + BAR_S - 1, bar.close)
    return out


def _append_close(mom: Momentum, asset: str, bar: Bar) -> None:
    sr = mom._series_of(asset, VENUE)
    if not isinstance(sr.points, Ring):
        sr.points = Ring(sr.points.maxlen or 10_000)
    t0 = bar.open_time
    px = bar.close
    pts = sr.points
    for i in range(BAR_S):
        pts.append((float(t0 + i), px))
    sr.last_fresh_mono = float(t0 + BAR_S - 1)


def _reason_key(reason: str) -> str:
    if reason.startswith("stop"):
        return "stop"
    if reason.startswith("trailing"):
        return "trailing"
    if reason == "max hold":
        return "max hold"
    if reason == "end of data":
        return "end of data"
    return reason.split(" ")[0] if reason else "?"


def summarize(mom: Momentum, *, label: str, meta: dict[str, Any]) -> dict[str, Any]:
    closed = [t for t in mom._trades if t.status == "closed" and t.net_quote is not None]
    closed.sort(key=lambda t: t.closed_ts or 0.0)
    notionals = [t.entry_px * t.entry_qty for t in closed]
    pnl = sum(t.net_quote or 0.0 for t in closed)
    wins = [t for t in closed if (t.net_quote or 0.0) > 0]
    losses = [t for t in closed if (t.net_quote or 0.0) < 0]
    peak = equity = dd = 0.0
    for t in closed:
        equity += t.net_quote or 0.0
        peak = max(peak, equity)
        dd = max(dd, peak - equity)
    by_reason: dict[str, dict[str, float]] = {}
    by_asset: dict[str, dict[str, float]] = {}
    for t in closed:
        key = _reason_key(t.exit_reason)
        slot = by_reason.setdefault(key, {"n": 0, "pnl_quote": 0.0})
        slot["n"] += 1
        slot["pnl_quote"] += t.net_quote or 0.0
        a = by_asset.setdefault(t.asset, {"n": 0, "wins": 0, "pnl_quote": 0.0})
        a["n"] += 1
        a["wins"] += 1 if (t.net_quote or 0.0) > 0 else 0
        a["pnl_quote"] += t.net_quote or 0.0
    traded = sum(notionals)
    return {
        "label": label,
        **meta,
        "trades": len(closed),
        "wins": len(wins),
        "losses": len(losses),
        "win_rate": (len(wins) / len(closed)) if closed else None,
        "pnl_quote": pnl,
        "pnl_pct_sum": sum(t.net_pct or 0.0 for t in closed),  # each trade's return on its own notional, summed
        "avg_net_pct": (sum(t.net_pct or 0.0 for t in closed) / len(closed)) if closed else None,
        "pnl_pct_of_traded": (pnl / traded * 100.0) if traded else None,
        "avg_win_quote": (sum(t.net_quote or 0.0 for t in wins) / len(wins)) if wins else None,
        "avg_loss_quote": (sum(t.net_quote or 0.0 for t in losses) / len(losses)) if losses else None,
        "max_drawdown_quote": dd,
        "fees_quote": sum(t.fees_quote for t in closed),
        "by_reason": by_reason,
        "by_asset": by_asset,
        "still_open": sum(1 for t in mom._trades if t.status in ("pending", "open", "closing")),
    }


def replay(bars: dict[str, list[Bar]], overrides: dict[str, Any], *, label: str = "") -> dict[str, Any]:
    """Drive one Momentum instance over ``bars`` (asset -> minute bars)."""
    opts = dict(overrides)
    fee_floor = bool(opts.pop("fee_floor", True))
    assets = list(bars)
    settings = Settings(**opts, mom_assets=assets)
    if not settings.paper_mode or settings.live_mode:
        raise RuntimeError("replay refuses to run unless paper_mode is on and live_mode is off")
    clock = SimClock(wall=0.0, mono=0.0)
    scanner = BasisScanner(settings, clock)
    taker = VENUES[VENUE][3]
    for asset in assets:
        scanner.register_perp(VENUE, asset, f"{asset}/USDT:USDT")
        scanner.set_fee(VENUE, asset, "perp", taker)
    import latbot.basis.momentum as mom_mod

    real_arm = mom_mod.effective_trail_arm_pct
    real_move = _Series.move
    real_ema = mom_mod.ema_value
    real_keep = mom_mod._KEEP
    # the live bot keeps 1000 trades in memory. A multi-month study needs every close.
    mom_mod._KEEP = 1_000_000
    _ema_cache.clear()
    if not fee_floor:
        mom_mod.effective_trail_arm_pct = lambda arm, dist, fee: arm  # type: ignore[assignment]
    _Series.move = _patched_move  # type: ignore[method-assign]
    mom_mod.ema_value = _fast_ema  # type: ignore[assignment]
    try:
        mom = Momentum(scanner, settings, clock)
        by_time: dict[int, dict[str, Bar]] = {}
        for asset, rows in bars.items():
            for bar in rows:
                by_time.setdefault(bar.open_time, {})[asset] = bar
        times = sorted(by_time)
        gaps = 0
        last_end: dict[str, int] = {}
        last_close: dict[str, tuple[float, float]] = {}
        for i, ts in enumerate(times):
            minute = by_time[ts]
            for asset, bar in minute.items():
                prev = last_end.get(asset)
                # one symbol can go quiet while the other keeps printing
                if prev is not None and ts - prev > settings.mom_stale_s:
                    gaps += 1
                    _expire_series(mom, scanner, clock, asset, prev, settings.mom_stale_s)
                if _active(mom, asset):
                    for mono, px in _path(bar):
                        _manage_at(mom, clock, scanner, asset, float(mono), px)
            for asset, bar in minute.items():
                _append_close(mom, asset, bar)
                now = float(bar.open_time + BAR_S - 1)
                _publish(scanner, clock, asset, bar.close, now)
                sr = mom._series.get((asset, VENUE))
                if sr is not None:
                    sr.last_fresh_mono = now
                mom._signal(asset, now)
                for t in _active(mom, asset):
                    if t.status == "pending" and t.due_mono is not None and now >= t.due_mono:
                        mom._manage(t, now)
                # the signal's fill is latency_ms later, still on this close
                due = now + settings.basis_latency_ms / 1000.0
                pending = [t for t in _active(mom, asset) if t.status == "pending"]
                if pending:
                    _publish(scanner, clock, asset, bar.close, due)
                    for t in pending:
                        mom._manage(t, due)
                last_end[asset] = bar.open_time + BAR_S - 1
                last_close[asset] = (now, bar.close)
            if i and i % 20000 == 0:
                log.info("%s %s bars", label or "replay", i)
        # flatten on each symbol's own last close. The merged clock can end on the other symbol.
        for asset, (end, mid) in last_close.items():
            _publish(scanner, clock, asset, mid, end)
            for t in _active(mom, asset):
                if t.status == "pending":
                    mom._manage(t, end + settings.basis_latency_ms / 1000.0)
        mom.close_all("end of data")
        for asset, (end, mid) in last_close.items():
            _publish(scanner, clock, asset, mid, end)
            for t in list(mom._trades):
                if t.asset == asset and t.status in ("open", "closing"):
                    mom._manage(t, end)
        meta = {
            "fee_floor": fee_floor,
            "taker_fee": taker,
            "half_spread": HALF_SPREAD,
            "slippage_cap_pct": settings.basis_max_slippage_pct,
            "latency_ms": settings.basis_latency_ms,
            "notional_quote": settings.mom_notional_quote,
            "entry_mode": settings.mom_entry_mode,
            "htf_enabled": settings.mom_htf_enabled,
            "vol_enabled": settings.mom_vol_enabled,
            "trail_arm_pct": settings.mom_trail_arm_pct,
            "trail_pct": settings.mom_trail_pct,
            "bars": {a: len(rows) for a, rows in bars.items()},
            "gaps_over_stale": gaps,
            "start": datetime.fromtimestamp(times[0], timezone.utc).isoformat() if times else None,
            "end": datetime.fromtimestamp(times[-1], timezone.utc).isoformat() if times else None,
        }
        return summarize(mom, label=label, meta=meta)
    finally:
        mom_mod.effective_trail_arm_pct = real_arm
        _Series.move = real_move
        mom_mod.ema_value = real_ema
        mom_mod._KEEP = real_keep


def format_report(rows: list[dict[str, Any]]) -> str:
    lines = []
    for r in rows:
        lines.append(f"== {r['label']} ==")
        lines.append(
            f"  {r['start']} -> {r['end']}  bars {r['bars']}  gaps>{60:g}s: {r['gaps_over_stale']}"
        )
        lines.append(
            f"  mode {r['entry_mode']}  HTF {r['htf_enabled']}  vol {r['vol_enabled']}  "
            f"trail arm {r['trail_arm_pct']:g}% / dist {r['trail_pct']:g}%  fee floor {r['fee_floor']}"
        )
        lines.append(
            f"  taker {r['taker_fee']:.5f}  half-spread {r['half_spread'] * 100:.4f}%  "
            f"slippage cap {r['slippage_cap_pct']:g}%  latency {r['latency_ms']:g} ms  "
            f"notional {r['notional_quote']:g}"
        )
        wr = "n/a" if r["win_rate"] is None else f"{r['win_rate'] * 100:.1f}%"
        lines.append(
            f"  trades {r['trades']}  win rate {wr}  PnL {r['pnl_quote']:+.2f} USDT  "
            f"sum of trade % {r['pnl_pct_sum']:+.2f}  avg trade % "
            f"{(r['avg_net_pct'] if r['avg_net_pct'] is not None else float('nan')):+.3f}"
        )
        lines.append(
            f"  avg win {r['avg_win_quote'] if r['avg_win_quote'] is not None else 0:+.2f}  "
            f"avg loss {r['avg_loss_quote'] if r['avg_loss_quote'] is not None else 0:+.2f}  "
            f"max drawdown {r['max_drawdown_quote']:.2f} USDT  fees {r['fees_quote']:.2f}  "
            f"still open {r['still_open']}"
        )
        lines.append("  exits: " + ", ".join(
            f"{k} {int(v['n'])} ({v['pnl_quote']:+.2f})" for k, v in sorted(r["by_reason"].items())
        ))
        lines.append("  assets: " + ", ".join(
            f"{a} n={int(v['n'])} wins={int(v['wins'])} pnl={v['pnl_quote']:+.2f}"
            for a, v in sorted(r["by_asset"].items())
        ))
    return "\n".join(lines)


def _parse_day(text: str) -> datetime:
    return datetime.strptime(text, "%Y-%m-%d").replace(tzinfo=timezone.utc)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Replay the momentum strategy on Binance USD-M 1-minute klines.")
    parser.add_argument("--start", default="2026-06-01", help="UTC day, inclusive")
    parser.add_argument("--end", default="2026-12-01", help="UTC day, exclusive")
    parser.add_argument("--preset", default="all", choices=[*PRESETS, "all"])
    parser.add_argument("--cache", default="/tmp/momentum_klines", type=Path)
    parser.add_argument("--symbols", default="BTCUSDT,ETHUSDT")
    parser.add_argument("-v", "--verbose", action="store_true")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO if args.verbose else logging.WARNING, format="%(levelname)s %(name)s: %(message)s")
    start, end = _parse_day(args.start), _parse_day(args.end)
    bars: dict[str, list[Bar]] = {}
    for sym in [s.strip().upper() for s in args.symbols.split(",") if s.strip()]:
        asset = sym.removesuffix("USDT")
        bars[asset] = load_klines(sym, start, end, args.cache)
        log.warning("loaded %s %s bars", asset, len(bars[asset]))
    names = list(PRESETS) if args.preset == "all" else [args.preset]
    reports = [replay(bars, PRESETS[name], label=name) for name in names]
    text = format_report(reports)
    print(text)
    print(json.dumps(reports, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
