"""Copy a leader's trades on a paper book.  Never a Bybit follower subscription, never a live order.

Bybit's published V5 API has no follower endpoint.  The help center (7 Sep 2026) marks follower API
access as N/A: a follower cannot place an entry, and there is no documented way to read another
trader's live positions.  Two routes that appear in Bybit's MCP server
(``GET /v5/copy-trade/recommend-leader-list`` and
``POST /v5/copy-trade/private/follower/trade-setting/create``) are not in the public docs.  The
leaderboard page can hide trades (Strategy Protection) and its statistics are mostly daily.
Scraping it is prohibited by Bybit's general terms.  Copy-trading terms also exclude the EEA, which
is the region this bot is built for.

So the leader source is pluggable and local:

* ``queue`` (default) — events pushed with :meth:`CopyTrading.ingest` (tests, or ``POST /api/basis/copy``).
* ``file`` — a JSONL file at ``copy_source_path``.  One JSON object per line, appended by whatever
  you trust (your own second account's private ``position`` stream, a webhook you run elsewhere).
  This module does not open a socket and does not call Bybit.

Each event is ``{"leader_id", "event_id", "ts", "asset", "action": "open"|"close", "side": "long"|"short",
"price", "notional_quote", "leader_equity", "leverage"}``.  ``ts`` is wall-clock seconds.  An event
older than ``copy_max_signal_age_s``, or whose price is further than ``copy_max_slippage_pct`` from
the perp mid, is dropped.  The fill itself still walks the book within the existing
``basis_max_slippage_pct`` after ``basis_latency_ms`` and pays the pair's taker fee.  Those two
assumptions are not changed here.

Sizing is ``fixed`` (``copy_notional_quote``) or ``equity_ratio``:
``leader_notional * (paper equity / leader equity) * copy_equity_ratio``.  The result is then cut
by ``copy_max_notional_quote``, by the stricter of ``copy_max_exposure_quote`` and
``copy_max_exposure_pct`` percent of paper equity (start cash + closed result + open mark), and by
``copy_max_leverage`` (a leader at 10x with a cap of 2x is copied at 2/10 of the size).  An order
that would break either exposure cap is rejected whole; it is not cut down to the remaining room.
The paper book starts at
``copy_paper_balance_quote`` and is not Momentum's book.  ``copy_stop_pct`` (0 = off) exits even
if the leader has not.  Already-open leader positions are not backfilled: only events that arrive
while this process is running.

Optional Bybit Demo mirroring is :class:`latbot.basis.demo_mirror.StrategyDemo` with
``copy_demo_enabled``.  Demo only.  There is no live path.
"""
from __future__ import annotations

import json
import logging
from collections import deque
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any

from ..models import Side

log = logging.getLogger(__name__)

_ACTIVE = ("pending", "open", "closing")
_KEEP = 1000
_EPS = 1e-12
_SEEN_MAX = 5000
LIMITATIONS = (
    "Bybit publishes no follower API (help center: follower API access is N/A). "
    "This strategy does not subscribe to a master, does not call /v5/copy-trade, and does not "
    "read the public leaderboard. Events come from a local queue or a JSONL file you fill yourself. "
    "Demo mirroring, if switched on, sends orders only to the Bybit demo host."
)


@dataclass
class LeaderEvent:
    leader_id: str
    event_id: str
    ts: float
    asset: str
    action: str  # open | close
    side: str = ""  # long | short, required for open
    price: float = 0.0
    notional_quote: float | None = None
    leader_equity: float | None = None
    leverage: float | None = None

    @staticmethod
    def from_obj(raw: Any) -> "LeaderEvent | None":
        if not isinstance(raw, dict):
            return None
        try:
            action = str(raw.get("action") or "").strip().lower()
            side = str(raw.get("side") or "").strip().lower()
            if action not in ("open", "close") or not str(raw.get("event_id") or "").strip():
                return None
            if action == "open" and side not in ("long", "short"):
                return None
            asset = str(raw.get("asset") or "").strip().upper()
            if not asset:
                return None
            ev = LeaderEvent(
                leader_id=str(raw.get("leader_id") or "").strip(),
                event_id=str(raw["event_id"]).strip(),
                ts=float(raw.get("ts") or 0.0),
                asset=asset,
                action=action,
                side=side,
                price=float(raw.get("price") or 0.0),
                notional_quote=_opt_float(raw.get("notional_quote")),
                leader_equity=_opt_float(raw.get("leader_equity")),
                leverage=_opt_float(raw.get("leverage")),
            )
        except (TypeError, ValueError):
            return None
        return ev


def _opt_float(v: Any) -> float | None:
    if v is None or v == "":
        return None
    return float(v)


def sized_notional(mode: str, fixed: float, ratio: float, paper_equity: float, leader_notional: float | None,
                   leader_equity: float | None, leader_leverage: float | None, max_notional: float,
                   max_leverage: float) -> tuple[float, float, str]:
    """``(notional, size_scale, reason)``.  ``reason`` is empty when the size is usable.

    ``size_scale`` is the leverage haircut (1 when the leader is within the cap or did not say).
    It is applied inside the returned notional; the demo mirror uses it again on its own size.
    """
    if mode == "equity_ratio":
        if not leader_notional or leader_notional <= 0 or not leader_equity or leader_equity <= 0:
            return 0.0, 1.0, "equity-ratio sizing needs the leader order notional and the leader equity"
        if paper_equity <= 0:
            return 0.0, 1.0, "paper equity is not positive"
        notional = float(leader_notional) * (float(paper_equity) / float(leader_equity)) * float(ratio)
    else:
        notional = float(fixed)
    scale = 1.0
    if leader_leverage is not None and leader_leverage > max_leverage > 0:
        scale = max_leverage / leader_leverage
        notional *= scale
    notional = min(notional, float(max_notional))
    if notional < 1.0:
        return 0.0, scale, f"size ${notional:.2f} is below 1 after the caps"
    return notional, scale, ""


class QueueSource:
    """Events handed to the process.  The only source that does not touch the disk or the network."""

    def __init__(self) -> None:
        self._q: deque[LeaderEvent] = deque()

    def push(self, ev: LeaderEvent) -> None:
        self._q.append(ev)

    def poll(self) -> list[LeaderEvent]:
        out = list(self._q)
        self._q.clear()
        return out


class FileSource:
    """Tail a JSONL file.  A partial last line waits for the next poll.  Bad lines are skipped."""

    def __init__(self, path: str) -> None:
        self.path = path
        self._pos = 0
        self._buf = ""

    def poll(self) -> list[LeaderEvent]:
        if not self.path:
            return []
        p = Path(self.path)
        try:
            if not p.is_file():
                return []
            size = p.stat().st_size
            if size < self._pos:  # the file was replaced
                self._pos, self._buf = 0, ""
            if size == self._pos:
                return []
            with p.open("r", encoding="utf-8") as fh:
                fh.seek(self._pos)
                chunk = fh.read()
                self._pos = fh.tell()
        except OSError:
            log.warning("copy: cannot read leader file %s", self.path)
            return []
        self._buf += chunk
        lines = self._buf.split("\n")
        self._buf = lines.pop()  # keep a trailing partial line
        out: list[LeaderEvent] = []
        for line in lines:
            line = line.strip()
            if not line:
                continue
            try:
                raw = json.loads(line)
            except json.JSONDecodeError:
                log.warning("copy: skipped a leader line that is not JSON")
                continue
            ev = LeaderEvent.from_obj(raw)
            if ev is not None:
                out.append(ev)
        return out


@dataclass
class CopyTrade:
    id: str
    asset: str
    venue: str
    direction: int
    signal_ts: float
    leader_id: str
    event_id: str
    leader_px: float
    target_qty: float
    size_scale: float = 1.0
    reserved_quote: float = 0.0  # notional accepted at the signal, counted until the fill replaces it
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


class CopyTrading:
    def __init__(self, scanner: Any, settings: Any, clock: Any, db: Any | None = None) -> None:
        self.sc = scanner
        self._s = settings
        self._clock = clock
        self._db = db
        self._trades: list[CopyTrade] = []
        self._seen: deque[str] = deque()
        self._seen_set: set[str] = set()
        self._queue = QueueSource()
        self._file = FileSource(str(getattr(settings, "copy_source_path", "") or ""))
        self._skips: deque[str] = deque(maxlen=8)
        self.paused = False
        self._load()

    def _f(self, name: str, default: float) -> float:
        try:
            return float(getattr(self._s, name, default))
        except (TypeError, ValueError):
            return default

    @property
    def enabled(self) -> bool:
        return bool(getattr(self._s, "copy_enabled", False))

    def limitations(self) -> str:
        return LIMITATIONS

    def ingest(self, raw: Any) -> dict[str, Any]:
        """Accept one leader event into the queue.  Returns whether it was queued."""
        ev = raw if isinstance(raw, LeaderEvent) else LeaderEvent.from_obj(raw)
        if ev is None:
            return {"queued": False, "reason": "event needs event_id, asset, action open|close, and side for an open"}
        if ev.ts <= 0:
            ev.ts = self._clock.wall()
        self._queue.push(ev)
        return {"queued": True, "event_id": ev.event_id}

    def _assets(self) -> list[str]:
        return [str(a).upper() for a in (getattr(self._s, "copy_assets", None) or ["BTC", "ETH"])]

    def _venue(self) -> str:
        return str(getattr(self._s, "copy_venue", "bybit") or "bybit").lower()

    def _leader_ok(self, ev: LeaderEvent) -> bool:
        want = str(getattr(self._s, "copy_leader_id", "") or "").strip()
        return not want or ev.leader_id == want

    def _remember(self, event_id: str) -> bool:
        """True the first time this event id is seen."""
        if event_id in self._seen_set:
            return False
        self._seen.append(event_id)
        self._seen_set.add(event_id)
        while len(self._seen) > _SEEN_MAX:
            self._seen_set.discard(self._seen.popleft())
        return True

    def _skip(self, why: str) -> None:
        self._skips.append(why)
        log.info("copy: %s", why)

    def _paper_equity(self) -> float:
        b = self.balance()
        return self._f("copy_paper_balance_quote", 1000.0) + b["closed_quote"] + b["open_quote"]

    def _in_use(self) -> float:
        """Open copied notional, plus the size of an entry already accepted but not filled yet.

        A second signal in the same pass must see the first, or two events could each pass a cap
        that only one of them fits under.
        """
        total = 0.0
        for t in self._trades:
            if t.status == "pending":
                total += float(getattr(t, "reserved_quote", 0.0) or 0.0)
            elif t.status in ("open", "closing") and t.entry_px:
                total += t.qty * t.entry_px
        return total

    def _exposure_block(self, notional: float) -> str:
        """Empty when ``notional`` still fits.  The tighter of the USDT cap and the equity percent wins.

        The percent is of paper equity (``copy_paper_balance_quote`` plus closed results plus the
        open mark), the same figure ``balance()["paper_equity_quote"]`` reports.  The order is
        refused whole; nothing is resized to squeeze into the remaining room.
        """
        projected = self._in_use() + notional
        equity = self._paper_equity()
        pct = self._f("copy_max_exposure_pct", 60.0)
        pct_limit = equity * pct / 100.0
        abs_limit = self._f("copy_max_exposure_quote", 300.0)
        if projected <= min(pct_limit, abs_limit) + 1e-9:
            return ""
        if pct_limit <= abs_limit:
            return (f"open exposure {projected:.2f} would pass {pct:g}% of paper equity "
                    f"({pct_limit:.2f})")
        return f"open exposure would pass {abs_limit:g}"

    def _book(self, asset: str, now: float) -> tuple[Any, Any] | tuple[None, None]:
        p = self.sc._pairs.get((self._venue(), asset))
        if p is None:
            return None, None
        b = self.sc._leg_book(p, "perp", now)
        return (p, b) if b is not None and b.mid else (None, None)

    def tick(self, now: float | None = None) -> None:
        active = any(t.status in _ACTIVE for t in self._trades)
        if not self.enabled and not active:
            return
        now = self._clock.mono() if now is None else now
        if self.enabled:
            path = str(getattr(self._s, "copy_source_path", "") or "")
            if path != self._file.path:
                self._file = FileSource(path)
            events = self._queue.poll()
            if str(getattr(self._s, "copy_source", "queue") or "queue").lower() == "file":
                events += self._file.poll()
            for ev in events:
                self._on_event(ev, now)
        for t in list(self._trades):
            if t.status in _ACTIVE:
                self._manage(t, now)

    def _on_event(self, ev: LeaderEvent, now: float) -> None:
        if not self._remember(ev.event_id):
            return
        if not self._leader_ok(ev):
            self._skip(f"{ev.event_id}: leader {ev.leader_id or '(none)'} is not {getattr(self._s, 'copy_leader_id', '')}")
            return
        if ev.asset not in self._assets():
            self._skip(f"{ev.asset}: not in copy_assets")
            return
        age = self._clock.wall() - ev.ts
        if age > self._f("copy_max_signal_age_s", 3.0):
            self._skip(f"{ev.asset}: signal is {age:.1f}s old (limit {self._f('copy_max_signal_age_s', 3.0):g}s)")
            return
        if ev.action == "close":
            self._leader_close(ev)
            return
        if self.paused:
            self._skip(f"{ev.asset}: paused")
            return
        if any(t.asset == ev.asset and t.status in _ACTIVE for t in self._trades):
            held = next(t for t in self._trades if t.asset == ev.asset and t.status in _ACTIVE)
            want = 1 if ev.side == "long" else -1
            if held.direction == want:
                self._skip(f"{ev.asset}: already in this position (adds are not scaled in)")
                return
            if held.status == "open":
                held.status, held.exit_reason = "closing", "leader flipped"
                self._save(held)
            self._skip(f"{ev.asset}: closing the other side; this open is not taken (send it again once flat)")
            return
        if ev.price <= 0:
            self._skip(f"{ev.asset}: open event has no leader price")
            return
        _, b = self._book(ev.asset, now)
        if b is None:
            self._skip(f"{ev.asset}: no fresh {self._venue()} perp book")
            return
        gap = abs(b.mid / ev.price - 1.0) * 100.0
        if gap > self._f("copy_max_slippage_pct", 0.5):
            self._skip(f"{ev.asset}: mid is {gap:.2f}% from the leader fill (limit {self._f('copy_max_slippage_pct', 0.5):g}%)")
            return
        notional, scale, why = sized_notional(
            str(getattr(self._s, "copy_sizing", "fixed") or "fixed").lower(),
            self._f("copy_notional_quote", 100.0), self._f("copy_equity_ratio", 1.0), self._paper_equity(),
            ev.notional_quote, ev.leader_equity, ev.leverage, self._f("copy_max_notional_quote", 100.0),
            self._f("copy_max_leverage", 2.0))
        if why:
            self._skip(f"{ev.asset}: {why}")
            return
        free = self._paper_equity() - self._in_use()
        if notional > free + 1e-9:
            self._skip(f"{ev.asset}: paper free ${free:.0f} is below the ${notional:.0f} order")
            return
        block = self._exposure_block(notional)
        if block:
            self._skip(f"{ev.asset}: {block}")
            return
        direction = 1 if ev.side == "long" else -1
        t = CopyTrade(
            id=f"copy-{ev.asset}-{ev.event_id}"[:80], asset=ev.asset, venue=self._venue(), direction=direction,
            signal_ts=self._clock.wall(), leader_id=ev.leader_id, event_id=ev.event_id, leader_px=ev.price,
            target_qty=notional / b.mid, size_scale=scale, reserved_quote=notional)
        t.due_mono = now + self._f("basis_latency_ms", 300.0) / 1000.0
        self._trades.append(t)
        del self._trades[:-_KEEP]
        self._save(t)
        log.info("copy %s %s on %s from %s @ %.8g (size %.0f, scale %.3f)", "LONG" if direction > 0 else "SHORT",
                 ev.asset, self._venue(), ev.leader_id or "leader", ev.price, notional, scale)

    def _leader_close(self, ev: LeaderEvent) -> None:
        n = 0
        for t in self._trades:
            if t.asset == ev.asset and t.status == "open":
                t.status, t.exit_reason = "closing", "leader closed"
                self._save(t)
                n += 1
        if not n:
            self._skip(f"{ev.asset}: close event and no open paper position")

    def _fill(self, t: CopyTrade, side: Side, qty: float, now: float) -> tuple[float, float]:
        p = self.sc._pairs.get((t.venue, t.asset))
        if p is None:
            return 0.0, 0.0
        q, px = self.sc._fill(p, "perp", side, qty, now)
        if q > 0:
            notional = q * px
            t.cash_quote += notional if side == Side.SELL else -notional
            t.fees_quote += notional * p.taker["perp"]
        return q, px

    def _manage(self, t: CopyTrade, now: float) -> None:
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
            if now - (t.last_fresh_mono or now) > self._f("copy_stale_s", 60.0):
                t.status, t.exit_reason = "no_data", f"no fresh price for {self._f('copy_stale_s', 60.0):g} s: outcome unknown"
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
        stop = self._f("copy_stop_pct", 5.0)
        reason = ""
        if stop > 0 and t.entry_px and (px / t.entry_px - 1.0) * 100.0 * t.direction <= -stop:
            reason = f"stop {stop:g}% hit"
        elif now - (t.opened_mono or now) >= self._f("copy_max_hold_s", 86400.0):
            reason = "max hold"
        if reason:
            t.status, t.exit_reason = "closing", reason
            self._exit(t, now)

    def _exit(self, t: CopyTrade, now: float) -> None:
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

    def _funding(self, t: CopyTrade, p: Any) -> None:
        ts = p.funding_next_ts
        if not ts or p.funding_rate is None or t.opened_ts is None or t.funding_applied == ts:
            return
        if t.opened_ts < ts <= self._clock.wall():
            b = p.books.get("perp")
            px = b.mid if b is not None and b.mid else t.entry_px
            t.funding_quote += -t.direction * p.funding_rate * t.qty * px
            t.funding_applied = ts

    def _close(self, t: CopyTrade) -> None:
        t.closed_ts = self._clock.wall()
        t.due_mono = None
        if t.status == "closed":
            t.net_quote = t.cash_quote - t.fees_quote + t.funding_quote
            notional = t.entry_px * t.entry_qty
            t.net_pct = t.net_quote / notional * 100.0 if notional > 0 else None
        self._save(t)

    def _save(self, t: CopyTrade) -> None:
        fn = getattr(self._db, "save_copy_trade", None) if self._db is not None else None
        if fn is None:
            return
        try:
            fn(t.to_dict())
        except Exception:  # noqa: BLE001
            log.exception("copy trade %s not saved", t.id)

    def _load(self) -> None:
        fn = getattr(self._db, "list_copy_trades", None) if self._db is not None else None
        if fn is None:
            return
        try:
            rows = fn(_KEEP)
        except Exception:  # noqa: BLE001
            log.exception("copy trades not loaded")
            return
        known = set(CopyTrade.__dataclass_fields__)
        for r in reversed(rows):
            try:
                t = CopyTrade(**{k: v for k, v in r.items() if k in known})
            except TypeError:
                continue
            if t.event_id:
                self._remember(t.event_id)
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

    def open_now(self) -> dict[str, Any]:
        """Unpause and drain the source once.  Nothing is invented: no leader event, no trade."""
        self.paused = False
        if not self.enabled:
            return {"opened": 0, "reason": "the strategy is switched off (copy_enabled)"}
        before = sum(1 for t in self._trades if t.status in _ACTIVE)
        self.tick()
        opened = sum(1 for t in self._trades if t.status in _ACTIVE) - before
        why = "; ".join(self._skips) if self._skips else "no leader event was waiting"
        if opened:
            why = f"{opened} order(s) accepted. " + why
        return {"opened": opened, "reason": why}

    def balance(self) -> dict[str, Any]:
        done = [t for t in self._trades if t.status == "closed" and t.net_quote is not None]
        live = [t for t in self._trades if t.status in ("open", "closing")]
        priced = [t for t in live if t.open_net_quote is not None]
        closed_q, open_q = sum(t.net_quote or 0.0 for t in done), sum(t.open_net_quote or 0.0 for t in priced)
        start = self._f("copy_paper_balance_quote", 1000.0)
        in_use = sum(t.qty * t.entry_px for t in live)
        return {"closed_quote": closed_q, "closed_n": len(done), "wins": sum(1 for t in done if (t.net_quote or 0) > 0),
                "open_quote": open_q, "open_n": len(live), "open_priced": len(priced),
                "unknown": sum(1 for t in self._trades if t.status in ("no_data", "abandoned")),
                "in_use_quote": in_use, "total_quote": closed_q + open_q,
                "paper_start_quote": start, "paper_equity_quote": start + closed_q + open_q,
                "paper_free_quote": start + closed_q - in_use}

    def stats(self) -> dict[str, Any]:
        closed = [t for t in self._trades if t.status == "closed"]
        wins = [t for t in closed if (t.net_quote or 0.0) > 0]
        return {
            "enabled": self.enabled, "closed": len(closed), "open": sum(1 for t in self._trades if t.status in _ACTIVE),
            "wins": len(wins), "win_rate": len(wins) / len(closed) if closed else None,
            "pnl_quote": sum(t.net_quote or 0.0 for t in closed), "fees_quote": sum(t.fees_quote for t in closed),
            "source": str(getattr(self._s, "copy_source", "queue") or "queue"),
            "leader_id": str(getattr(self._s, "copy_leader_id", "") or ""),
            "limitations": LIMITATIONS, "last_skips": list(self._skips),
            "no_fill": sum(1 for t in self._trades if t.status == "no_fill"),
        }


__all__ = ["CopyTrading", "CopyTrade", "LeaderEvent", "QueueSource", "FileSource", "sized_notional", "LIMITATIONS"]
