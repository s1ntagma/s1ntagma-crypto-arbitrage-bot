"""Mirror one paper strategy's positions onto the Bybit DEMO account.

Same rules as ``MomentumDemo``: the adapter must be a demo adapter (a non-demo host is refused before
any order), one ``place_order`` path, a client id stored before the send so a timeout is looked up
and never retried, ``RiskManager.check`` before every entry, and a trade is closed only when the
exchange position is flat.  There is no live path in this module.

The paper strategy owns the decision (entry, its own stop, the leader's close, max hold).  This
class only copies positions that the paper book has opened since this process started.
"""
from __future__ import annotations

import dataclasses
import logging
from typing import Any

from ..config import ExchangeCredentials
from ..exchanges.base import ExchangeError, InsufficientBalance, OrderRejected
from ..logging_setup import redact
from ..models import Mode, OrderRequest, OrderType, Side
from .demo_exec import VENUE, _DONE, _LIVE_STATES, _UNKNOWN_S, demo_config

log = logging.getLogger(__name__)

_MAX_EXIT_ATTEMPTS = 5
_BALANCE_EVERY_S = 60.0


class StrategyDemo:
    def __init__(self, strategy: Any, settings: Any, clock: Any, risk: Any, creds: ExchangeCredentials | None,
                 *, enabled_key: str, notional_key: str, cid_prefix: str, label: str,
                 adapter: Any | None = None, bus: Any | None = None, key_report: str = "") -> None:
        self._st = strategy
        self._s = settings
        self._clock = clock
        self._risk = risk
        self._creds = creds
        self._bus = bus
        self._enabled_key = enabled_key
        self._notional_key = notional_key
        self._prefix = cid_prefix
        self.label = label
        self._adapter = adapter
        self._ready = False
        self._key_report = key_report
        self._error = self._precheck() or "connecting to Bybit Demo…"
        self._started_ts: float | None = None
        self._reconciled: set[str] = set()
        self._balance: float | None = None
        self._balance_mono = float("-inf")

    @property
    def enabled(self) -> bool:
        return bool(getattr(self._s, self._enabled_key, False))

    def _notional(self, t: Any | None = None) -> float:
        try:
            base = float(getattr(self._s, self._notional_key, 100.0))
        except (TypeError, ValueError):
            base = 100.0
        scale = float(getattr(t, "size_scale", 1.0) or 1.0) if t is not None else 1.0
        return max(0.0, base * min(1.0, scale))

    def status(self) -> dict[str, Any]:
        rows = [t for t in self._st._trades if t.demo]
        closed = [t for t in rows if t.demo.get("state") == "closed" and t.demo.get("net") is not None]
        return {
            "enabled": self.enabled, "ready": self._ready, "error": self._error, "key_check": self._key_report,
            "key": bool(self._creds is not None and self._creds.present),
            "balance_quote": self._balance, "notional_quote": self._notional(),
            "label": self.label,
            "open": sum(1 for t in rows if t.demo.get("state") in _LIVE_STATES),
            "closed": len(closed), "wins": sum(1 for t in closed if t.demo["net"] > 0),
            "net_quote": sum(t.demo["net"] for t in closed),
            "fees_quote": sum(float(t.demo.get("fees") or 0.0) for t in closed),
            "unknown": sum(1 for t in rows if t.demo.get("state") == "closed" and t.demo.get("net") is None),
            "skipped": sum(1 for t in rows if t.demo.get("state") in ("skipped", "rejected")),
        }

    def _build_adapter(self) -> Any:
        from ..events import EventBus
        from ..exchanges.ccxt_adapter import CcxtAdapter

        s = dataclasses.replace(self._s, quote_assets=["USDT"], signal_quote_assets=["USDT"])
        return CcxtAdapter(demo_config(), self._bus or EventBus(), self._clock, s, self._creds)

    def _precheck(self) -> str:
        if not self.enabled:
            return f"switched off ({self._enabled_key})"
        if self._creds is None or not self._creds.present:
            return "no Bybit Demo key in .env"
        return ""

    async def start(self) -> None:
        self._started_ts = self._clock.wall()
        self._ready = False
        self._error = self._precheck()
        if self._error:
            return
        try:
            if self._adapter is None:
                self._adapter = self._build_adapter()
            if not bool(getattr(self._adapter.cfg, "demo", False)):
                self._error = "refused: the adapter is not a demo adapter (this module never trades live)"
                return
            assets = self._st._assets() if hasattr(self._st, "_assets") else ["BTC", "ETH"]
            await self._adapter.start(list(assets) or ["BTC", "ETH"], ws_assets=0)
            self._ready, self._error = True, ""
            log.info("%s demo: ready on %s", self.label, VENUE)
        except Exception as exc:  # noqa: BLE001
            self._error = redact(f"Bybit Demo refused the start: {type(exc).__name__}: {str(exc)[:200]}")
            log.warning("%s demo: %s", self.label, self._error)

    async def stop(self) -> None:
        self._ready = False
        if self._adapter is not None and hasattr(self._adapter, "stop"):
            try:
                await self._adapter.stop()
            except Exception:  # noqa: BLE001
                log.debug("%s demo: adapter stop failed", self.label)

    def _cid(self, t: Any, leg: str) -> str:
        return f"{self._prefix}{int(t.signal_ts * 1000)}{t.asset}{leg}"[:36]

    def _set(self, t: Any, **kv: Any) -> None:
        t.demo.update(kv)
        self._st._save(t)

    async def _lookup(self, cid: str, symbol: str) -> Any | None:
        try:
            return await self._adapter.fetch_order("", symbol, client_id=cid)
        except Exception as exc:  # noqa: BLE001
            log.debug("%s demo: fetch_order %s: %s", self.label, cid, type(exc).__name__)
            return None

    async def _position(self, symbol: str) -> float | None:
        try:
            return float(await self._adapter.fetch_position(symbol))
        except Exception as exc:  # noqa: BLE001
            log.debug("%s demo: fetch_position %s: %s", self.label, symbol, type(exc).__name__)
            return None

    async def _refresh_balance(self) -> None:
        now = self._clock.mono()
        if now - self._balance_mono < _BALANCE_EVERY_S:
            return
        self._balance_mono = now
        try:
            b = (await self._adapter.fetch_balances()).get("USDT")
            self._balance = float(b.total) if b is not None else None
        except Exception as exc:  # noqa: BLE001
            self._error = f"balance: {type(exc).__name__}: {str(exc)[:100]}"

    async def step(self) -> None:
        if not self._ready:
            return
        await self._refresh_balance()
        for t in list(self._st._trades):
            try:
                await self._step_trade(t)
            except Exception:  # noqa: BLE001
                log.exception("%s demo: step failed for %s", self.label, getattr(t, "id", "?"))

    async def _step_trade(self, t: Any) -> None:
        state = t.demo.get("state")
        if not state:
            if t.status == "open" and self._started_ts is not None and t.signal_ts >= self._started_ts:
                await self._enter(t)
            return
        if state not in _LIVE_STATES:
            return
        symbol = t.demo.get("symbol") or self._adapter.symbol_for(t.asset)
        if t.id not in self._reconciled and state in ("open", "exit_due", "exit_unknown"):
            self._reconciled.add(t.id)
            pos = await self._position(symbol)
            if pos is not None and abs(pos) <= 1e-12 and state == "open" and not t.demo.get("exit_n"):
                self._risk.register_close(t.id, 0.0)
                self._set(t, state="closed", net=None, note="position gone on the exchange: result unknown")
                return
            self._risk.register_open(t.id, VENUE, t.asset, float(t.demo.get("qty") or 0.0) * float(t.demo.get("entry_px") or 0.0), Mode.PAPER)
        if state == "entry_unknown":
            await self._resolve_entry(t, symbol)
        elif state == "open":
            if t.status not in ("pending", "open"):
                self._set(t, state="exit_due", exit_why=t.exit_reason or t.status)
                await self._exit(t, symbol)
        elif state == "exit_due":
            await self._exit(t, symbol)
        elif state == "exit_unknown":
            await self._resolve_exit(t, symbol)

    async def _enter(self, t: Any) -> None:
        self._reconciled.add(t.id)
        symbol = self._adapter.symbol_for(t.asset)
        if not symbol:
            self._set(t, state="skipped", note=f"no {t.asset} perpetual on Bybit Demo")
            return
        notional = self._notional(t)
        ok, why, allowed = self._risk.check(VENUE, t.asset, notional, Mode.PAPER)
        if not ok:
            self._set(t, state="skipped", note=f"risk: {why}")
            return
        qty = self._adapter.order_amount(symbol, allowed / t.entry_px) if t.entry_px else None
        if not qty:
            self._set(t, state="skipped", note=f"size ${allowed:.0f} is below the minimum order of {symbol}")
            return
        side = Side.BUY if t.direction > 0 else Side.SELL
        cid = self._cid(t, "e")
        self._set(t, state="entry_unknown", symbol=symbol, side=side.value, want_qty=qty, entry_cid=cid,
                  sent_ts=self._clock.wall(), fees=0.0, note="")
        try:
            o = await self._adapter.place_order(
                OrderRequest(exchange=VENUE, symbol=symbol, side=side, amount=qty, type=OrderType.MARKET,
                             client_id=cid, price=t.entry_px))
        except (OrderRejected, InsufficientBalance, ExchangeError) as exc:
            self._set(t, state="rejected", note=f"entry rejected: {str(exc)[:120]}")
            return
        await self._entry_result(t, o)

    async def _entry_result(self, t: Any, o: Any) -> None:
        if o is None or o.status not in _DONE or getattr(o, "error", None):
            return
        if o.filled and o.filled > 0:
            px = float(o.avg_price or t.entry_px)
            self._risk.register_open(t.id, VENUE, t.asset, o.filled * px, Mode.PAPER)
            self._set(t, state="open", qty=float(o.filled), entry_px=px, fees=float(o.fee_cost_quote or 0.0),
                      note="" if o.filled >= t.demo["want_qty"] * 0.999 else "entry partly filled")
        else:
            self._set(t, state="rejected", note=f"entry not filled ({o.status.value})")

    async def _resolve_entry(self, t: Any, symbol: str) -> None:
        o = await self._lookup(t.demo["entry_cid"], symbol)
        if o is not None and o.status in _DONE:
            await self._entry_result(t, o)
            return
        if self._clock.wall() - float(t.demo.get("sent_ts") or 0.0) < _UNKNOWN_S:
            return
        pos = await self._position(symbol)
        if pos is None:
            return
        if abs(pos) > 1e-12:
            self._risk.register_open(t.id, VENUE, t.asset, abs(pos) * t.entry_px, Mode.PAPER)
            self._set(t, state="open", qty=abs(pos), entry_px=None, note="entry price unknown (order not found, position exists)")
        else:
            self._set(t, state="rejected", note="entry order not found and no position: nothing was opened")

    async def _exit(self, t: Any, symbol: str) -> None:
        pos = await self._position(symbol)
        if pos is None:
            return
        left = abs(pos)
        if left <= 1e-12:
            self._finish(t)
            return
        n = int(t.demo.get("exit_n") or 0) + 1
        if n > _MAX_EXIT_ATTEMPTS:
            self._set(t, note=f"position still open after {_MAX_EXIT_ATTEMPTS} exit orders: close it by hand on Bybit Demo")
            return
        qty = min(left, float(t.demo.get("qty") or left))
        side = Side.SELL if t.demo.get("side") == "buy" else Side.BUY
        cid = self._cid(t, f"x{n}")
        self._set(t, state="exit_unknown", exit_n=n, exit_cid=cid, exit_sent_ts=self._clock.wall())
        try:
            o = await self._adapter.place_order(
                OrderRequest(exchange=VENUE, symbol=symbol, side=side, amount=qty, type=OrderType.MARKET, client_id=cid),
                reduce_only=True)
        except (OrderRejected, InsufficientBalance, ExchangeError) as exc:
            self._set(t, state="exit_due", note=f"exit order {n} rejected: {str(exc)[:100]}")
            return
        await self._exit_result(t, o, symbol)

    async def _exit_result(self, t: Any, o: Any, symbol: str) -> None:
        if o is None or o.status not in _DONE or getattr(o, "error", None):
            return
        if o.filled and o.filled > 0:
            done = float(t.demo.get("exit_qty") or 0.0)
            px_prev = float(t.demo.get("exit_px") or 0.0)
            total = done + float(o.filled)
            vwap = (px_prev * done + float(o.avg_price or 0.0) * float(o.filled)) / total if total > 0 else None
            self._set(t, exit_qty=total, exit_px=vwap, fees=float(t.demo.get("fees") or 0.0) + float(o.fee_cost_quote or 0.0))
        pos = await self._position(symbol)
        if pos is not None and abs(pos) <= 1e-12:
            self._finish(t)
        else:
            self._set(t, state="exit_due")

    async def _resolve_exit(self, t: Any, symbol: str) -> None:
        o = await self._lookup(t.demo["exit_cid"], symbol)
        if o is not None and o.status in _DONE:
            await self._exit_result(t, o, symbol)
            return
        if self._clock.wall() - float(t.demo.get("exit_sent_ts") or 0.0) >= _UNKNOWN_S:
            self._set(t, state="exit_due")

    def _finish(self, t: Any) -> None:
        d = t.demo
        qty, entry, exit_px = float(d.get("exit_qty") or 0.0), d.get("entry_px"), d.get("exit_px")
        net = None
        if qty > 0 and entry and exit_px:
            sign = 1.0 if d.get("side") == "buy" else -1.0
            net = sign * (float(exit_px) - float(entry)) * qty - float(d.get("fees") or 0.0)
        self._risk.register_close(t.id, net or 0.0)
        note = d.get("note") or ""
        if net is None:
            note = (note + "; " if note else "") + "result unknown (a fill price is missing)"
        self._set(t, state="closed", net=net, note=note, closed_ts=self._clock.wall())


__all__ = ["StrategyDemo"]
