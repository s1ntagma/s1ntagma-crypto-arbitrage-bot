"""Read a second Bybit account's fills and POST them to this bot's copy endpoint.

Run it next to the bot, not inside it::

    python -m latbot.bridge.bybit_leader

The account whose key is in ``bridge.env`` is the leader.  This process never places an order.
A read-only key is enough: it subscribes to the private execution stream and, once at startup and
after each reconnect, reads ``GET /v5/position/list``.

Hosts, checked against Bybit's V5 docs:

* demo — ``wss://stream-demo.bybit.com/v5/private`` and ``https://api-demo.bybit.com``
  (https://bybit-exchange.github.io/docs/v5/demo).  The key must be created while Demo Trading is on.
* mainnet — ``wss://stream.bybit.com/v5/private`` and ``https://api.bybit.com``
  (https://bybit-exchange.github.io/docs/v5/ws/connect).
* eu — ``https://api.bybit.eu`` is the documented EEA REST host
  (https://bybit-exchange.github.io/docs/v5/guide).  ``wss://stream.bybit.eu`` is documented for the
  public system-status stream.  The private path used here is the same ``/v5/private`` every other
  regional host uses.  The connect page's regional table does not list bybit.eu, so confirm the key
  on that host before relying on it.

Auth is the documented HMAC: ``hex(HMAC_SHA256(secret, "GET/realtime" + expires))`` with ``expires``
above the current time, sent as ``{"op":"auth","args":[key, expires, signature]}``.  The heartbeat
is ``{"op":"ping"}`` every 20 seconds.  A dropped socket reconnects with backoff, then authenticates
and subscribes again.

The bot accepts ``POST /api/basis/copy`` with ``leader_id``, ``event_id``, ``ts`` (seconds),
``asset``, ``action`` ``open`` or ``close``, ``side`` ``long`` or ``short``, ``price`` and
``notional_quote``.  There is no partial-close action.  A fill that only shrinks a position is
logged and not forwarded.  An add to a side the bridge already reported as open is not forwarded
either (the copy book does not scale in).  A fill that crosses flat becomes a close and then an
open; the open is sent after a short gap so the bot can finish the close first.  Signals older
than ``BOT_MAX_SIGNAL_AGE_S`` (the copy book's ``copy_max_signal_age_s``, default 3) are dropped
instead of posted late.

Existing positions are logged and remembered so later fills are classified correctly.  They are not
copied unless ``BRIDGE_COPY_EXISTING=true``.  The copy book will then treat them as new opens.
"""
from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import logging
import time
from collections import deque
from logging.handlers import RotatingFileHandler
from pathlib import Path
from typing import Any, Awaitable, Callable

log = logging.getLogger("latbot.bridge.leader")

ASSETS = ("BTC", "ETH")
EXEC_TOPIC = "execution.linear"
PING_EVERY_S = 20.0
_FLAT = 1e-8
_SEEN_MAX = 5000

# Documented hosts.  ``eu`` private websocket: see the module docstring.
ENDPOINTS = {
    "demo": ("wss://stream-demo.bybit.com/v5/private", "https://api-demo.bybit.com"),
    "mainnet": ("wss://stream.bybit.com/v5/private", "https://api.bybit.com"),
    "eu": ("wss://stream.bybit.eu/v5/private", "https://api.bybit.eu"),
}


class AuthFailed(RuntimeError):
    """Bybit rejected the private-stream auth.  The message is safe to log (no secret)."""


def ws_signature(secret: str, expires_ms: int) -> str:
    """HMAC-SHA256 hex of ``GET/realtime{expires}``, as in the V5 websocket connect docs."""
    payload = f"GET/realtime{int(expires_ms)}".encode()
    return hmac.new(secret.encode(), payload, hashlib.sha256).hexdigest()


def rest_signature(secret: str, timestamp_ms: str, api_key: str, recv_window: str, payload: str) -> str:
    """HMAC-SHA256 hex of ``timestamp + key + recv_window + query or body`` (V5 REST)."""
    raw = f"{timestamp_ms}{api_key}{recv_window}{payload}".encode()
    return hmac.new(secret.encode(), raw, hashlib.sha256).hexdigest()


def auth_message(api_key: str, secret: str, now_s: float) -> dict[str, Any]:
    """Auth frame.  ``expires`` is one second ahead, which the docs require to be in the future."""
    expires = int((now_s + 1.0) * 1000)
    return {"op": "auth", "args": [api_key, expires, ws_signature(secret, expires)]}


def subscribe_message() -> dict[str, Any]:
    return {"op": "subscribe", "args": [EXEC_TOPIC]}


def ping_message() -> dict[str, Any]:
    return {"op": "ping"}


def backoff_s(attempt: int) -> float:
    """1, 2, 4, 8, 16, then 30 seconds.  ``attempt`` is how many failures already happened."""
    return min(30.0, float(2 ** max(0, int(attempt))))


def ping_due(last_ping_s: float, now_s: float, every_s: float = PING_EVERY_S) -> bool:
    return now_s - last_ping_s >= every_s


def asset_of(symbol: str) -> str | None:
    """``BTCUSDT`` / ``ETH-USDT`` → ``BTC`` / ``ETH``.  Anything else, including ETHBTC, is None."""
    compact = "".join(ch for ch in str(symbol).upper() if ch.isalnum())
    for base in ASSETS:
        quote = compact[len(base):]
        if compact.startswith(base) and quote in ("USDT", "USDC", "USD", "PERP"):
            return base
    return None


def _sign(qty: float) -> int:
    if abs(qty) <= _FLAT:
        return 0
    return 1 if qty > 0 else -1


def _side_name(sign: int) -> str:
    return "long" if sign > 0 else "short"


class LeaderBook:
    """Signed linear position per asset, updated only from Trade executions and a REST seed.

    The book is what decides open versus close.  Bybit's ``execQty`` is always positive; ``side``
    says which way it moves the position.
    """

    def __init__(self, leader_id: str = "bybit-leader") -> None:
        self.leader_id = leader_id
        self.pos: dict[str, float] = {}
        self._seen: deque[str] = deque()
        self._seen_set: set[str] = set()

    def seed(self, asset: str, signed_qty: float) -> None:
        self.pos[asset] = 0.0 if abs(signed_qty) <= _FLAT else float(signed_qty)

    def reconcile(self, positions: dict[str, float]) -> list[str]:
        """After a reconnect, trust the REST snapshot.  The gap is not copied (it has no fresh fill)."""
        notes = []
        for asset in ASSETS:
            want = float(positions.get(asset, 0.0))
            have = float(self.pos.get(asset, 0.0))
            if abs(want) <= _FLAT:
                want = 0.0
            if abs(have - want) <= _FLAT:
                continue
            notes.append(f"{asset} tracker {have:g} reset to exchange {want:g}; the gap is not copied")
            self.pos[asset] = want
        return notes

    def apply(self, row: dict[str, Any]) -> tuple[list[dict[str, Any]], str]:
        """Return ``(payloads, skip_reason)``.  ``skip_reason`` is empty when nothing was wrong."""
        exec_id = str(row.get("execId") or "").strip()
        if exec_id and not self._remember(exec_id):
            return [], ""
        exec_type = str(row.get("execType") or "").strip()
        if exec_type.lower() != "trade":
            return [], f"skip {exec_type or 'unknown'} execution {exec_id or '(no id)'}"
        category = str(row.get("category") or "linear").strip().lower()
        if category != "linear":
            return [], f"skip {category} execution {exec_id}"
        symbol = str(row.get("symbol") or "")
        asset = asset_of(symbol)
        if asset is None:
            return [], f"skip {symbol or '(no symbol)'}: only BTC and ETH are forwarded"
        try:
            qty = float(row.get("execQty") or 0.0)
            price = float(row.get("execPrice") or 0.0)
        except (TypeError, ValueError):
            return [], f"skip {exec_id}: price or qty is not a number"
        side = str(row.get("side") or "").strip().lower()
        if qty <= 0 or price <= 0 or side not in ("buy", "sell"):
            return [], f"skip {exec_id}: side/qty/price is not a trade"
        ts = _exec_ts(row)
        delta = qty if side == "buy" else -qty
        old = float(self.pos.get(asset, 0.0))
        new = old + delta
        old_s, new_s = _sign(old), _sign(new)
        self.pos[asset] = 0.0 if new_s == 0 else new
        if old_s == 0 and new_s == 0:
            return [], ""
        tag = exec_id or f"{asset}-{ts}"
        if old_s == 0 and new_s != 0:
            return [self._event(tag, ts, asset, "open", new_s, price, abs(new) * price)], ""
        if old_s != 0 and new_s == 0:
            return [self._event(tag, ts, asset, "close", old_s, price, abs(old) * price)], ""
        if old_s == new_s:
            if abs(new) < abs(old):
                return [], f"skip partial reduce {asset} {abs(old):g} -> {abs(new):g}; the follower keeps the whole position"
            return [], f"skip add {asset}; the follower is already in this {_side_name(old_s)}"
        # Sign crossed zero: the fill both closed the old side and opened the other.
        closed_qty = abs(old)
        opened_qty = abs(new)
        return [
            self._event(f"{tag}:close", ts, asset, "close", old_s, price, closed_qty * price),
            self._event(f"{tag}:open", ts, asset, "open", new_s, price, opened_qty * price),
        ], ""

    def _event(self, event_id: str, ts: float, asset: str, action: str, sign: int, price: float,
               notional: float) -> dict[str, Any]:
        return {
            "leader_id": self.leader_id,
            "event_id": event_id,
            "ts": ts,
            "asset": asset,
            "action": action,
            "side": _side_name(sign),
            "price": price,
            "notional_quote": notional,
        }

    def _remember(self, exec_id: str) -> bool:
        if exec_id in self._seen_set:
            return False
        self._seen.append(exec_id)
        self._seen_set.add(exec_id)
        while len(self._seen) > _SEEN_MAX:
            self._seen_set.discard(self._seen.popleft())
        return True


def _exec_ts(row: dict[str, Any]) -> float:
    raw = row.get("execTime")
    try:
        ms = float(raw)
    except (TypeError, ValueError):
        return time.time()
    return ms / 1000.0 if ms > 1e12 else ms


def positions_from_body(body: dict[str, Any]) -> dict[str, float]:
    """Signed qty for BTC and ETH from ``GET /v5/position/list``.  Other symbols are ignored."""
    out = {asset: 0.0 for asset in ASSETS}
    result = body.get("result") if isinstance(body, dict) else None
    rows = result.get("list") if isinstance(result, dict) else None
    if not isinstance(rows, list):
        return out
    for row in rows:
        if not isinstance(row, dict):
            continue
        if str(row.get("category") or "linear").lower() not in ("linear", ""):
            continue
        asset = asset_of(str(row.get("symbol") or ""))
        if asset is None:
            continue
        try:
            size = float(row.get("size") or 0.0)
        except (TypeError, ValueError):
            continue
        side = str(row.get("side") or "").strip().lower()
        if size <= _FLAT or side not in ("buy", "sell"):
            continue
        signed = size if side == "buy" else -size
        out[asset] = out.get(asset, 0.0) + signed
    return out


def startup_opens(positions: dict[str, float], prices: dict[str, float], leader_id: str, now_s: float) -> list[dict[str, Any]]:
    """Open events for positions already on the account.  Only used when the owner opts in."""
    book = LeaderBook(leader_id)
    events = []
    for asset, qty in positions.items():
        if _sign(qty) == 0:
            continue
        price = float(prices.get(asset) or 0.0)
        if price <= 0:
            continue
        events.append(book._event(f"startup-{asset}-{_side_name(_sign(qty))}", now_s, asset, "open", _sign(qty), price, abs(qty) * price))
    return events


def is_stale(event: dict[str, Any], now_s: float, max_age_s: float) -> bool:
    try:
        ts = float(event.get("ts") or 0.0)
    except (TypeError, ValueError):
        return True
    return now_s - ts > max_age_s


class SignalOutbox:
    """Hold events while the bot is down.  Drop any whose fill is older than the copy book's limit."""

    def __init__(self, max_age_s: float) -> None:
        self.max_age_s = max_age_s
        self._q: deque[dict[str, Any]] = deque()

    def push(self, event: dict[str, Any]) -> None:
        self._q.append(event)

    def take_fresh(self, now_s: float) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        fresh: list[dict[str, Any]] = []
        dropped: list[dict[str, Any]] = []
        while self._q:
            event = self._q.popleft()
            if is_stale(event, now_s, self.max_age_s):
                dropped.append(event)
            else:
                fresh.append(event)
        return fresh, dropped


def parse_env_text(text: str) -> dict[str, str]:
    out: dict[str, str] = {}
    for line in text.splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#") or "=" not in stripped:
            continue
        key, value = stripped.split("=", 1)
        key = key.strip()
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in "\"'":
            value = value[1:-1]
        out[key] = value
    return out


def config_from_mapping(env: dict[str, str]) -> dict[str, Any]:
    """The bridge's own settings.  ``BYBIT_API_KEY`` (the bot's demo key) is never read."""
    if "BYBIT_API_KEY" in env or "BYBIT_API_SECRET" in env:
        log.warning("bridge.env contains BYBIT_API_KEY / BYBIT_API_SECRET; those are the bot's keys and are ignored")
    key = env.get("BYBIT_LEADER_API_KEY", "").strip()
    secret = env.get("BYBIT_LEADER_API_SECRET", "").strip()
    which = env.get("BYBIT_LEADER_ENV", "demo").strip().lower() or "demo"
    if which not in ENDPOINTS:
        raise SystemExit(f"BYBIT_LEADER_ENV must be demo, mainnet or eu (got {which!r})")
    if not key or not secret:
        raise SystemExit("bridge.env needs BYBIT_LEADER_API_KEY and BYBIT_LEADER_API_SECRET "
                         "(a read-only key of the leader account, not the bot's .env)")
    bot = env.get("BOT_URL", "http://127.0.0.1:8787").strip().rstrip("/") or "http://127.0.0.1:8787"
    try:
        max_age = float(env.get("BOT_MAX_SIGNAL_AGE_S", "3") or 3)
    except ValueError:
        max_age = 3.0
    flag = env.get("BRIDGE_COPY_EXISTING", "false").strip().lower()
    return {
        "api_key": key,
        "api_secret": secret,
        "env": which,
        "ws_url": ENDPOINTS[which][0],
        "rest_url": ENDPOINTS[which][1],
        "bot_url": bot,
        "leader_id": env.get("BYBIT_LEADER_ID", "bybit-leader").strip() or "bybit-leader",
        "max_signal_age_s": max(0.0, max_age),
        "copy_existing": flag in ("1", "true", "yes", "on"),
        "log_path": env.get("BRIDGE_LOG_PATH", "logs/bridge.log").strip() or "logs/bridge.log",
        "flip_gap_s": 0.75,
    }


def find_bridge_env() -> Path | None:
    candidates = [Path.cwd() / "bridge.env", Path(__file__).resolve().parents[2] / "bridge.env"]
    for path in candidates:
        if path.is_file():
            return path
    return None


def setup_logging(path: str) -> None:
    log.setLevel(logging.INFO)
    log.propagate = False
    if log.handlers:
        return
    fmt = logging.Formatter("%(asctime)s %(levelname)s %(message)s")
    console = logging.StreamHandler()
    console.setFormatter(fmt)
    log.addHandler(console)
    file_path = Path(path)
    file_path.parent.mkdir(parents=True, exist_ok=True)
    rotating = RotatingFileHandler(file_path, maxBytes=1_000_000, backupCount=3, encoding="utf-8")
    rotating.setFormatter(fmt)
    log.addHandler(rotating)


async def run_private_session(ws: Any, *, api_key: str, secret: str, now: Callable[[], float],
                              on_execution: Callable[[dict[str, Any]], Awaitable[None]]) -> str:
    """Authenticate, subscribe, read until the socket closes.

    Returns ``auth`` when Bybit rejects the key, otherwise ``closed``.
    """
    await ws.send(auth_message(api_key, secret, now()))
    authed = False
    last_ping = now()
    while True:
        if ping_due(last_ping, now()):
            await ws.send(ping_message())
            last_ping = now()
        msg = await ws.recv()
        if not isinstance(msg, dict):
            return "closed"
        op = str(msg.get("op") or "")
        if op == "auth":
            if not msg.get("success"):
                why = msg.get("ret_msg") or msg.get("retMsg") or "rejected"
                log.error("Bybit auth failed: %s. Check BYBIT_LEADER_ENV matches the key "
                          "(demo keys only work on stream-demo).", why)
                return "auth"
            authed = True
            log.info("Bybit private stream authenticated")
            await ws.send(subscribe_message())
            continue
        if op == "subscribe":
            if msg.get("success") is False:
                log.error("Bybit refused the execution.linear subscription: %s", msg.get("ret_msg") or msg)
                return "subscribe"
            log.info("subscribed to %s", EXEC_TOPIC)
            continue
        if op == "ping":
            await ws.send({"op": "pong"})
            continue
        if op == "pong":
            continue
        topic = str(msg.get("topic") or "")
        if authed and topic.startswith("execution"):
            rows = msg.get("data") or []
            if isinstance(rows, dict):
                rows = [rows]
            for row in rows:
                if isinstance(row, dict):
                    await on_execution(row)


async def run_forever(connect: Callable[[], Awaitable[Any]], *, api_key: str, secret: str,
                      now: Callable[[], float], sleep: Callable[[float], Awaitable[None]],
                      on_execution: Callable[[dict[str, Any]], Awaitable[None]],
                      on_connected: Callable[[], Awaitable[None]] | None = None,
                      max_attempts: int | None = None) -> None:
    """Connect, run one session, reconnect with backoff.  ``max_attempts`` stops tests."""
    attempt = 0
    while max_attempts is None or attempt < max_attempts:
        try:
            ws = await connect()
        except (OSError, TimeoutError, ConnectionError) as exc:
            log.warning("Bybit websocket connect failed: %s; retry in %.0fs", exc, backoff_s(attempt))
            await sleep(backoff_s(attempt))
            attempt += 1
            continue
        if on_connected is not None:
            try:
                await on_connected()
            except Exception as exc:  # noqa: BLE001
                log.warning("position sync failed: %s", exc)
        try:
            result = await run_private_session(ws, api_key=api_key, secret=secret, now=now, on_execution=on_execution)
        except (OSError, TimeoutError, ConnectionError) as exc:
            log.warning("Bybit websocket dropped: %s", exc)
            result = "closed"
        finally:
            close = getattr(ws, "close", None)
            if close is not None:
                try:
                    await close()
                except Exception:  # noqa: BLE001
                    pass
        if result == "auth":
            log.error("auth failed; reconnecting with backoff. No orders are sent by this bridge.")
        else:
            log.warning("Bybit private stream closed; reconnecting")
        await sleep(backoff_s(attempt))
        attempt += 1


def _flip_gap(prev: dict[str, Any] | None, event: dict[str, Any]) -> bool:
    return bool(prev and prev.get("action") == "close" and event.get("action") == "open"
                and prev.get("asset") == event.get("asset"))


async def deliver(outbox: SignalOutbox, events: list[dict[str, Any]], *, now: Callable[[], float],
                  post: Callable[[dict[str, Any]], Awaitable[bool]], sleep: Callable[[float], Awaitable[None]],
                  flip_gap_s: float) -> None:
    """POST events in order.  A flip's open waits so the bot can finish the close first.

    The copy book drops an open that arrives while the previous position is still closing, and it
    drops a fill older than ``copy_max_signal_age_s``.  A failed post stays queued.  A fill that
    has already aged out is dropped instead of being sent late.
    """
    for event in events:
        outbox.push(event)
    fresh, dropped = outbox.take_fresh(now())
    for event in dropped:
        log.warning("drop %s %s %s: fill is older than %.1fs (copy_max_signal_age_s)",
                    event.get("asset"), event.get("action"), event.get("event_id"), outbox.max_age_s)
    prev: dict[str, Any] | None = None
    for i, event in enumerate(fresh):
        if _flip_gap(prev, event):
            await sleep(flip_gap_s)
        try:
            ok = await post(event)
        except (OSError, TimeoutError, ConnectionError) as exc:
            log.warning("bot unreachable (%s); will retry %s if it is still fresh", exc, event.get("event_id"))
            ok = False
        if ok:
            log.info("sent %s %s %s @ %s", event.get("action"), event.get("side"), event.get("asset"), event.get("price"))
            prev = event
            continue
        for rest in fresh[i:]:
            outbox.push(rest)
        return


def rest_headers(api_key: str, secret: str, query: str, now_ms: int, recv_window: str = "5000") -> dict[str, str]:
    stamp = str(int(now_ms))
    return {
        "X-BAPI-API-KEY": api_key,
        "X-BAPI-TIMESTAMP": stamp,
        "X-BAPI-RECV-WINDOW": recv_window,
        "X-BAPI-SIGN": rest_signature(secret, stamp, api_key, recv_window, query),
    }


async def amain() -> None:
    path = find_bridge_env()
    if path is None:
        raise SystemExit("bridge.env not found. Copy bridge.env.example to bridge.env and fill in the leader key.")
    cfg = config_from_mapping(parse_env_text(path.read_text(encoding="utf-8")))
    setup_logging(cfg["log_path"])
    log.info("leader bridge %s -> %s (copy existing positions: %s). This process does not place orders.",
             cfg["env"], cfg["bot_url"], "yes" if cfg["copy_existing"] else "no")
    import aiohttp

    book = LeaderBook(cfg["leader_id"])
    outbox = SignalOutbox(cfg["max_signal_age_s"])
    query = "category=linear&settleCoin=USDT"

    async with aiohttp.ClientSession() as http:

        async def post(event: dict[str, Any]) -> bool:
            url = cfg["bot_url"] + "/api/basis/copy"
            try:
                async with http.post(url, json=event, timeout=aiohttp.ClientTimeout(total=5)) as resp:
                    if resp.status >= 400:
                        log.warning("bot replied %s to %s", resp.status, event.get("event_id"))
                        return False
                    return True
            except aiohttp.ClientError as exc:
                raise ConnectionError(str(exc)) from exc

        sent_existing = False

        async def sync_positions() -> None:
            nonlocal sent_existing
            headers = rest_headers(cfg["api_key"], cfg["api_secret"], query, int(time.time() * 1000))
            url = cfg["rest_url"] + "/v5/position/list?" + query
            async with http.get(url, headers=headers, timeout=aiohttp.ClientTimeout(total=10)) as resp:
                body = await resp.json(content_type=None)
            if not isinstance(body, dict) or body.get("retCode") not in (0, "0"):
                log.warning("position list refused: %s", body.get("retMsg") if isinstance(body, dict) else resp.status)
                return
            positions = positions_from_body(body)
            for note in book.reconcile(positions):
                log.warning(note)
            for asset, qty in positions.items():
                if abs(qty) <= _FLAT:
                    continue
                log.info("leader already has %s %s %.8g (not copied unless BRIDGE_COPY_EXISTING=true)",
                         "long" if qty > 0 else "short", asset, abs(qty))
            if cfg["copy_existing"] and not sent_existing:
                sent_existing = True
                prices: dict[str, float] = {}
                rows = (body.get("result") or {}).get("list") or []
                for row in rows:
                    asset = asset_of(str(row.get("symbol") or ""))
                    if asset is None:
                        continue
                    try:
                        prices[asset] = float(row.get("avgPrice") or 0.0)
                    except (TypeError, ValueError):
                        continue
                await deliver(outbox, startup_opens(positions, prices, cfg["leader_id"], time.time()),
                              now=time.time, post=post, sleep=asyncio.sleep, flip_gap_s=0.0)

        async def on_execution(row: dict[str, Any]) -> None:
            events, skip = book.apply(row)
            if skip:
                log.info(skip)
            if events:
                await deliver(outbox, events, now=time.time, post=post, sleep=asyncio.sleep,
                              flip_gap_s=cfg["flip_gap_s"])

        async def connect() -> Any:
            timeout = aiohttp.ClientTimeout(total=30, sock_connect=10)
            ws = await http.ws_connect(cfg["ws_url"], timeout=timeout, heartbeat=None)
            return _AiohttpSocket(ws)

        await run_forever(connect, api_key=cfg["api_key"], secret=cfg["api_secret"], now=time.time,
                          sleep=asyncio.sleep, on_execution=on_execution, on_connected=sync_positions)


class _AiohttpSocket:
    """The slice of a websocket this bridge uses.  Tests pass their own object with the same methods."""

    def __init__(self, ws: Any) -> None:
        self._ws = ws

    async def send(self, obj: dict[str, Any]) -> None:
        await self._ws.send_str(json.dumps(obj))

    async def recv(self) -> dict[str, Any] | None:
        import aiohttp
        try:
            msg = await asyncio.wait_for(self._ws.receive(), timeout=PING_EVERY_S)
        except asyncio.TimeoutError:
            return {"op": "pong"}  # idle: the session loop's ping check runs on the next iteration
        if msg.type in (aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.CLOSING, aiohttp.WSMsgType.ERROR):
            return None
        if msg.type != aiohttp.WSMsgType.TEXT:
            return {"op": "pong"}
        try:
            data = json.loads(msg.data)
        except json.JSONDecodeError:
            log.warning("skipped a non-JSON websocket frame")
            return {"op": "pong"}
        return data if isinstance(data, dict) else {"op": "pong"}

    async def close(self) -> None:
        await self._ws.close()


def main() -> None:
    try:
        asyncio.run(amain())
    except KeyboardInterrupt:
        log.info("leader bridge stopped")


if __name__ == "__main__":
    main()
