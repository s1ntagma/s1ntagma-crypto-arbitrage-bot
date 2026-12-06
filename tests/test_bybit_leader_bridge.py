"""Leader bridge: signatures, fill mapping, stale drops and reconnects.  No network."""
from __future__ import annotations

import hashlib
import hmac

import pytest

from latbot.bridge.bybit_leader import (
    ENDPOINTS,
    EXEC_TOPIC,
    LeaderBook,
    SignalOutbox,
    auth_message,
    backoff_s,
    config_from_mapping,
    deliver,
    is_stale,
    parse_env_text,
    ping_due,
    positions_from_body,
    rest_signature,
    run_forever,
    run_private_session,
    startup_opens,
    ws_signature,
)


def test_signatures_match_the_documented_hmac():
    expires = 1_662_350_400_000
    assert ws_signature("secret", expires) == hmac.new(
        b"secret", b"GET/realtime1662350400000", hashlib.sha256).hexdigest()
    frame = auth_message("key", "secret", now_s=expires / 1000 - 1)
    assert frame["op"] == "auth"
    assert frame["args"][0] == "key" and frame["args"][1] == expires
    assert frame["args"][2] == ws_signature("secret", expires)
    query = "category=linear&settleCoin=USDT"
    assert rest_signature("secret", "10", "key", "5000", query) == hmac.new(
        b"secret", b"10key5000" + query.encode(), hashlib.sha256).hexdigest()


def test_hosts_are_the_documented_ones():
    assert ENDPOINTS["demo"] == ("wss://stream-demo.bybit.com/v5/private", "https://api-demo.bybit.com")
    assert ENDPOINTS["mainnet"] == ("wss://stream.bybit.com/v5/private", "https://api.bybit.com")
    assert ENDPOINTS["eu"][0] == "wss://stream.bybit.eu/v5/private"
    assert ENDPOINTS["eu"][1] == "https://api.bybit.eu"


def test_env_file_uses_the_leader_key_and_ignores_the_bots_key():
    text = """
# leader account only
BYBIT_API_KEY=bot-key
BYBIT_API_SECRET=bot-secret
BYBIT_LEADER_API_KEY=leader-key
BYBIT_LEADER_API_SECRET=leader-secret
BYBIT_LEADER_ENV=demo
BOT_URL=http://127.0.0.1:8787
"""
    cfg = config_from_mapping(parse_env_text(text))
    assert cfg["api_key"] == "leader-key" and cfg["api_secret"] == "leader-secret"
    assert cfg["env"] == "demo" and cfg["bot_url"] == "http://127.0.0.1:8787"
    assert cfg["copy_existing"] is False and cfg["max_signal_age_s"] == 3.0
    with pytest.raises(SystemExit):
        config_from_mapping({"BYBIT_API_KEY": "bot-key", "BYBIT_API_SECRET": "bot-secret"})


def _fill(**over):
    row = {"execId": "e1", "execType": "Trade", "category": "linear", "symbol": "BTCUSDT",
           "side": "Buy", "execQty": "0.01", "execPrice": "100000", "execTime": "1700000000000"}
    row.update(over)
    return row


def test_open_close_partial_and_flip_become_copy_payloads():
    book = LeaderBook("acct-2")
    opened, skip = book.apply(_fill())
    assert skip == ""
    assert opened == [{
        "leader_id": "acct-2", "event_id": "e1", "ts": 1_700_000_000.0, "asset": "BTC",
        "action": "open", "side": "long", "price": 100000.0, "notional_quote": 1000.0,
    }]
    # the rest of the same position (a second partial, or an add) is not a new open
    more, skip = book.apply(_fill(execId="e2", execQty="0.02"))
    assert more == [] and "add" in skip
    reduced, skip = book.apply(_fill(execId="e3", side="Sell", execQty="0.01"))
    assert reduced == [] and "partial reduce" in skip
    closed, skip = book.apply(_fill(execId="e4", side="Sell", execQty="0.02"))
    assert skip == "" and closed[0]["action"] == "close" and closed[0]["side"] == "long"
    assert book.pos["BTC"] == 0.0
    # a sell through flat closes the long and opens the short
    book.apply(_fill(execId="e5", side="Buy", execQty="1", execPrice="10"))
    flipped, skip = book.apply(_fill(execId="e6", side="Sell", execQty="1.5", execPrice="10"))
    assert [e["action"] for e in flipped] == ["close", "open"]
    assert flipped[0]["event_id"] == "e6:close" and flipped[0]["notional_quote"] == pytest.approx(10.0)
    assert flipped[1]["side"] == "short" and flipped[1]["notional_quote"] == pytest.approx(5.0)
    assert book.pos["BTC"] == pytest.approx(-0.5)


def test_funding_non_linear_other_symbols_and_duplicate_exec_ids_are_ignored():
    book = LeaderBook()
    assert book.apply(_fill(execType="Funding"))[0] == []
    assert book.apply(_fill(execId="inv", category="inverse"))[0] == []
    events, skip = book.apply(_fill(execId="sol", symbol="SOLUSDT"))
    assert events == [] and "SOLUSDT" in skip
    book.apply(_fill(execId="once"))
    again, skip = book.apply(_fill(execId="once", execQty="5"))
    assert again == [] and skip == ""
    assert book.pos["BTC"] == pytest.approx(0.01)


def test_existing_positions_are_logged_into_the_tracker_and_only_copied_when_asked():
    body = {"retCode": 0, "result": {"list": [
        {"symbol": "BTCUSDT", "side": "Buy", "size": "0.2", "avgPrice": "50000", "category": "linear"},
        {"symbol": "ETHUSDT", "side": "Sell", "size": "1", "avgPrice": "3000", "category": "linear"},
        {"symbol": "SOLUSDT", "side": "Buy", "size": "10", "avgPrice": "100", "category": "linear"},
    ]}}
    positions = positions_from_body(body)
    assert positions["BTC"] == pytest.approx(0.2) and positions["ETH"] == pytest.approx(-1)
    book = LeaderBook()
    book.seed("BTC", positions["BTC"])
    book.seed("ETH", positions["ETH"])
    # a sell that flattens the seeded long is a close, not a fresh short
    closed, _ = book.apply(_fill(execId="flat", side="Sell", execQty="0.2", execPrice="50000"))
    assert closed[0]["action"] == "close" and closed[0]["side"] == "long"
    opens = startup_opens(positions, {"BTC": 50000.0, "ETH": 3000.0}, "acct-2", 10.0)
    assert {e["asset"] for e in opens} == {"BTC", "ETH"}
    assert all(e["action"] == "open" for e in opens)


def test_stale_signals_are_dropped_and_a_failed_post_is_retried_while_fresh():
    assert is_stale({"ts": 0.0}, now_s=10.0, max_age_s=3.0)
    box = SignalOutbox(3.0)
    sent: list[dict] = []

    async def post(event):
        if event["event_id"] == "down":
            raise ConnectionError("connection refused")
        sent.append(event)
        return True

    async def no_sleep(_s):
        return None

    fresh = {"leader_id": "a", "event_id": "down", "ts": 100.0, "asset": "BTC", "action": "open",
             "side": "long", "price": 1.0, "notional_quote": 1.0}
    stale = dict(fresh, event_id="old", ts=90.0)

    async def run():
        await deliver(box, [stale, fresh], now=lambda: 100.0, post=post, sleep=no_sleep, flip_gap_s=0.75)
        fresh["event_id"] = "up"
        await deliver(box, [], now=lambda: 101.0, post=post, sleep=no_sleep, flip_gap_s=0.75)

    import asyncio
    asyncio.run(run())
    assert [e["event_id"] for e in sent] == ["up"]


def test_a_flip_waits_between_the_close_and_the_open():
    box = SignalOutbox(3.0)
    order: list[str] = []
    gaps: list[float] = []

    async def post(event):
        order.append(event["action"])
        return True

    async def sleep(seconds):
        gaps.append(seconds)

    close = {"event_id": "c", "ts": 10.0, "asset": "ETH", "action": "close", "side": "long", "price": 1, "notional_quote": 1}
    open_ = {"event_id": "o", "ts": 10.0, "asset": "ETH", "action": "open", "side": "short", "price": 1, "notional_quote": 1}

    import asyncio
    asyncio.run(deliver(box, [close, open_], now=lambda: 10.5, post=post, sleep=sleep, flip_gap_s=0.75))
    assert order == ["close", "open"] and gaps == [0.75]


class _Sock:
    def __init__(self, clock, items):
        self.clock = clock
        self.items = list(items)
        self.sent: list[dict] = []

    async def send(self, obj):
        self.sent.append(obj)

    async def recv(self):
        if not self.items:
            return None
        item = self.items.pop(0)
        if isinstance(item, tuple) and item[0] == "advance":
            self.clock.t += item[1]
            return {"op": "pong"}
        return item

    async def close(self):
        return None


def test_reconnect_reauthenticates_and_pings():
    clock = type("C", (), {"t": 1_000.0})()
    failed = _Sock(clock, [{"op": "auth", "success": False, "ret_msg": "invalid key"}])
    live = _Sock(clock, [
        {"op": "auth", "success": True},
        {"op": "subscribe", "success": True},
        ("advance", 20),
        None,
    ])
    sockets = [failed, live]
    sleeps: list[float] = []

    async def connect():
        if not sockets:
            raise ConnectionError("no socket")
        sock = sockets.pop(0)
        if sock is failed and not hasattr(connect, "raised"):
            # first attempt cannot connect at all
            connect.raised = True
            raise ConnectionError("reset")
        return sock

    async def sleep(seconds):
        sleeps.append(seconds)

    async def ignore(_row):
        return None

    import asyncio
    asyncio.run(run_forever(
        connect, api_key="key", secret="secret", now=lambda: clock.t, sleep=sleep,
        on_execution=ignore, max_attempts=3))
    assert sleeps[0] == backoff_s(0) == 1.0
    assert any(m.get("op") == "auth" for m in live.sent)
    assert any(m.get("op") == "subscribe" and m.get("args") == [EXEC_TOPIC] for m in live.sent)
    assert any(m.get("op") == "ping" for m in live.sent)
    assert ping_due(0, 20)
    assert backoff_s(5) == 30.0


def test_session_reports_auth_failure_without_subscribing():
    clock = type("C", (), {"t": 1_000.0})()
    sock = _Sock(clock, [{"op": "auth", "success": False, "ret_msg": "bad sign"}])

    async def ignore(_row):
        return None

    import asyncio
    result = asyncio.run(run_private_session(
        sock, api_key="key", secret="secret", now=lambda: clock.t, on_execution=ignore))
    assert result == "auth"
    assert [m["op"] for m in sock.sent] == ["auth"]
