"""Tests for WebSocket streaming — event parsing, auto-ACK, ping/pong."""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import random
import socket
import threading
import time
from datetime import UTC, datetime
from http import HTTPStatus

import pytest
import websockets
import websockets.asyncio.server

from tektii.models import (
    BacktestCompleteEvent,
    CandleEvent,
    ErrorEvent,
    OrderEvent,
    UnknownEvent,
)
from tektii.stream import AsyncEventStream, SyncEventStream


async def _run_ws_server(handler, port: int = 0):
    """Start a WebSocket server on a random port, return (server, url)."""
    server = await websockets.asyncio.server.serve(handler, "127.0.0.1", port)
    host, actual_port = list(server.sockets)[0].getsockname()
    url = f"ws://{host}:{actual_port}"
    return server, url


# ---------------------------------------------------------------------------
# Authentication
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(("api_key", "expected"), [("test-key", "Bearer test-key"), (None, None)])
@pytest.mark.parametrize("stream_cls", [AsyncEventStream, SyncEventStream])
async def test_api_key_sent_on_websocket_handshake(stream_cls, api_key, expected) -> None:
    """The handshake carries the API key as a bearer token, and nothing without one."""
    received: list[str | None] = []

    async def handler(ws):
        received.append(ws.request.headers.get("Authorization"))
        await ws.close()

    server, url = await _run_ws_server(handler)
    stream = stream_cls(ws_url=url, api_key=api_key, reconnect=False)

    def drain_sync() -> None:
        with stream:
            list(stream)

    try:
        if isinstance(stream, SyncEventStream):
            await asyncio.to_thread(drain_sync)
        else:
            async with stream:
                assert [event async for event in stream] == []
    finally:
        server.close()
        await server.wait_closed()

    assert received == [expected]


# ---------------------------------------------------------------------------
# Event parsing
# ---------------------------------------------------------------------------


async def test_candle_event_parsed() -> None:
    candle_msg = json.dumps(
        {
            "type": "candle",
            "timestamp": "2025-01-15T10:30:00Z",
            "bar": {
                "symbol": "AAPL",
                "provider": "mock",
                "timeframe": "1m",
                "timestamp": "2025-01-15T10:30:00Z",
                "open": "150.00",
                "high": "150.50",
                "low": "149.90",
                "close": "150.25",
                "volume": "1000",
            },
        }
    )

    async def handler(ws):
        await ws.send(candle_msg)
        await ws.close()

    server, url = await _run_ws_server(handler)
    events = []
    try:
        stream = AsyncEventStream(ws_url=url, reconnect=False)
        async with stream:
            async for event in stream:
                events.append(event)
    finally:
        server.close()
        await server.wait_closed()

    assert len(events) == 1
    assert isinstance(events[0], CandleEvent)
    assert events[0].bar.symbol == "AAPL"


async def test_order_event_parsed() -> None:
    order_msg = json.dumps(
        {
            "type": "order",
            "event": "ORDER_FILLED",
            "timestamp": "2025-01-15T10:30:00Z",
            "order": {
                "id": "ord_1",
                "symbol": "AAPL",
                "side": "BUY",
                "order_type": "MARKET",
                "quantity": "1",
                "filled_quantity": "1",
                "remaining_quantity": "0",
                "status": "FILLED",
                "time_in_force": "GTC",
                "created_at": "2025-01-15T10:30:00Z",
                "updated_at": "2025-01-15T10:30:01Z",
            },
        }
    )

    async def handler(ws):
        await ws.send(order_msg)
        await ws.close()

    server, url = await _run_ws_server(handler)
    events = []
    try:
        stream = AsyncEventStream(ws_url=url, reconnect=False)
        async with stream:
            async for event in stream:
                events.append(event)
    finally:
        server.close()
        await server.wait_closed()

    assert len(events) == 1
    assert isinstance(events[0], OrderEvent)
    assert events[0].event == "ORDER_FILLED"


# ---------------------------------------------------------------------------
# Ping/pong — pings should be handled internally, not yielded
# ---------------------------------------------------------------------------


async def test_ping_handled_internally() -> None:
    """Ping messages should not be yielded; pong should be sent back."""
    pong_received = asyncio.Event()

    async def handler(ws):
        # Send a ping
        await ws.send(json.dumps({"type": "ping", "timestamp": "2025-01-15T10:30:00Z"}))
        # Wait for pong
        raw = await ws.recv()
        msg = json.loads(raw)
        if msg.get("type") == "pong":
            pong_received.set()
        # Send a real event then close
        await ws.send(
            json.dumps(
                {
                    "type": "error",
                    "code": "INTERNAL_ERROR",
                    "message": "test",
                    "timestamp": "2025-01-15T10:30:00Z",
                }
            )
        )
        await ws.close()

    server, url = await _run_ws_server(handler)
    events = []
    try:
        stream = AsyncEventStream(ws_url=url, reconnect=False)
        async with stream:
            async for event in stream:
                events.append(event)
    finally:
        server.close()
        await server.wait_closed()

    # Ping should NOT appear in events
    assert len(events) == 1
    assert isinstance(events[0], ErrorEvent)
    # But pong should have been sent
    assert pong_received.is_set()


# ---------------------------------------------------------------------------
# Auto-ACK
# ---------------------------------------------------------------------------


async def test_auto_ack_sends_after_processing() -> None:
    """Events carrying an event_id should be ACKed after the user processes them."""
    received_acks: list[dict] = []

    async def handler(ws):
        # Send event with event_id
        await ws.send(
            json.dumps(
                {
                    "type": "candle",
                    "timestamp": "2025-01-15T10:30:00Z",
                    "event_id": "evt_001",
                    "bar": {
                        "symbol": "AAPL",
                        "provider": "tektii",
                        "timeframe": "1m",
                        "timestamp": "2025-01-15T10:30:00Z",
                        "open": "150.00",
                        "high": "150.50",
                        "low": "149.90",
                        "close": "150.25",
                        "volume": "1000",
                    },
                }
            )
        )
        # Send a second event to trigger the ACK for the first
        await ws.send(
            json.dumps(
                {
                    "type": "candle",
                    "timestamp": "2025-01-15T10:30:01Z",
                    "event_id": "evt_002",
                    "bar": {
                        "symbol": "AAPL",
                        "provider": "tektii",
                        "timeframe": "1m",
                        "timestamp": "2025-01-15T10:30:01Z",
                        "open": "150.25",
                        "high": "150.75",
                        "low": "150.10",
                        "close": "150.50",
                        "volume": "800",
                    },
                }
            )
        )

        # Collect ACK messages
        try:
            while True:
                raw = await asyncio.wait_for(ws.recv(), timeout=2.0)
                msg = json.loads(raw)
                if msg.get("type") == "event_ack":
                    received_acks.append(msg)
        except (TimeoutError, websockets.exceptions.ConnectionClosed):
            pass

    server, url = await _run_ws_server(handler)
    events = []
    try:
        stream = AsyncEventStream(ws_url=url, reconnect=False)
        async with stream:
            async for event in stream:
                events.append(event)
                if len(events) >= 2:
                    await stream.close()
    finally:
        server.close()
        await server.wait_closed()

    assert len(events) == 2
    # At least the first event should have been ACK'd
    assert len(received_acks) >= 1
    assert received_acks[0]["events_processed"] == ["evt_001"]


async def test_auto_ack_unblocks_backtest_engine() -> None:
    """Regression: the auto-ACK must fire *immediately* after the user's
    ``async for`` body runs, not when the next raw message arrives.

    The Tektii backtest engine waits for ACK_N before sending event N+1.
    If the SDK defers the ACK until event N+1 arrives, both sides deadlock.
    """
    order = []

    async def handler(ws):
        # Send event 1 with event_id
        await ws.send(
            json.dumps(
                {
                    "type": "candle",
                    "timestamp": "2025-01-15T10:30:00Z",
                    "event_id": "evt_bt_001",
                    "bar": {
                        "symbol": "AAPL",
                        "provider": "tektii",
                        "timeframe": "1m",
                        "timestamp": "2025-01-15T10:30:00Z",
                        "open": "150.00",
                        "high": "150.50",
                        "low": "149.90",
                        "close": "150.25",
                        "volume": "1000",
                    },
                }
            )
        )
        # Block until we see the ACK for event 1. This is the backtest
        # engine's "don't advance time until strategy acknowledges" contract.
        raw = await asyncio.wait_for(ws.recv(), timeout=3.0)
        msg = json.loads(raw)
        assert msg.get("type") == "event_ack"
        assert msg.get("events_processed") == ["evt_bt_001"]
        order.append("ack_received")
        # Now send event 2
        await ws.send(
            json.dumps(
                {
                    "type": "candle",
                    "timestamp": "2025-01-15T10:30:01Z",
                    "event_id": "evt_bt_002",
                    "bar": {
                        "symbol": "AAPL",
                        "provider": "tektii",
                        "timeframe": "1m",
                        "timestamp": "2025-01-15T10:30:01Z",
                        "open": "150.25",
                        "high": "150.75",
                        "low": "150.10",
                        "close": "150.50",
                        "volume": "800",
                    },
                }
            )
        )
        # Wait for ACK 2 then close
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(ws.recv(), timeout=3.0)
        await ws.close()

    server, url = await _run_ws_server(handler)
    events = []
    try:
        stream = AsyncEventStream(ws_url=url, reconnect=False)
        async with stream:
            async for event in stream:
                events.append(event)
                order.append(f"processed_{event.event_id}")
    finally:
        server.close()
        await server.wait_closed()

    assert len(events) == 2
    # Critical ordering: event 1 processed → ack received → event 2 processed.
    assert order == ["processed_evt_bt_001", "ack_received", "processed_evt_bt_002"]


async def test_ack_without_event_id_one_per_yielded_event() -> None:
    """Each yielded event without ``event_id`` must produce its own ACK frame."""
    received_acks: list[dict] = []

    async def handler(ws):
        for i in range(3):
            await ws.send(
                json.dumps(
                    {
                        "type": "candle",
                        "timestamp": f"2025-01-15T10:30:0{i}Z",
                        "bar": {
                            "symbol": "AAPL",
                            "provider": "mock",
                            "timeframe": "1m",
                            "timestamp": f"2025-01-15T10:30:0{i}Z",
                            "open": "150.00",
                            "high": "150.50",
                            "low": "149.90",
                            "close": str(150 + i),
                            "volume": "1000",
                        },
                    }
                )
            )
        try:
            while len(received_acks) < 3:
                raw = await asyncio.wait_for(ws.recv(), timeout=2.0)
                msg = json.loads(raw)
                if msg.get("type") == "event_ack":
                    received_acks.append(msg)
        except (TimeoutError, websockets.exceptions.ConnectionClosed):
            pass
        await ws.close()

    server, url = await _run_ws_server(handler)
    events = []
    try:
        stream = AsyncEventStream(ws_url=url, reconnect=False)
        async with stream:
            async for event in stream:
                events.append(event)
    finally:
        server.close()
        await server.wait_closed()

    assert len(events) == 3
    assert len(received_acks) == 3
    for ack in received_acks:
        assert ack["events_processed"] == []


async def test_ack_without_event_id_sends_empty_list() -> None:
    """Events without event_id (gateway sidecar / live / mock) must still
    trigger an ACK frame with ``events_processed: []``.

    The Tektii backtest gateway strips ``event_id`` from the wire-format
    ``WsMessage`` and relies on auto-correlation: any strategy ACK drains
    every engine event already broadcast. Live/mock gateways ignore the
    frame because they do not register an ACK bridge. Either way, the SDK
    sends one ACK per yielded event.
    """
    received_acks: list[dict] = []

    async def handler(ws):
        # Send event WITHOUT event_id
        await ws.send(
            json.dumps(
                {
                    "type": "candle",
                    "timestamp": "2025-01-15T10:30:00Z",
                    "bar": {
                        "symbol": "AAPL",
                        "provider": "mock",
                        "timeframe": "1m",
                        "timestamp": "2025-01-15T10:30:00Z",
                        "open": "150.00",
                        "high": "150.50",
                        "low": "149.90",
                        "close": "150.25",
                        "volume": "1000",
                    },
                }
            )
        )
        # Wait for the ACK, then close server-side so the trailing ACK
        # path runs on the client (rather than the user breaking out, which
        # would short-circuit close before the iterator resumes).
        try:
            raw = await asyncio.wait_for(ws.recv(), timeout=2.0)
            msg = json.loads(raw)
            if msg.get("type") == "event_ack":
                received_acks.append(msg)
        except (TimeoutError, websockets.exceptions.ConnectionClosed):
            pass
        await ws.close()

    server, url = await _run_ws_server(handler)
    events = []
    try:
        stream = AsyncEventStream(ws_url=url, reconnect=False)
        async with stream:
            async for event in stream:
                events.append(event)
    finally:
        server.close()
        await server.wait_closed()

    assert len(events) == 1
    assert len(received_acks) == 1
    assert received_acks[0]["events_processed"] == []


# ---------------------------------------------------------------------------
# Tolerant parsing — an unparseable frame is surfaced as an ``UnknownEvent``
# and must still be acked when an event_id can be recovered from it, per the
# gateway's strict event-id ACK contract.
# ---------------------------------------------------------------------------


async def test_unrecognised_event_type_yielded_as_unknown_event_and_acked() -> None:
    """A frame that parses as JSON but fails pydantic validation (unknown
    ``type``) is surfaced to the user as an ``UnknownEvent`` rather than
    silently skipped, and must still produce an ack naming its ``event_id`` —
    otherwise a schema mismatch (e.g. an SDK older than a new event type)
    starves the backtest engine, which requires every frame it sent to be
    acked.
    """
    received: list[dict] = []

    async def handler(ws):
        await ws.send(
            json.dumps(
                {
                    "type": "some_future_event_type",
                    "event_id": "evt_bogus_001",
                    "timestamp": "2025-01-15T10:30:00Z",
                }
            )
        )
        with contextlib.suppress(TimeoutError, websockets.exceptions.ConnectionClosed):
            raw = await asyncio.wait_for(ws.recv(), timeout=2.0)
            received.append(json.loads(raw))
        await ws.close()

    server, url = await _run_ws_server(handler)
    events = []
    try:
        stream = AsyncEventStream(ws_url=url, reconnect=False)
        async with stream:
            async for event in stream:
                events.append(event)
    finally:
        server.close()
        await server.wait_closed()

    assert len(events) == 1
    assert isinstance(events[0], UnknownEvent)
    assert events[0].event_id == "evt_bogus_001"
    assert "some_future_event_type" in events[0].raw_payload
    assert events[0].error
    acks = [m for m in received if m.get("type") == "event_ack"]
    assert len(acks) == 1
    assert acks[0]["events_processed"] == ["evt_bogus_001"]


async def test_unrecognised_event_type_without_event_id_acks_empty_list() -> None:
    """An unrecognised event with no ``event_id`` is still yielded as an
    ``UnknownEvent`` and acked with an empty ``events_processed`` list —
    the same contract as any other id-less event, releasing nothing.
    """
    received: list[dict] = []

    async def handler(ws):
        await ws.send(
            json.dumps(
                {
                    "type": "some_future_event_type",
                    "timestamp": "2025-01-15T10:30:00Z",
                }
            )
        )
        await ws.send(json.dumps(_sample_candle("evt_after_bogus")))
        with contextlib.suppress(TimeoutError, websockets.exceptions.ConnectionClosed):
            while True:
                raw = await asyncio.wait_for(ws.recv(), timeout=1.0)
                received.append(json.loads(raw))
        await ws.close()

    server, url = await _run_ws_server(handler)
    events = []
    try:
        stream = AsyncEventStream(ws_url=url, reconnect=False)
        async with stream:
            async for event in stream:
                events.append(event)
    finally:
        server.close()
        await server.wait_closed()

    # The bad frame is surfaced, and the stream survives it — the following
    # candle still arrives.
    assert len(events) == 2
    assert isinstance(events[0], UnknownEvent)
    assert events[0].event_id is None
    assert isinstance(events[1], CandleEvent)
    acks = [m["events_processed"] for m in received if m.get("type") == "event_ack"]
    assert acks == [[], ["evt_after_bogus"]]


async def test_malformed_json_with_recoverable_event_id_still_acked() -> None:
    """A frame that fails JSON parsing entirely but still carries a
    recognisable ``event_id`` key is yielded as an ``UnknownEvent`` and must
    produce a best-effort ack naming it.
    """
    received: list[dict] = []

    async def handler(ws):
        await ws.send('{"type": "candle", "event_id": "evt_malformed_001", "bar": {')
        with contextlib.suppress(TimeoutError, websockets.exceptions.ConnectionClosed):
            raw = await asyncio.wait_for(ws.recv(), timeout=2.0)
            received.append(json.loads(raw))
        await ws.close()

    server, url = await _run_ws_server(handler)
    events = []
    try:
        stream = AsyncEventStream(ws_url=url, reconnect=False)
        async with stream:
            async for event in stream:
                events.append(event)
    finally:
        server.close()
        await server.wait_closed()

    assert len(events) == 1
    assert isinstance(events[0], UnknownEvent)
    assert events[0].event_id == "evt_malformed_001"
    assert events[0].raw_payload.startswith('{"type": "candle"')
    acks = [m for m in received if m.get("type") == "event_ack"]
    assert len(acks) == 1
    assert acks[0]["events_processed"] == ["evt_malformed_001"]


async def test_malformed_json_bytes_frame_with_recoverable_event_id_still_acked() -> None:
    """Same as above, but sent as a binary WebSocket frame (``bytes``), not
    text — ``websockets`` can deliver either, and the recovery regex must
    decode bytes before matching rather than raising ``TypeError``.
    """
    received: list[dict] = []

    async def handler(ws):
        await ws.send(b'{"type": "candle", "event_id": "evt_malformed_bytes_001", "bar": {')
        with contextlib.suppress(TimeoutError, websockets.exceptions.ConnectionClosed):
            raw = await asyncio.wait_for(ws.recv(), timeout=2.0)
            received.append(json.loads(raw))
        await ws.close()

    server, url = await _run_ws_server(handler)
    events = []
    try:
        stream = AsyncEventStream(ws_url=url, reconnect=False)
        async with stream:
            async for event in stream:
                events.append(event)
    finally:
        server.close()
        await server.wait_closed()

    assert len(events) == 1
    assert isinstance(events[0], UnknownEvent)
    assert events[0].event_id == "evt_malformed_bytes_001"
    # The binary frame is decoded for the user, not handed back as bytes.
    assert events[0].raw_payload.startswith('{"type": "candle"')
    acks = [m for m in received if m.get("type") == "event_ack"]
    assert len(acks) == 1
    assert acks[0]["events_processed"] == ["evt_malformed_bytes_001"]


async def test_malformed_json_without_recoverable_event_id_acks_empty_list() -> None:
    """Malformed JSON with no recoverable ``event_id`` must not crash, and is
    acked with an empty ``events_processed`` list — releasing nothing.
    """
    received: list[dict] = []

    async def handler(ws):
        await ws.send("{not json at all")
        await ws.send(json.dumps(_sample_candle("evt_after_malformed")))
        with contextlib.suppress(TimeoutError, websockets.exceptions.ConnectionClosed):
            while True:
                raw = await asyncio.wait_for(ws.recv(), timeout=1.0)
                received.append(json.loads(raw))
        await ws.close()

    server, url = await _run_ws_server(handler)
    events = []
    try:
        stream = AsyncEventStream(ws_url=url, reconnect=False)
        async with stream:
            async for event in stream:
                events.append(event)
    finally:
        server.close()
        await server.wait_closed()

    assert len(events) == 2
    assert isinstance(events[0], UnknownEvent)
    assert events[0].raw_payload == "{not json at all"
    assert isinstance(events[1], CandleEvent)
    acks = [m["events_processed"] for m in received if m.get("type") == "event_ack"]
    assert acks == [[], ["evt_after_malformed"]]


async def test_order_event_missing_required_field_yielded_as_unknown_event() -> None:
    """A frame whose ``type`` is recognised but whose payload fails validation
    (an ``order`` missing a required field) reaches the user as an
    ``UnknownEvent``, not a silent skip. Without this, a strategy author with
    no logging configured cannot tell a schema mismatch apart from "the event
    never fired".
    """
    bad_order = {
        "type": "order",
        "event": "ORDER_FILLED",
        "timestamp": "2025-01-15T10:30:00Z",
        "event_id": "evt_bad_order_001",
        "order": {
            # ``id`` and several other required fields are missing.
            "symbol": "AAPL",
            "side": "BUY",
        },
    }

    async def handler(ws):
        await ws.send(json.dumps(bad_order))
        with contextlib.suppress(TimeoutError, websockets.exceptions.ConnectionClosed):
            await asyncio.wait_for(ws.recv(), timeout=2.0)
        await ws.close()

    server, url = await _run_ws_server(handler)
    events = []
    try:
        stream = AsyncEventStream(ws_url=url, reconnect=False)
        async with stream:
            async for event in stream:
                events.append(event)
    finally:
        server.close()
        await server.wait_closed()

    assert len(events) == 1
    event = events[0]
    assert isinstance(event, UnknownEvent)
    assert event.event_id == "evt_bad_order_001"
    assert json.loads(event.raw_payload) == bad_order
    # Non-empty so a user can debug from the event alone; the exact wording is
    # Pydantic's, so don't assert on it.
    assert event.error


async def test_json_that_is_not_an_object_yielded_as_unknown_event() -> None:
    """A frame that is valid JSON but not an object (``null``, ``[]``, a bare
    number) has no ``type`` to discriminate on — it must still surface as an
    ``UnknownEvent`` rather than escaping as a ``ValidationError``.
    """

    async def handler(ws):
        await ws.send("null")
        await ws.send("[]")
        await ws.send(json.dumps(_sample_candle("evt_after_scalar")))
        with contextlib.suppress(TimeoutError, websockets.exceptions.ConnectionClosed):
            while True:
                await asyncio.wait_for(ws.recv(), timeout=1.0)
        await ws.close()

    server, url = await _run_ws_server(handler)
    events = []
    try:
        stream = AsyncEventStream(ws_url=url, reconnect=False)
        async with stream:
            async for event in stream:
                events.append(event)
    finally:
        server.close()
        await server.wait_closed()

    assert len(events) == 3
    assert [type(e) for e in events] == [UnknownEvent, UnknownEvent, CandleEvent]
    assert [e.raw_payload for e in events[:2]] == ["null", "[]"]


async def test_invalid_utf8_binary_frame_yielded_as_unknown_event() -> None:
    """A binary frame carrying invalid UTF-8 raises ``UnicodeDecodeError`` out
    of ``json.loads`` — not a ``JSONDecodeError``. It must be tolerated like
    any other unparseable frame, not kill the iterator.
    """

    async def handler(ws):
        # Not a UTF-16 BOM (which ``json`` would sniff and decode) — genuinely
        # invalid UTF-8, which raises ``UnicodeDecodeError`` inside json.loads.
        await ws.send(b"\x80\x81 not utf-8")
        await ws.send(json.dumps(_sample_candle("evt_after_bad_utf8")))
        with contextlib.suppress(TimeoutError, websockets.exceptions.ConnectionClosed):
            while True:
                await asyncio.wait_for(ws.recv(), timeout=1.0)
        await ws.close()

    server, url = await _run_ws_server(handler)
    events = []
    try:
        stream = AsyncEventStream(ws_url=url, reconnect=False)
        async with stream:
            async for event in stream:
                events.append(event)
    finally:
        server.close()
        await server.wait_closed()

    assert len(events) == 2
    assert isinstance(events[0], UnknownEvent)
    assert isinstance(events[1], CandleEvent)


async def test_unknown_event_ack_withheld_until_user_body_runs() -> None:
    """The ack for an ``UnknownEvent`` must fire *after* the user's loop body,
    like every other event.

    Previously a dropped frame was acked inline, before (indeed instead of)
    reaching the user. Routing it through the normal yield path moves the ack
    behind the user's body — the guarantee the backtest engine's
    "advance on ack" contract depends on.
    """
    order: list[str] = []

    async def handler(ws):
        await ws.send(
            json.dumps(
                {
                    "type": "some_future_event_type",
                    "event_id": "evt_unknown_order_001",
                    "timestamp": "2025-01-15T10:30:00Z",
                }
            )
        )
        with contextlib.suppress(TimeoutError, websockets.exceptions.ConnectionClosed):
            raw = await asyncio.wait_for(ws.recv(), timeout=3.0)
            if json.loads(raw).get("type") == "event_ack":
                order.append("ack_received")
        await ws.close()

    server, url = await _run_ws_server(handler)
    try:
        stream = AsyncEventStream(ws_url=url, reconnect=False)
        async with stream:
            async for event in stream:
                assert isinstance(event, UnknownEvent)
                order.append("body_start")
                # Long enough that a premature ack would land mid-body.
                await asyncio.sleep(0.1)
                order.append("body_end")
    finally:
        server.close()
        await server.wait_closed()

    assert order == ["body_start", "body_end", "ack_received"]


async def test_unparseable_frame_logs_at_error_level(caplog) -> None:
    """The drop path logs at ``error``, not ``warning`` — a schema mismatch
    silently eating events is a defect, not routine noise.
    """

    async def handler(ws):
        await ws.send("{not json at all")
        await ws.send(json.dumps({"type": "no_such_type", "timestamp": "2025-01-15T10:30:00Z"}))
        await ws.close()

    server, url = await _run_ws_server(handler)
    try:
        with caplog.at_level(logging.ERROR, logger="tektii.stream"):
            stream = AsyncEventStream(ws_url=url, reconnect=False)
            async with stream:
                async for _event in stream:
                    pass
    finally:
        server.close()
        await server.wait_closed()

    errors = [r for r in caplog.records if r.levelno == logging.ERROR]
    assert len(errors) == 2


# ---------------------------------------------------------------------------
# Multiple events in sequence
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# SyncEventStream — background-thread wrapper, ACK timing, manual ACK
# ---------------------------------------------------------------------------


def _sample_candle(event_id: str, close: str = "150.25") -> dict:
    return {
        "type": "candle",
        "timestamp": "2025-01-15T10:30:00Z",
        "event_id": event_id,
        "bar": {
            "symbol": "AAPL",
            "provider": "tektii",
            "timeframe": "1m",
            "timestamp": "2025-01-15T10:30:00Z",
            "open": "150.00",
            "high": "150.50",
            "low": "149.90",
            "close": close,
            "volume": "1000",
        },
    }


async def test_sync_stream_auto_ack_after_processing() -> None:
    """Regression: SyncEventStream must ACK *after* the user's for-body runs,
    not before.

    Previously the background consumer auto-ACKed on the async side, firing
    the ACK before the sync user had processed the event — breaking the
    backtest engine's "advance time on ACK" contract.
    """
    received_acks: list[dict] = []

    async def handler(ws):
        await ws.send(json.dumps(_sample_candle("evt_sync_001")))
        # Wait for the ACK, then send a second event so the ACK isn't lost
        # to connection close.
        try:
            while True:
                raw = await asyncio.wait_for(ws.recv(), timeout=3.0)
                msg = json.loads(raw)
                if msg.get("type") == "event_ack":
                    received_acks.append(msg)
                    break
        except (TimeoutError, websockets.exceptions.ConnectionClosed):
            pass
        await ws.send(json.dumps(_sample_candle("evt_sync_002", close="150.50")))
        # Let client close
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(ws.wait_closed(), timeout=2.0)

    server, url = await _run_ws_server(handler)

    def run_sync_iter() -> list[CandleEvent]:
        stream = SyncEventStream(ws_url=url, reconnect=False)
        collected: list[CandleEvent] = []
        with stream:
            for event in stream:
                collected.append(event)  # type: ignore[arg-type]
                if len(collected) >= 2:
                    break
        return collected

    try:
        events = await asyncio.to_thread(run_sync_iter)
    finally:
        server.close()
        await server.wait_closed()

    assert len(events) == 2
    assert len(received_acks) >= 1
    assert received_acks[0]["events_processed"] == ["evt_sync_001"]


async def test_sync_stream_ack_withheld_until_user_body_runs() -> None:
    """No ACK may reach the server while the user's for-body is still running.

    The engine advances simulated time on the ACK, so an early one lets the
    market move before the strategy has acted on the event.
    """
    ack_received = threading.Event()

    async def handler(ws):
        await ws.send(json.dumps(_sample_candle("evt_sync_held")))
        with contextlib.suppress(websockets.exceptions.ConnectionClosed):
            async for raw in ws:
                if json.loads(raw).get("type") == "event_ack":
                    ack_received.set()

    server, url = await _run_ws_server(handler)

    def run_sync_iter() -> bool:
        with SyncEventStream(ws_url=url, reconnect=False) as stream:
            for _event in stream:
                acked_during_body = ack_received.wait(timeout=0.3)
                break
        return acked_during_body

    try:
        acked_during_body = await asyncio.to_thread(run_sync_iter)
        acked_after_body = await asyncio.to_thread(ack_received.wait, 3.0)
    finally:
        server.close()
        await server.wait_closed()

    assert not acked_during_body
    assert acked_after_body


async def test_sync_stream_context_manager_returns_the_stream() -> None:
    """``with SyncEventStream(...) as stream`` binds the stream itself."""

    async def handler(ws):
        await ws.close()

    server, url = await _run_ws_server(handler)

    def enter() -> bool:
        stream = SyncEventStream(ws_url=url, reconnect=False)
        with stream as entered:
            return entered is stream

    try:
        assert await asyncio.to_thread(enter)
    finally:
        server.close()
        await server.wait_closed()


async def test_sync_stream_ack_without_event_id_sends_empty_list() -> None:
    """SyncEventStream must ACK every yielded event, including those without
    ``event_id`` — same contract as the async path. The frame carries an
    empty ``events_processed`` list when ``event_id`` is absent.
    """
    received_messages: list[dict] = []

    async def handler(ws):
        await ws.send(
            json.dumps(
                {
                    "type": "candle",
                    "timestamp": "2025-01-15T10:30:00Z",
                    "bar": {
                        "symbol": "AAPL",
                        "provider": "mock",
                        "timeframe": "1m",
                        "timestamp": "2025-01-15T10:30:00Z",
                        "open": "150.00",
                        "high": "150.50",
                        "low": "149.90",
                        "close": "150.25",
                        "volume": "1000",
                    },
                }
            )
        )
        with contextlib.suppress(TimeoutError, websockets.exceptions.ConnectionClosed):
            raw = await asyncio.wait_for(ws.recv(), timeout=2.0)
            received_messages.append(json.loads(raw))
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(ws.wait_closed(), timeout=1.0)

    server, url = await _run_ws_server(handler)

    def run_sync_iter() -> int:
        stream = SyncEventStream(ws_url=url, reconnect=False)
        count = 0
        with stream:
            for _event in stream:
                count += 1
                break
        return count

    try:
        count = await asyncio.to_thread(run_sync_iter)
    finally:
        server.close()
        await server.wait_closed()

    assert count == 1
    acks = [m for m in received_messages if m.get("type") == "event_ack"]
    assert len(acks) == 1
    assert acks[0]["events_processed"] == []


async def test_sync_stream_yields_unknown_event_and_acks_it() -> None:
    """The sync wrapper surfaces an unparseable frame as an ``UnknownEvent``
    too, and acks its recovered ``event_id`` after the for-body runs.
    """
    received_messages: list[dict] = []

    async def handler(ws):
        await ws.send(
            json.dumps(
                {
                    "type": "some_future_event_type",
                    "event_id": "evt_sync_unknown_001",
                    "timestamp": "2025-01-15T10:30:00Z",
                }
            )
        )
        with contextlib.suppress(TimeoutError, websockets.exceptions.ConnectionClosed):
            raw = await asyncio.wait_for(ws.recv(), timeout=2.0)
            received_messages.append(json.loads(raw))
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(ws.wait_closed(), timeout=1.0)

    server, url = await _run_ws_server(handler)

    def run_sync_iter() -> list:
        stream = SyncEventStream(ws_url=url, reconnect=False)
        collected: list = []
        with stream:
            for event in stream:
                collected.append(event)
                break
        return collected

    try:
        events = await asyncio.to_thread(run_sync_iter)
    finally:
        server.close()
        await server.wait_closed()

    assert len(events) == 1
    assert isinstance(events[0], UnknownEvent)
    assert events[0].event_id == "evt_sync_unknown_001"
    acks = [m for m in received_messages if m.get("type") == "event_ack"]
    assert len(acks) == 1
    assert acks[0]["events_processed"] == ["evt_sync_unknown_001"]


async def test_trailing_ack_flushed_on_clean_close() -> None:
    """Regression: when the server closes cleanly with a pending ACK, the
    client should attempt to flush it instead of letting the failed send
    bubble into the reconnect loop.
    """
    received_acks: list[dict] = []

    async def handler(ws):
        await ws.send(json.dumps(_sample_candle("evt_trail_001")))
        # Give the client a chance to send the trailing ACK before we close.
        try:
            raw = await asyncio.wait_for(ws.recv(), timeout=2.0)
            msg = json.loads(raw)
            if msg.get("type") == "event_ack":
                received_acks.append(msg)
        except (TimeoutError, websockets.exceptions.ConnectionClosed):
            pass
        await ws.close()

    server, url = await _run_ws_server(handler)
    events = []
    try:
        stream = AsyncEventStream(ws_url=url, reconnect=False)
        async with stream:
            async for event in stream:
                events.append(event)
                # Don't break — let server drive the close so the trailing
                # ACK branch runs.
    finally:
        server.close()
        await server.wait_closed()

    assert len(events) == 1
    # The trailing ACK should have been sent before the server closed.
    assert len(received_acks) == 1
    assert received_acks[0]["events_processed"] == ["evt_trail_001"]


async def test_trailing_ack_flush_survives_dead_socket() -> None:
    """Regression: if the socket is already dead when we try to flush the
    trailing ACK, the failure must be swallowed, not raised.
    """

    async def handler(ws):
        await ws.send(json.dumps(_sample_candle("evt_dead_001")))
        # Slam the connection shut without waiting for an ACK.
        await ws.close(code=1011, reason="server went away")

    server, url = await _run_ws_server(handler)
    events = []
    try:
        stream = AsyncEventStream(ws_url=url, reconnect=False)
        async with stream:
            async for event in stream:
                events.append(event)
    finally:
        server.close()
        await server.wait_closed()

    # The single event should have been delivered; no exception should have
    # escaped the iterator even though the trailing ACK could not be sent.
    assert len(events) == 1


# ---------------------------------------------------------------------------
# Reconnect logic — exponential backoff, recovery, attempt cap
# ---------------------------------------------------------------------------


async def test_reconnect_after_initial_disconnect(monkeypatch) -> None:
    """The stream should reconnect after a dropped connection and resume
    yielding events.
    """
    # Minimise jitter so the test doesn't linger.
    monkeypatch.setattr(random, "random", lambda: 0.0)

    connection_count = {"n": 0}

    async def handler(ws):
        connection_count["n"] += 1
        i = connection_count["n"]
        await ws.send(
            json.dumps(
                {
                    "type": "candle",
                    "timestamp": f"2025-01-15T10:3{i}:00Z",
                    "bar": {
                        "symbol": "AAPL",
                        "provider": "mock",
                        "timeframe": "1m",
                        "timestamp": f"2025-01-15T10:3{i}:00Z",
                        "open": "150.00",
                        "high": "150.50",
                        "low": "149.90",
                        "close": str(150 + i),
                        "volume": "1000",
                    },
                }
            )
        )
        if i == 1:
            # Abruptly drop the first connection; client should reconnect.
            await ws.close(code=1011, reason="server bounce")

    server, url = await _run_ws_server(handler)
    events: list[CandleEvent] = []

    async def collect() -> None:
        stream = AsyncEventStream(ws_url=url, reconnect=True, max_reconnect_delay=0.2)
        async with stream:
            async for event in stream:
                events.append(event)  # type: ignore[arg-type]
                if len(events) >= 2:
                    await stream.close()

    try:
        await asyncio.wait_for(collect(), timeout=10.0)
    finally:
        server.close()
        await server.wait_closed()

    assert connection_count["n"] >= 2
    assert len(events) >= 2
    # Confirm we got events from two distinct connections
    closes = {e.bar.close for e in events}
    assert len(closes) >= 2


async def test_reconnect_disabled_returns_on_disconnect() -> None:
    """With ``reconnect=False``, a dropped connection must exit the iterator
    rather than reconnect.
    """

    async def handler(ws):
        await ws.send(
            json.dumps(
                {
                    "type": "candle",
                    "timestamp": "2025-01-15T10:30:00Z",
                    "bar": {
                        "symbol": "AAPL",
                        "provider": "mock",
                        "timeframe": "1m",
                        "timestamp": "2025-01-15T10:30:00Z",
                        "open": "150.00",
                        "high": "150.50",
                        "low": "149.90",
                        "close": "150.25",
                        "volume": "1000",
                    },
                }
            )
        )
        await ws.close(code=1011, reason="no reconnect")

    server, url = await _run_ws_server(handler)
    events = []
    try:
        stream = AsyncEventStream(ws_url=url, reconnect=False)
        async with stream:
            async for event in stream:
                events.append(event)
    finally:
        server.close()
        await server.wait_closed()

    # Single connection, single event, no reconnect
    assert len(events) == 1


# ---------------------------------------------------------------------------
# First connection — retry, bound, non-retryable errors, close mid-retry
# ---------------------------------------------------------------------------


async def test_reconnect_attempts_reset_after_successful_connection(monkeypatch) -> None:
    """``max_reconnect_attempts`` bounds one outage, not the stream's lifetime.

    Each connection delivers an event and then drops. With a limit of one,
    several separate drops must not add up to exhaustion.
    """
    monkeypatch.setattr(random, "random", lambda: 0.0)

    async def send_and_drop(ws):
        await ws.send(json.dumps(_sample_candle("evt_reset")))
        # An abnormal code: a clean close does not count as an attempt.
        await ws.close(code=1011, reason="server bounce")

    server, url = await _run_ws_server(send_and_drop)
    events: list = []

    async def collect() -> None:
        stream = AsyncEventStream(ws_url=url, max_reconnect_delay=0.01, max_reconnect_attempts=1)
        async with stream:
            async for event in stream:
                events.append(event)
                if len(events) == 4:
                    break

    try:
        await asyncio.wait_for(collect(), timeout=10.0)
    finally:
        server.close()
        await server.wait_closed()

    assert len(events) == 4


def _free_port() -> int:
    """Return a local port with nothing listening on it."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _count_connects(monkeypatch) -> dict[str, int]:
    """Count connection attempts (calls to ``AsyncEventStream._connect``)."""
    calls = {"n": 0}
    original = AsyncEventStream._connect

    async def counting(self: AsyncEventStream) -> None:
        calls["n"] += 1
        await original(self)

    monkeypatch.setattr(AsyncEventStream, "_connect", counting)
    return calls


async def _send_one_candle(ws) -> None:
    await ws.send(json.dumps(_sample_candle("evt_first_connect")))
    with contextlib.suppress(TimeoutError):
        await asyncio.wait_for(ws.wait_closed(), timeout=5.0)


async def _collect_from_late_gateway(monkeypatch) -> tuple[list, dict[str, int]]:
    """Open a stream before anything listens; start the gateway 0.3s later.

    Jitter is pinned and the delay capped at 0.2s, so the first two attempts
    are refused and the third connects.
    """
    monkeypatch.setattr(random, "random", lambda: 0.0)
    attempts = _count_connects(monkeypatch)
    port = _free_port()

    async def serve_later():
        await asyncio.sleep(0.3)
        server, _ = await _run_ws_server(_send_one_candle, port=port)
        return server

    server_task = asyncio.create_task(serve_later())
    events: list = []

    async def collect() -> None:
        stream = AsyncEventStream(ws_url=f"ws://127.0.0.1:{port}", max_reconnect_delay=0.2)
        async with stream:
            async for event in stream:
                events.append(event)
                break

    try:
        await asyncio.wait_for(collect(), timeout=10.0)
    finally:
        server = await server_task
        server.close()
        await server.wait_closed()
    return events, attempts


async def test_first_connect_retried_until_gateway_listens(monkeypatch) -> None:
    events, attempts = await _collect_from_late_gateway(monkeypatch)

    assert attempts["n"] >= 2
    assert len(events) == 1
    assert isinstance(events[0], CandleEvent)


async def test_first_connect_retry_logs_connect_failed(monkeypatch, caplog) -> None:
    with caplog.at_level(logging.WARNING, logger="tektii.stream"):
        await _collect_from_late_gateway(monkeypatch)

    retries = [r for r in caplog.records if "connect failed" in r.getMessage()]
    assert retries
    assert all(r.levelno == logging.WARNING for r in retries)
    first = retries[0].getMessage()
    assert "Connect call failed" in first  # names the error
    assert "0.2s" in first
    assert "attempt 1" in first
    assert "disconnected" not in first


async def test_first_connect_not_retried_when_reconnect_disabled(monkeypatch) -> None:
    attempts = _count_connects(monkeypatch)
    stream = AsyncEventStream(ws_url=f"ws://127.0.0.1:{_free_port()}", reconnect=False)

    with pytest.raises(ConnectionRefusedError):
        async with stream:
            pass

    assert attempts["n"] == 1


@pytest.mark.parametrize(
    ("max_reconnect_attempts", "expected_attempts"),
    [(3, 4), (None, 6), (0, 1)],
)
async def test_first_connect_gives_up_after_bounded_attempts(
    monkeypatch, max_reconnect_attempts, expected_attempts
) -> None:
    """An explicit limit is used as given; ``None`` bounds the first connect to six."""
    monkeypatch.setattr(random, "random", lambda: 0.0)
    attempts = _count_connects(monkeypatch)
    stream = AsyncEventStream(
        ws_url=f"ws://127.0.0.1:{_free_port()}",
        max_reconnect_delay=0.01,
        max_reconnect_attempts=max_reconnect_attempts,
    )

    async def open_stream() -> None:
        async with stream:
            pass

    with pytest.raises(ConnectionRefusedError):
        await asyncio.wait_for(open_stream(), timeout=5.0)

    assert attempts["n"] == expected_attempts


async def test_first_connect_exhaustion_logged_at_error(monkeypatch, caplog) -> None:
    monkeypatch.setattr(random, "random", lambda: 0.0)
    stream = AsyncEventStream(
        ws_url=f"ws://127.0.0.1:{_free_port()}",
        max_reconnect_delay=0.01,
        max_reconnect_attempts=1,
    )

    with (
        caplog.at_level(logging.WARNING, logger="tektii.stream"),
        pytest.raises(ConnectionRefusedError),
    ):
        async with stream:
            pass

    errors = [r.getMessage() for r in caplog.records if r.levelno == logging.ERROR]
    assert any("connect attempts exhausted" in m for m in errors)


async def test_reconnect_after_drop_not_bounded_by_first_connect_limit(monkeypatch) -> None:
    """With ``max_reconnect_attempts=None`` the six-attempt bound is first-connect
    only: after an established connection drops, the stream keeps retrying.
    """
    monkeypatch.setattr(random, "random", lambda: 0.0)
    attempts = _count_connects(monkeypatch)
    port = _free_port()

    async def send_and_drop(ws):
        await ws.send(json.dumps(_sample_candle(f"evt_drop_{attempts['n']}")))
        await ws.close()

    servers = [(await _run_ws_server(send_and_drop, port=port))[0]]

    async def restart_after_many_refusals() -> None:
        # One first connect plus at least nine reconnect attempts refused.
        while attempts["n"] < 10:
            await asyncio.sleep(0.005)
        servers.append((await _run_ws_server(send_and_drop, port=port))[0])

    events: list = []
    tasks: list[asyncio.Task] = []

    async def collect() -> None:
        stream = AsyncEventStream(ws_url=f"ws://127.0.0.1:{port}", max_reconnect_delay=0.01)
        async with stream:
            async for event in stream:
                events.append(event)
                if len(events) == 2:
                    break
                servers[0].close()
                await servers[0].wait_closed()
                tasks.append(asyncio.create_task(restart_after_many_refusals()))

    try:
        await asyncio.wait_for(collect(), timeout=10.0)
    finally:
        for task in tasks:
            task.cancel()
        for server in servers:
            server.close()
            await server.wait_closed()

    assert len(events) == 2
    assert attempts["n"] >= 10


async def test_first_connect_malformed_url_not_retried(monkeypatch) -> None:
    attempts = _count_connects(monkeypatch)
    stream = AsyncEventStream(ws_url="http://127.0.0.1:1/v1/ws", max_reconnect_delay=0.01)

    with pytest.raises(websockets.exceptions.InvalidURI):
        async with stream:
            pass

    assert attempts["n"] == 1


@pytest.mark.parametrize("status", [HTTPStatus.UNAUTHORIZED, HTTPStatus.FORBIDDEN])
async def test_first_connect_auth_rejection_not_retried(monkeypatch, status) -> None:
    attempts = _count_connects(monkeypatch)

    async def handler(ws):  # pragma: no cover — the handshake never completes
        await ws.close()

    def reject(connection, request):
        return connection.respond(status, "rejected\n")

    server = await websockets.asyncio.server.serve(handler, "127.0.0.1", 0, process_request=reject)
    port = list(server.sockets)[0].getsockname()[1]
    stream = AsyncEventStream(
        ws_url=f"ws://127.0.0.1:{port}", api_key="bad", max_reconnect_delay=0.01
    )

    try:
        with pytest.raises(websockets.exceptions.InvalidStatus):
            async with stream:
                pass
    finally:
        server.close()
        await server.wait_closed()

    assert attempts["n"] == 1


async def _wait_until_backing_off(attempts: dict[str, int], n: int) -> None:
    """Wait for the ``n``th attempt, then let its refusal reach the backoff wait."""
    async with asyncio.timeout(5.0):
        while attempts["n"] < n:
            await asyncio.sleep(0.01)
    await asyncio.sleep(0.05)


async def test_close_during_first_connect_retry_ends_stream_quietly(monkeypatch) -> None:
    # Jitter pinned high: the first backoff wait is 3s.
    monkeypatch.setattr(random, "random", lambda: 1.0)
    attempts = _count_connects(monkeypatch)
    stream = AsyncEventStream(ws_url=f"ws://127.0.0.1:{_free_port()}", max_reconnect_delay=30.0)
    events: list = []

    async def consume() -> None:
        async with stream:
            async for event in stream:
                events.append(event)

    task = asyncio.create_task(consume())
    try:
        await _wait_until_backing_off(attempts, 1)
        await stream.close()
        await asyncio.wait_for(task, timeout=1.0)  # raises if consume() raised
    finally:
        task.cancel()

    assert events == []
    assert attempts["n"] == 1


def test_sync_close_during_first_connect_retry_is_prompt_and_quiet(monkeypatch, caplog) -> None:
    # Jitter pinned high: the first backoff wait (3s) outlasts close_timeout.
    monkeypatch.setattr(random, "random", lambda: 1.0)
    attempts = _count_connects(monkeypatch)
    stream = SyncEventStream(
        ws_url=f"ws://127.0.0.1:{_free_port()}",
        max_reconnect_delay=30.0,
        close_timeout=2.0,
    )

    with caplog.at_level(logging.WARNING, logger="tektii.stream"):
        with stream:
            deadline = time.monotonic() + 5.0
            while attempts["n"] < 1 and time.monotonic() < deadline:
                time.sleep(0.01)
            time.sleep(0.05)
            t0 = time.perf_counter()
        elapsed = time.perf_counter() - t0

    assert attempts["n"] == 1
    assert elapsed < 1.0
    assert not [r for r in caplog.records if "did not exit" in r.getMessage()]


async def test_close_while_waiting_to_reconnect_ends_iteration(monkeypatch) -> None:
    # Jitter pinned high: the first backoff wait is 3s.
    monkeypatch.setattr(random, "random", lambda: 1.0)
    attempts = _count_connects(monkeypatch)
    port = _free_port()

    async def send_and_drop(ws):
        await ws.send(json.dumps(_sample_candle("evt_before_drop")))
        await ws.close()

    server, url = await _run_ws_server(send_and_drop, port=port)
    stream = AsyncEventStream(ws_url=url, max_reconnect_delay=30.0)
    events: list = []

    async def consume() -> None:
        async with stream:
            async for event in stream:
                events.append(event)
                # Stop listening, so the reconnect after the drop is refused.
                server.close()
                await server.wait_closed()

    task = asyncio.create_task(consume())
    try:
        await _wait_until_backing_off(attempts, 2)
        await stream.close()
        await asyncio.wait_for(task, timeout=1.0)  # raises if consume() raised
    finally:
        task.cancel()
        server.close()
        await server.wait_closed()

    assert len(events) == 1
    assert attempts["n"] == 2


async def test_connection_completed_after_close_is_dropped() -> None:
    """A connect that completes after ``close()`` must not leave a live socket."""
    client_closed = asyncio.Event()

    async def handler(ws):
        await ws.wait_closed()
        client_closed.set()

    server, url = await _run_ws_server(handler)
    stream = AsyncEventStream(ws_url=url)
    try:
        await stream.close()
        async with stream:
            # Dropped inside __aenter__, not by __aexit__.
            await asyncio.wait_for(client_closed.wait(), timeout=2.0)
            assert stream._ws is None
            events = [event async for event in stream]
    finally:
        server.close()
        await server.wait_closed()

    assert events == []


async def test_reconnect_completed_after_close_is_dropped(monkeypatch) -> None:
    """A connect made by the iterator that completes after ``close()`` must not
    leave the iteration blocked on a live socket nobody will close.
    """
    client_closed = asyncio.Event()

    async def handler(ws):
        await ws.wait_closed()
        client_closed.set()

    original = AsyncEventStream._connect

    async def connect_then_closed(self: AsyncEventStream) -> None:
        await original(self)
        # ``close()`` landed mid-connect: ``_ws`` was still None, so all it
        # could do was set the close event.
        self._closed.set()

    monkeypatch.setattr(AsyncEventStream, "_connect", connect_then_closed)
    server, url = await _run_ws_server(handler)
    stream = AsyncEventStream(ws_url=url)

    async def iterate() -> list:
        # No ``async with``: the iterator makes the connection itself, as it
        # does when reconnecting.
        return [event async for event in stream]

    try:
        events = await asyncio.wait_for(iterate(), timeout=2.0)
        await asyncio.wait_for(client_closed.wait(), timeout=2.0)
    finally:
        server.close()
        await server.wait_closed()

    assert events == []
    assert stream._ws is None


def test_sync_close_immediately_after_enter_is_prompt_and_quiet(monkeypatch, caplog) -> None:
    """``close()`` before the background loop has started must still stop a
    first connection that would otherwise retry for about a minute.
    """
    # Jitter pinned high: the first backoff wait (3s) outlasts close_timeout.
    monkeypatch.setattr(random, "random", lambda: 1.0)
    stream = SyncEventStream(
        ws_url=f"ws://127.0.0.1:{_free_port()}",
        max_reconnect_delay=30.0,
        close_timeout=2.0,
    )

    with caplog.at_level(logging.WARNING, logger="tektii.stream"):
        t0 = time.perf_counter()
        with stream:
            pass
        elapsed = time.perf_counter() - t0

    assert elapsed < 1.0
    assert not [r for r in caplog.records if "did not exit" in r.getMessage()]


async def test_sync_first_connect_retried_until_gateway_listens(monkeypatch) -> None:
    # Jitter pinned and delay capped at 0.2s: the gateway starts after 0.3s.
    monkeypatch.setattr(random, "random", lambda: 0.0)
    port = _free_port()

    def run_sync_iter() -> list:
        stream = SyncEventStream(ws_url=f"ws://127.0.0.1:{port}", max_reconnect_delay=0.2)
        with stream:
            for event in stream:
                return [event]
        return []

    async def serve_later():
        await asyncio.sleep(0.3)
        server, _ = await _run_ws_server(_send_one_candle, port=port)
        return server

    server_task = asyncio.create_task(serve_later())
    try:
        events = await asyncio.wait_for(asyncio.to_thread(run_sync_iter), timeout=10.0)
    finally:
        server = await server_task
        server.close()
        await server.wait_closed()

    assert len(events) == 1
    assert isinstance(events[0], CandleEvent)


def test_sync_first_connect_exhausted_raises_on_iteration(monkeypatch) -> None:
    monkeypatch.setattr(random, "random", lambda: 0.0)
    attempts = _count_connects(monkeypatch)
    stream = SyncEventStream(ws_url=f"ws://127.0.0.1:{_free_port()}", max_reconnect_delay=0.01)

    # Entering connects in the background and does not raise; iterating does.
    with stream, pytest.raises(ConnectionRefusedError):
        for _event in stream:
            pass

    assert attempts["n"] == 6


def test_sync_connection_error_delivered_after_loop_stops() -> None:
    """Regression: the error must reach the iterator only once the background
    loop has stopped. Delivered earlier, the ``with`` exit's ``close()`` saw a
    running loop and scheduled ``AsyncEventStream.close()`` on it; the loop
    then stopped before running it ("coroutine ... was never awaited").
    The race is timing-dependent, so it is exercised several times.
    """
    for _ in range(10):
        stream = SyncEventStream(ws_url=f"ws://127.0.0.1:{_free_port()}", reconnect=False)
        with stream:
            with pytest.raises(ConnectionRefusedError):
                for _event in stream:
                    pass
            assert stream._loop is not None
            assert not stream._loop.is_running()


async def test_multiple_events() -> None:
    """Stream should yield multiple events in order."""

    async def handler(ws):
        for i in range(3):
            await ws.send(
                json.dumps(
                    {
                        "type": "candle",
                        "timestamp": f"2025-01-15T10:30:0{i}Z",
                        "bar": {
                            "symbol": "AAPL",
                            "provider": "mock",
                            "timeframe": "1m",
                            "timestamp": f"2025-01-15T10:30:0{i}Z",
                            "open": "150.00",
                            "high": "150.50",
                            "low": "149.90",
                            "close": str(150 + i),
                            "volume": "1000",
                        },
                    }
                )
            )
        await ws.close()

    server, url = await _run_ws_server(handler)
    events = []
    try:
        stream = AsyncEventStream(ws_url=url, reconnect=False)
        async with stream:
            async for event in stream:
                events.append(event)
    finally:
        server.close()
        await server.wait_closed()

    assert len(events) == 3
    assert all(isinstance(e, CandleEvent) for e in events)


# ---------------------------------------------------------------------------
# End-of-backtest terminal — clean exit, flush-ACK, optional hook
# ---------------------------------------------------------------------------


def _backtest_complete(broker: str = "tektii") -> dict:
    return {
        "type": "backtest_complete",
        "broker": broker,
        "timestamp": "2025-01-15T10:31:00Z",
    }


async def test_backtest_complete_exits_cleanly_without_yielding() -> None:
    """A clean end-of-backtest terminal ends the loop without yielding the
    terminal as an event and without raising.
    """

    async def handler(ws):
        await ws.send(json.dumps(_sample_candle("evt_eob_1")))
        with contextlib.suppress(TimeoutError, websockets.exceptions.ConnectionClosed):
            await asyncio.wait_for(ws.recv(), timeout=2.0)  # candle ACK
        await ws.send(json.dumps(_backtest_complete()))
        with contextlib.suppress(TimeoutError, websockets.exceptions.ConnectionClosed):
            await asyncio.wait_for(ws.recv(), timeout=2.0)  # terminal ACK
        await ws.close()

    server, url = await _run_ws_server(handler)
    events = []

    async def collect() -> None:
        stream = AsyncEventStream(ws_url=url, reconnect=False)
        async with stream:
            async for event in stream:
                events.append(event)

    try:
        await asyncio.wait_for(collect(), timeout=5.0)
    finally:
        server.close()
        await server.wait_closed()

    # Only the candle is yielded — the terminal is intercepted, not yielded.
    assert len(events) == 1
    assert isinstance(events[0], CandleEvent)


async def test_backtest_complete_does_not_reconnect_even_when_enabled() -> None:
    """The terminal must short-circuit the reconnect loop: a clean end is not
    a disconnect, so the SDK must not re-dial even with ``reconnect=True``.
    """
    connection_count = {"n": 0}

    async def handler(ws):
        connection_count["n"] += 1
        await ws.send(json.dumps(_backtest_complete()))
        with contextlib.suppress(TimeoutError, websockets.exceptions.ConnectionClosed):
            await asyncio.wait_for(ws.recv(), timeout=2.0)  # terminal ACK
        await ws.close()

    server, url = await _run_ws_server(handler)
    events = []

    async def collect() -> None:
        stream = AsyncEventStream(ws_url=url, reconnect=True, max_reconnect_delay=0.1)
        async with stream:
            async for event in stream:
                events.append(event)

    try:
        await asyncio.wait_for(collect(), timeout=5.0)
        # Give any erroneous reconnect attempt time to re-dial.
        await asyncio.sleep(0.3)
    finally:
        server.close()
        await server.wait_closed()

    assert events == []
    assert connection_count["n"] == 1


async def test_backtest_complete_sends_flush_ack() -> None:
    """The SDK sends a flush-ACK (``event_ack`` with an empty list) immediately
    on terminal receipt — the latency optimisation that releases engine teardown.
    """
    received: list[dict] = []

    async def handler(ws):
        await ws.send(json.dumps(_backtest_complete()))
        with contextlib.suppress(TimeoutError, websockets.exceptions.ConnectionClosed):
            raw = await asyncio.wait_for(ws.recv(), timeout=2.0)
            received.append(json.loads(raw))
        await ws.close()

    server, url = await _run_ws_server(handler)
    try:
        stream = AsyncEventStream(ws_url=url, reconnect=False)
        async with stream:
            async for _event in stream:
                pass
    finally:
        server.close()
        await server.wait_closed()

    acks = [m for m in received if m.get("type") == "event_ack"]
    assert len(acks) == 1
    assert acks[0]["events_processed"] == []


async def test_backtest_complete_with_event_id_echoes_it_in_flush_ack() -> None:
    """When the terminal carries an ``event_id``, the flush-ack must echo it
    — the gateway's strict ACK contract releases exactly the ids it names,
    so an empty ack for an id-bearing terminal would starve engine teardown.
    """
    received: list[dict] = []

    async def handler(ws):
        await ws.send(json.dumps({**_backtest_complete(), "event_id": "evt_99"}))
        with contextlib.suppress(TimeoutError, websockets.exceptions.ConnectionClosed):
            raw = await asyncio.wait_for(ws.recv(), timeout=2.0)
            received.append(json.loads(raw))
        await ws.close()

    server, url = await _run_ws_server(handler)
    try:
        stream = AsyncEventStream(ws_url=url, reconnect=False)
        async with stream:
            async for _event in stream:
                pass
    finally:
        server.close()
        await server.wait_closed()

    acks = [m for m in received if m.get("type") == "event_ack"]
    assert len(acks) == 1
    assert acks[0]["events_processed"] == ["evt_99"]


async def test_backtest_complete_fires_hook_once() -> None:
    """The optional hook fires exactly once with the parsed terminal event."""
    calls: list[BacktestCompleteEvent] = []

    async def handler(ws):
        await ws.send(json.dumps(_backtest_complete(broker="tektii")))
        with contextlib.suppress(TimeoutError, websockets.exceptions.ConnectionClosed):
            await asyncio.wait_for(ws.recv(), timeout=2.0)
        await ws.close()

    server, url = await _run_ws_server(handler)
    try:
        stream = AsyncEventStream(ws_url=url, reconnect=False, on_backtest_complete=calls.append)
        async with stream:
            async for _event in stream:
                pass
    finally:
        server.close()
        await server.wait_closed()

    assert len(calls) == 1
    assert isinstance(calls[0], BacktestCompleteEvent)
    assert calls[0].broker == "tektii"


async def test_backtest_complete_awaits_async_hook() -> None:
    """An async hook is awaited exactly once."""
    calls: list[BacktestCompleteEvent] = []

    async def hook(event: BacktestCompleteEvent) -> None:
        calls.append(event)

    async def handler(ws):
        await ws.send(json.dumps(_backtest_complete()))
        with contextlib.suppress(TimeoutError, websockets.exceptions.ConnectionClosed):
            await asyncio.wait_for(ws.recv(), timeout=2.0)
        await ws.close()

    server, url = await _run_ws_server(handler)
    try:
        stream = AsyncEventStream(ws_url=url, reconnect=False, on_backtest_complete=hook)
        async with stream:
            async for _event in stream:
                pass
    finally:
        server.close()
        await server.wait_closed()

    assert len(calls) == 1
    assert calls[0].broker == "tektii"


async def test_backtest_complete_absent_hook_is_noop() -> None:
    """No hook supplied → still a clean exit, no error."""

    async def handler(ws):
        await ws.send(json.dumps(_backtest_complete()))
        with contextlib.suppress(TimeoutError, websockets.exceptions.ConnectionClosed):
            await asyncio.wait_for(ws.recv(), timeout=2.0)
        await ws.close()

    server, url = await _run_ws_server(handler)
    try:
        stream = AsyncEventStream(ws_url=url, reconnect=False)
        async with stream:
            async for _event in stream:
                pass
    finally:
        server.close()
        await server.wait_closed()
    # Reaching here without raising is the assertion.


async def test_sync_backtest_complete_fires_hook_on_iterating_thread() -> None:
    """SyncEventStream fires the hook exactly once, on the iterating (main)
    thread — not the background WebSocket loop thread.
    """
    calls: list[tuple[BacktestCompleteEvent, int]] = []

    def hook(event: BacktestCompleteEvent) -> None:
        calls.append((event, threading.get_ident()))

    async def handler(ws):
        await ws.send(json.dumps(_backtest_complete()))
        with contextlib.suppress(TimeoutError, websockets.exceptions.ConnectionClosed):
            await asyncio.wait_for(ws.recv(), timeout=2.0)
        await ws.close()

    server, url = await _run_ws_server(handler)

    def run_sync_iter() -> int:
        stream = SyncEventStream(ws_url=url, reconnect=False, on_backtest_complete=hook)
        with stream:
            for _event in stream:
                pass
        return threading.get_ident()

    try:
        iter_thread = await asyncio.to_thread(run_sync_iter)
    finally:
        server.close()
        await server.wait_closed()

    assert len(calls) == 1
    assert isinstance(calls[0][0], BacktestCompleteEvent)
    assert calls[0][1] == iter_thread


async def test_backtest_complete_fires_hook_exactly_once_and_short_circuits() -> None:
    """A second terminal (or any frame) after the first must never be
    processed — the loop returns on the first terminal, so the hook fires
    exactly once and nothing further is yielded.
    """
    calls: list[BacktestCompleteEvent] = []

    async def handler(ws):
        with contextlib.suppress(websockets.exceptions.ConnectionClosed):
            await ws.send(json.dumps(_backtest_complete()))
            # A trailing candle and a second terminal — both must be ignored.
            await ws.send(json.dumps(_sample_candle("evt_after_terminal")))
            await ws.send(json.dumps(_backtest_complete()))
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(ws.recv(), timeout=2.0)
        await ws.close()

    server, url = await _run_ws_server(handler)
    events = []

    async def collect() -> None:
        stream = AsyncEventStream(ws_url=url, reconnect=False, on_backtest_complete=calls.append)
        async with stream:
            async for event in stream:
                events.append(event)

    try:
        await asyncio.wait_for(collect(), timeout=5.0)
    finally:
        server.close()
        await server.wait_closed()

    assert events == []  # nothing after the terminal is yielded
    assert len(calls) == 1  # hook fired exactly once


async def test_backtest_complete_absent_broker_is_none() -> None:
    """The terminal's ``broker`` is optional — a payload without it parses and
    the hook receives ``broker=None``.
    """
    calls: list[BacktestCompleteEvent] = []

    async def handler(ws):
        await ws.send(
            json.dumps({"type": "backtest_complete", "timestamp": "2025-01-15T10:31:00Z"})
        )
        with contextlib.suppress(TimeoutError, websockets.exceptions.ConnectionClosed):
            await asyncio.wait_for(ws.recv(), timeout=2.0)
        await ws.close()

    server, url = await _run_ws_server(handler)
    try:
        stream = AsyncEventStream(ws_url=url, reconnect=False, on_backtest_complete=calls.append)
        async with stream:
            async for _event in stream:
                pass
    finally:
        server.close()
        await server.wait_closed()

    assert len(calls) == 1
    assert calls[0].broker is None


async def test_backtest_complete_absent_timestamp_still_parses() -> None:
    """The terminal is load-bearing: a payload missing ``timestamp`` must still
    parse and fire the hook (timestamp defaults to the epoch), not be dropped
    as unrecognised and fall through to the disconnect path.
    """
    calls: list[BacktestCompleteEvent] = []

    async def handler(ws):
        await ws.send(json.dumps({"type": "backtest_complete", "broker": "tektii"}))
        with contextlib.suppress(TimeoutError, websockets.exceptions.ConnectionClosed):
            await asyncio.wait_for(ws.recv(), timeout=2.0)
        await ws.close()

    server, url = await _run_ws_server(handler)
    try:
        stream = AsyncEventStream(ws_url=url, reconnect=False, on_backtest_complete=calls.append)
        async with stream:
            async for _event in stream:
                pass
    finally:
        server.close()
        await server.wait_closed()

    assert len(calls) == 1
    assert calls[0].timestamp == datetime(1970, 1, 1, tzinfo=UTC)


async def test_sync_early_break_closes_promptly_and_quietly(caplog) -> None:
    """Regression: breaking out of a sync stream mid-flight must not stall on
    ``close_timeout`` or log a spurious shutdown warning. The background loop
    is still driving the stream, so ``close()`` must unwind it without blocking
    on a future the loop-stop would abandon.
    """

    async def handler(ws):
        # Stream continuously so the client is mid-recv when it breaks.
        with contextlib.suppress(websockets.exceptions.ConnectionClosed):
            i = 0
            while True:
                await ws.send(json.dumps(_sample_candle(f"evt_break_{i}")))
                await asyncio.sleep(0.02)
                i += 1

    server, url = await _run_ws_server(handler)

    def run_sync_iter() -> float:
        stream = SyncEventStream(ws_url=url, reconnect=False)
        n = 0
        with stream:
            for _event in stream:
                n += 1
                if n >= 2:
                    break
            t0 = time.perf_counter()
        return time.perf_counter() - t0  # time spent in close()

    try:
        with caplog.at_level(logging.WARNING, logger="tektii.stream"):
            elapsed = await asyncio.to_thread(run_sync_iter)
    finally:
        server.close()
        await server.wait_closed()

    # Fix makes this ~0.01s; assert well under a single close_timeout (5s).
    assert elapsed < 3.0
    noisy = [
        r.getMessage()
        for r in caplog.records
        if "shutdown" in r.getMessage() or "did not exit" in r.getMessage()
    ]
    assert noisy == []


async def test_backtest_complete_sync_hook_exception_propagates() -> None:
    """A raising hook surfaces to the caller (we do not swallow user teardown
    bugs) — async path, plain callable.
    """

    def hook(event: BacktestCompleteEvent) -> None:
        raise RuntimeError("teardown boom")

    async def handler(ws):
        await ws.send(json.dumps(_backtest_complete()))
        with contextlib.suppress(TimeoutError, websockets.exceptions.ConnectionClosed):
            await asyncio.wait_for(ws.recv(), timeout=2.0)
        await ws.close()

    server, url = await _run_ws_server(handler)
    try:
        stream = AsyncEventStream(ws_url=url, reconnect=False, on_backtest_complete=hook)
        with pytest.raises(RuntimeError, match="teardown boom"):
            async with stream:
                async for _event in stream:
                    pass
    finally:
        server.close()
        await server.wait_closed()


async def test_backtest_complete_async_hook_exception_propagates() -> None:
    """A raising awaitable hook surfaces to the caller — async path, coroutine."""

    async def hook(event: BacktestCompleteEvent) -> None:
        raise RuntimeError("async teardown boom")

    async def handler(ws):
        await ws.send(json.dumps(_backtest_complete()))
        with contextlib.suppress(TimeoutError, websockets.exceptions.ConnectionClosed):
            await asyncio.wait_for(ws.recv(), timeout=2.0)
        await ws.close()

    server, url = await _run_ws_server(handler)
    try:
        stream = AsyncEventStream(ws_url=url, reconnect=False, on_backtest_complete=hook)
        with pytest.raises(RuntimeError, match="async teardown boom"):
            async with stream:
                async for _event in stream:
                    pass
    finally:
        server.close()
        await server.wait_closed()


async def test_sync_backtest_complete_hook_exception_propagates() -> None:
    """A raising hook surfaces to the caller on the sync path too."""

    def hook(event: BacktestCompleteEvent) -> None:
        raise RuntimeError("sync teardown boom")

    async def handler(ws):
        await ws.send(json.dumps(_backtest_complete()))
        with contextlib.suppress(TimeoutError, websockets.exceptions.ConnectionClosed):
            await asyncio.wait_for(ws.recv(), timeout=2.0)
        await ws.close()

    server, url = await _run_ws_server(handler)

    def run_sync_iter() -> None:
        stream = SyncEventStream(ws_url=url, reconnect=False, on_backtest_complete=hook)
        with stream:
            for _event in stream:
                pass

    try:
        with pytest.raises(RuntimeError, match="sync teardown boom"):
            await asyncio.to_thread(run_sync_iter)
    finally:
        server.close()
        await server.wait_closed()


async def test_sync_backtest_complete_sends_flush_ack() -> None:
    """SyncEventStream also flushes the terminal ACK on terminal receipt."""
    received: list[dict] = []

    async def handler(ws):
        await ws.send(json.dumps(_backtest_complete()))
        with contextlib.suppress(TimeoutError, websockets.exceptions.ConnectionClosed):
            raw = await asyncio.wait_for(ws.recv(), timeout=2.0)
            received.append(json.loads(raw))
        await ws.close()

    server, url = await _run_ws_server(handler)

    def run_sync_iter() -> None:
        stream = SyncEventStream(ws_url=url, reconnect=False)
        with stream:
            for _event in stream:
                pass

    try:
        await asyncio.to_thread(run_sync_iter)
    finally:
        server.close()
        await server.wait_closed()

    acks = [m for m in received if m.get("type") == "event_ack"]
    assert len(acks) == 1
    assert acks[0]["events_processed"] == []


async def test_sync_backtest_complete_with_event_id_echoes_it_in_flush_ack() -> None:
    """The sync wrapper shares ``_handle_terminal`` with the async stream, so
    it must also echo the terminal's ``event_id`` in its flush-ack.
    """
    received: list[dict] = []

    async def handler(ws):
        await ws.send(json.dumps({**_backtest_complete(), "event_id": "evt_sync_99"}))
        with contextlib.suppress(TimeoutError, websockets.exceptions.ConnectionClosed):
            raw = await asyncio.wait_for(ws.recv(), timeout=2.0)
            received.append(json.loads(raw))
        await ws.close()

    server, url = await _run_ws_server(handler)

    def run_sync_iter() -> None:
        stream = SyncEventStream(ws_url=url, reconnect=False)
        with stream:
            for _event in stream:
                pass

    try:
        await asyncio.to_thread(run_sync_iter)
    finally:
        server.close()
        await server.wait_closed()

    acks = [m for m in received if m.get("type") == "event_ack"]
    assert len(acks) == 1
    assert acks[0]["events_processed"] == ["evt_sync_99"]
