"""Redis broadcast bridge with bounded sends, heartbeats and resubscription."""

import asyncio
import json
import re
from contextlib import suppress
from time import monotonic

import structlog
from anyio import CancelScope
from fastapi import APIRouter, WebSocket, WebSocketDisconnect
from fastapi.encoders import jsonable_encoder
from redis.exceptions import RedisError

from backend.api.auth import socket_user, watch_socket_auth
from backend.api.observe import METRICS
from backend.api.pipeline import request_venue
from backend.api.routes.status import market_snapshot
from backend.api.schemas import TradeResponse
from backend.config.settings import venue_cache_key

router = APIRouter()
log = structlog.get_logger(__name__)


async def send(ws, payload):
    await asyncio.wait_for(ws.send_json(jsonable_encoder(payload)), timeout=10)


async def receive(ws, pong):
    """Observe disconnects immediately, independently of the heartbeat clock."""
    while True:
        message = await ws.receive_json()
        if not isinstance(message, dict):
            raise ValueError("Expected a JSON object")
        if message.get("type") == "pong":
            pong.set()
        elif message.get("type") == "ping":
            await send(ws, {"type": "pong"})


async def heartbeat(ws, pong):
    """Application heartbeat: respond to each server ping with {type: pong}."""
    while True:
        await asyncio.sleep(30)
        pong.clear()
        await send(ws, {"type": "ping"})
        await asyncio.wait_for(pong.wait(), timeout=10)


async def broadcast(ws, channels):
    redis = ws.app.state.redis.connection()
    while True:
        try:
            async with redis.pubsub() as pubsub:
                await pubsub.subscribe(*channels)
                await send(
                    ws,
                    {
                        "type": "subscribed",
                        "channels": channels,
                        "delivery": "live-only; use REST to backfill after reconnect",
                    },
                )
                while True:
                    message = await pubsub.get_message(
                        ignore_subscribe_messages=True, timeout=1
                    )
                    if message and message["type"] == "message":
                        await send(
                            ws,
                            {
                                "type": "trade",
                                "data": TradeResponse.model_validate_json(
                                    message["data"]
                                ).model_dump(mode="json"),
                            },
                        )
        except RedisError as error:
            await send(ws, {"type": "reconnecting"})
            note_producer_redis_error(error)
            await asyncio.sleep(1)


def note_producer_redis_error(error):
    """Count every reconnecting frame; log the type at most once per 10 seconds."""
    METRICS.ws_reconnecting_sent += 1
    now = monotonic()
    if now - METRICS.redis_error_logged_at < 10:
        return
    METRICS.redis_error_logged_at = now
    log.info("ws_producer_redis_error", error_type=type(error).__name__)


async def market(ws):
    """One producer per API process publishes snapshots to a Redis channel."""
    redis = ws.app.state.redis.connection()
    venue = request_venue(ws)
    channel = venue_cache_key("market:overview", venue)
    while True:
        try:
            async with redis.pubsub() as pubsub:
                await pubsub.subscribe(channel)
                async with ws.app.state.database.pool.acquire() as db:
                    snapshot = (
                        await market_snapshot(db, redis, venue="binance")
                        if venue == "binance"
                        else await market_snapshot(db, redis)
                    )
                    await send(ws, snapshot)
                while True:
                    message = await pubsub.get_message(
                        ignore_subscribe_messages=True, timeout=1
                    )
                    if message and message["type"] == "message":
                        await send(ws, json.loads(message["data"]))
        except RedisError as error:
            await send(ws, {"type": "reconnecting"})
            note_producer_redis_error(error)
            await asyncio.sleep(1)


async def market_publisher(app):
    import logging

    venue = request_venue(app)
    channel = venue_cache_key("market:overview", venue)
    while True:
        try:
            async with app.state.database.pool.acquire() as db:
                snapshot = (
                    await market_snapshot(
                        db, app.state.redis.connection(), venue="binance"
                    )
                    if venue == "binance"
                    else await market_snapshot(db, app.state.redis.connection())
                )
            await app.state.redis.connection().publish(
                channel, json.dumps(jsonable_encoder(snapshot))
            )
        except Exception:
            logging.getLogger(__name__).exception("Market broadcast failed")
        await asyncio.sleep(30)


def _task_error(task):
    if task.cancelled():
        return None
    return task.exception()


def close_reason(auth, heart, recv, prod, done):
    """Pick the session-ending task. Auth closure wins over the disconnect it causes."""
    if auth in done:
        error = _task_error(auth)
        if error is None:
            # A cancelled auth task has no result. A normal return names the reason.
            reason = "auth_expired"
            if not auth.cancelled():
                returned = auth.result()
                if returned == "auth_unavailable":
                    reason = returned
            return reason, None, None
        if isinstance(error, WebSocketDisconnect):
            return "client_disconnect", None, error.code
    if heart in done:
        error = _task_error(heart)
        if isinstance(error, TimeoutError):
            return "pong_timeout", None, None
        if isinstance(error, WebSocketDisconnect):
            return "client_disconnect", None, error.code
    if recv in done:
        error = _task_error(recv)
        if isinstance(error, WebSocketDisconnect):
            return "client_disconnect", None, error.code
        if error is not None:
            return "client_disconnect", None, None
    if prod in done:
        error = _task_error(prod)
        if isinstance(error, WebSocketDisconnect):
            return "client_disconnect", None, error.code
        return "producer_error", type(error).__name__ if error else None, None
    return "client_disconnect", None, None


def log_ws_closed(endpoint, started, reason, error_type, code):
    METRICS.record_ws_closed(reason)
    fields = {
        "endpoint": endpoint,
        "reason": reason,
        "duration_seconds": monotonic() - started,
    }
    if code is not None:
        fields["code"] = code
    if error_type:
        fields["error_type"] = error_type
    log.info("ws_closed", **fields)


async def serve(ws, producer, symbols=None, endpoint=None):
    if endpoint is None:
        endpoint = "trades" if symbols is not None else "market"
    if not await socket_user(ws):
        return
    if symbols is not None and (
        not 1 <= len(symbols) <= 50
        or any(not re.fullmatch(r"[A-Z0-9]{1,65}-USDT-SWAP", s) for s in symbols)
    ):
        await ws.close(code=1008)
        return
    pong = asyncio.Event()
    started = monotonic()
    auth = asyncio.create_task(watch_socket_auth(ws))
    heart = asyncio.create_task(heartbeat(ws, pong))
    recv = asyncio.create_task(receive(ws, pong))
    prod = asyncio.create_task(producer(ws))
    tasks = [auth, heart, recv, prod]
    outcome = None
    try:
        done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        outcome = close_reason(auth, heart, recv, prod, done)
        for task in done:
            task.result()
    except asyncio.CancelledError:
        if outcome is None:
            outcome = ("server_shutdown", None, None)
    except WebSocketDisconnect as exc:
        outcome = outcome or ("client_disconnect", None, exc.code)
    except TimeoutError:
        outcome = outcome or ("pong_timeout", None, None)
    except (RuntimeError, ValueError) as exc:
        outcome = outcome or ("producer_error", type(exc).__name__, None)
    finally:
        reason, error_type, code = outcome or ("client_disconnect", None, None)
        log_ws_closed(endpoint, started, reason, error_type, code)
        with CancelScope(shield=True):
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            with suppress(RuntimeError, WebSocketDisconnect):
                await ws.close(code=1001)


@router.websocket("/ws/trades/{symbol}")
async def trades(ws: WebSocket, symbol: str):
    symbols = list(dict.fromkeys(symbol.split(",")))
    await serve(
        ws,
        lambda socket: broadcast(socket, [f"events:trade:{s}" for s in symbols]),
        symbols,
        endpoint="trades",
    )


@router.websocket("/ws/market")
async def overview(ws: WebSocket):
    await serve(ws, market, endpoint="market")
