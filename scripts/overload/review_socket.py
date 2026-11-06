"""40s paused-read control: local peer policy only; never connects to OKX."""

import asyncio
import json
from time import monotonic

from websockets.asyncio.client import connect
from websockets.asyncio.server import serve

from backend.collector.cryptofeed_wrapper import PublicOKX


async def case(name, client_timeout, peer_timeout):
    started = monotonic()
    sent = received = 0
    peer_closed_at = None
    peer_closed = asyncio.Event()

    async def source(socket):
        nonlocal sent, peer_closed_at

        async def observe_peer():
            nonlocal peer_closed_at
            await socket.wait_closed()
            peer_closed_at = monotonic() - started
            peer_closed.set()

        observer = asyncio.create_task(observe_peer())
        try:
            while monotonic() - started < 40:
                await socket.send("x" * 4096)
                sent += 1
                await asyncio.sleep(0.05)
            await socket.send("END")
            await socket.wait_closed()
        except Exception:
            pass
        finally:
            await observer

    options = dict(PublicOKX.websocket_endpoints[0].options)
    options.update(ping_timeout=client_timeout)
    if client_timeout is not None or peer_timeout is not None:
        options["close_timeout"] = 1
    async with serve(
        source,
        "127.0.0.1",
        0,
        compression=None,
        ping_interval=10,
        ping_timeout=peer_timeout,
        close_timeout=1,
    ) as server:
        port = server.sockets[0].getsockname()[1]
        async with connect(f"ws://127.0.0.1:{port}", **options) as socket:
            await socket.recv()
            received += 1
            await asyncio.sleep(1)  # Make sure frame high-water has paused reading.
            ping_start = monotonic()
            pong = await socket.ping(b"review-stall")
            pong.add_done_callback(
                lambda f: f.exception() if not f.cancelled() else None
            )

            async def closed():
                await socket.wait_closed()
                return monotonic() - started

            watcher = asyncio.create_task(closed())
            await asyncio.sleep(39)
            before = watcher.done()
            buffered = len(socket.recv_messages.frames)
            error = None
            try:
                async for message in socket:
                    if message == "END":
                        break
                    received += 1
                await asyncio.wait_for(asyncio.shield(pong), 2)
                pong_delay = monotonic() - ping_start
            except Exception as exc:
                error = str(exc)
                pong_delay = None
            await socket.close()
            closed_at = await watcher
            await asyncio.wait_for(peer_closed.wait(), 2)
            return dict(
                case=name,
                stall_seconds=40,
                buffered_frames=buffered,
                closed_before_resume=before,
                closed_at=closed_at,
                peer_closed_at=peer_closed_at,
                delayed_pong_seconds=pong_delay,
                sent=sent,
                received=received,
                error=error,
            )


async def main():
    results = await asyncio.gather(
        case("actual-options-no-peer-deadline", None, None),
        case("client-20s-timeout", 20, None),
        case("peer-20s-timeout", None, 20),
    )
    for result in results:
        print(json.dumps(result), flush=True)
    assert not results[0]["closed_before_resume"] and results[0]["error"] is None
    assert results[0]["delayed_pong_seconds"] >= 30
    assert results[1]["closed_before_resume"]
    assert results[2]["peer_closed_at"] < 35 and results[2]["error"] is not None


if __name__ == "__main__":
    asyncio.run(main())
