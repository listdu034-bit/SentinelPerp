"""Measure WS buffering with a stalled consumer, without Docker or live OKX."""

import argparse
import asyncio
import json
import resource
from time import monotonic

from websockets.asyncio.client import connect
from websockets.asyncio.server import serve


async def run(bounded, seconds):
    sent = 0
    started = monotonic()
    payload = "x" * 8192

    async def source(socket):
        nonlocal sent
        try:
            while monotonic() - started < seconds:
                for _ in range(100):
                    await socket.send(payload)
                    sent += 1
                await asyncio.sleep(0.05)
        except Exception:
            pass

    async with serve(source, "127.0.0.1", 0, compression=None) as server:
        port = server.sockets[0].getsockname()[1]
        async with connect(
            f"ws://127.0.0.1:{port}",
            compression=None,
            max_queue=4 if bounded else None,
            max_size=2**20 if bounded else None,
            close_timeout=0.1,
        ) as socket:
            # A full application write queue blocks the callback/consumer.
            await socket.recv()
            for _ in range(seconds):
                await asyncio.sleep(1)
                print(
                    json.dumps(
                        dict(
                            second=round(monotonic() - started, 2),
                            sent=sent,
                            buffered_frames=len(socket.recv_messages.frames),
                            rss_mb=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
                            / 1024,
                            bounded=bounded,
                        )
                    ),
                    flush=True,
                )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bounded", action="store_true")
    parser.add_argument("--seconds", type=int, default=12)
    args = parser.parse_args()
    asyncio.run(run(args.bounded, args.seconds))
