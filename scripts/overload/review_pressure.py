"""Low-CPU admission/post-commit saturation reproduction; no Docker or OKX."""

import asyncio
import json
from time import time
from types import SimpleNamespace

from backend.collector.cryptofeed_wrapper import CryptofeedWrapper
from backend.collector.deduplication import DeduplicationEngine
from backend.config.settings import Settings
from backend.storage.timescale_client import TimescaleClient


async def run():
    settings = Settings(_env_file=None, dedup_mode="memory", batch_flush_seconds=0.05)
    db = TimescaleClient(settings)

    async def insert(events):
        db.inserted_rows += len(events)
        await asyncio.sleep(0)

    db.insert_batch = insert
    db.accepting = True
    db.worker = asyncio.create_task(db._writer())

    async def noop(*args):
        pass

    dedup = DeduplicationEngine(settings)
    wrapper = CryptofeedWrapper(
        settings,
        db,
        SimpleNamespace(set_latest=noop),
        dedup,
        SimpleNamespace(check=noop),
    )
    admitted, committed = asyncio.Event(), asyncio.Event()
    reserve, commit = dedup.reserve, dedup.commit

    async def wait_reserve(*args):
        token = await reserve(*args)
        await admitted.wait()
        return token

    async def wait_commit(token):
        await committed.wait()
        await commit(token)

    dedup.reserve, dedup.commit = wait_reserve, wait_commit
    try:
        for i in range(settings.buffer_max_size):
            await wrapper.on_trade(
                SimpleNamespace(
                    symbol="REVIEW-USDT-SWAP",
                    timestamp=time(),
                    id=str(i),
                    price=100,
                    amount=1,
                    side="buy",
                    raw={},
                ),
                time(),
            )
            if i % 100 == 0:
                await asyncio.sleep(0.02)
        await asyncio.sleep(0.1)

        def sample(phase):
            status = db.background_status()
            print(
                json.dumps(
                    dict(
                        phase=phase,
                        **status,
                        dedup_pending=len(dedup.pending),
                        committed_rows=db.inserted_rows,
                    )
                ),
                flush=True,
            )
            return status

        assert sample("dedup-admission")["paused"]
        waiter = asyncio.create_task(db.wait_for_background())
        admitted.set()
        async with asyncio.timeout(30):
            while db.inserted_rows != 10000:
                await asyncio.sleep(0.05)
        await asyncio.sleep(0.1)
        status = sample("after-commit")
        assert status["queue_size"] == 0 and status["pending_writes"] == 10000
        assert status["paused"] and not waiter.done()
        committed.set()
        await wrapper.close()
        await asyncio.wait_for(waiter, 1)
        assert not sample("drained")["paused"]
    finally:
        admitted.set()
        committed.set()
        await wrapper.close()
        await db.close()


if __name__ == "__main__":
    asyncio.run(run())
