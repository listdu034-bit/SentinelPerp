"""API startup enables scheduler INFO logs without disturbing Uvicorn logging."""

import subprocess
import sys
import textwrap


def test_api_startup_logs_integrity_info_access_and_errors():
    # Isolate global logging configuration and run a real, short-lived Uvicorn
    # server; storage and scheduled work use local doubles, with no Docker.
    script = textwrap.dedent(
        """
        import asyncio
        import logging
        import socket
        import threading
        import time
        from types import SimpleNamespace
        from unittest.mock import AsyncMock

        import httpx
        import uvicorn

        from backend.api import main
        from backend.config.settings import Settings
        from backend.features.integrity import IntegrityChecks

        settings = Settings(
            _env_file=None, log_level="INFO", m2_scheduler_enabled=False)
        connection = SimpleNamespace(
            fetch=AsyncMock(return_value=[]),
            fetchrow=AsyncMock(return_value={"count": 0, "symbols": []}),
            execute=AsyncMock(),
        )
        context = AsyncMock()
        context.__aenter__.return_value = connection
        pool = SimpleNamespace(acquire=lambda: context)
        checks = IntegrityChecks(pool, settings)

        class Runtime:
            def start(self):
                self.check = asyncio.create_task(checks.run(set()))

            async def close(self):
                await self.check

        main.TimescaleClient = lambda _: SimpleNamespace(
            pool=pool, connect=AsyncMock(), close=AsyncMock())
        main.RedisClient = lambda _: SimpleNamespace(
            connect=AsyncMock(), close=AsyncMock(), connection=lambda: None)
        main.InstrumentDiscovery = lambda *_: SimpleNamespace(close=AsyncMock())
        main.M2Runtime = lambda *_, **kwargs: Runtime()
        main.warn_encryption_key = lambda _: None
        main.load_openai_key = lambda _: None

        async def publisher(_):
            await asyncio.Event().wait()

        main.websocket.market_publisher = publisher
        app = main.create_app(settings)

        @app.get("/logging-probe")
        async def probe():
            return {"ok": True}

        @app.get("/logging-error")
        async def error():
            raise RuntimeError("API logging regression probe")

        sock = socket.socket()
        sock.bind(("127.0.0.1", 0))
        sock.listen(8)
        server = uvicorn.Server(uvicorn.Config(app, log_level="info"))
        # Reproduce the original API root level before lifespan configuration.
        logging.getLogger().setLevel(logging.WARNING)
        thread = threading.Thread(target=server.run, kwargs={"sockets": [sock]})
        thread.start()
        try:
            deadline = time.monotonic() + 15
            while not server.started:
                assert thread.is_alive() and time.monotonic() < deadline
                time.sleep(.01)
            assert logging.getLogger().level == logging.INFO
            url = "http://127.0.0.1:" + str(sock.getsockname()[1])
            assert httpx.get(url + "/health", timeout=5).status_code == 200
            assert httpx.get(url + "/logging-probe", timeout=5).status_code == 200
            assert httpx.get(url + "/logging-error", timeout=5).status_code == 500
        finally:
            server.should_exit = True
            thread.join(timeout=10)
            assert not thread.is_alive()
            sock.close()
        """
    )
    result = subprocess.run(
        [sys.executable, "-c", script], capture_output=True, text=True, timeout=40
    )
    assert result.returncode == 0, result.stdout + result.stderr
    assert "integrity_summary" in result.stderr
    assert '"GET /health HTTP/1.1" 200' not in result.stdout
    assert '"GET /logging-probe HTTP/1.1" 200' in result.stdout
    assert '"GET /logging-error HTTP/1.1" 500' in result.stdout
    assert "API request failed" in result.stderr
    assert "RuntimeError: API logging regression probe" in result.stderr
    assert "Exception in ASGI application" in result.stderr
