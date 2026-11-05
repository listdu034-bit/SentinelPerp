"""Redis pool configuration and ownership without a live server."""

from unittest.mock import AsyncMock

import pytest
from redis.asyncio import BlockingConnectionPool, Redis

from backend.config.settings import Settings
from backend.storage.redis_client import RedisClient


async def test_blocking_pool_configuration_and_owned_cleanup(monkeypatch):
    ping = AsyncMock(return_value=True)
    monkeypatch.setattr(Redis, "ping", ping)
    client = RedisClient(
        Settings(
            _env_file=None,
            redis_url="redis://localhost:6379/2",
            redis_max_connections=7,
        )
    )
    await client.connect()
    ping.assert_awaited_once()
    connection = client.connection()
    pool = connection.connection_pool
    assert isinstance(pool, BlockingConnectionPool)
    assert pool.max_connections == 7
    assert pool.timeout == 10
    assert pool.connection_kwargs["decode_responses"] is True
    assert pool.connection_kwargs["socket_timeout"] == 10
    assert pool.connection_kwargs["socket_connect_timeout"] == 3
    assert pool.connection_kwargs["db"] == 2
    assert connection.auto_close_connection_pool is True

    disconnect = AsyncMock()
    monkeypatch.setattr(pool, "disconnect", disconnect)
    await client.close()
    disconnect.assert_awaited_once()
    assert client.client is None
    with pytest.raises(RuntimeError, match="Redis is not connected"):
        client.connection()
    await client.close()
    disconnect.assert_awaited_once()
