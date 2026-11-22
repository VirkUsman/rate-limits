from __future__ import annotations

import os
import uuid

import pytest

from ratelimits.client import make_client

REDIS_URL = os.environ.get("REDIS_URL", "redis://127.0.0.1:6379/0")


@pytest.fixture
async def redis():
    client = make_client(REDIS_URL, max_connections=200)
    await client.ping()
    yield client
    await client.aclose()


@pytest.fixture
async def prefix(redis):
    """A prefix no other test uses, and everything under it removed afterwards."""
    p = f"t{uuid.uuid4().hex[:10]}"
    yield p
    async for key in redis.scan_iter(match=f"{p}*", count=1000):
        await redis.delete(key)
