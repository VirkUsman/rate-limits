import asyncio

from redis.asyncio import Redis

from ratelimits import FixedWindow
from ratelimits.client import make_client
from tests.conftest import REDIS_URL


async def test_a_default_client_raises_under_a_burst_of_300(prefix):
    """redis-py's asyncio pool refuses past 100 connections instead of queueing."""
    client = Redis.from_url(REDIS_URL)
    fw = FixedWindow(client, 10_000, 60_000, prefix)
    results = await asyncio.gather(*(fw.hit("u") for _ in range(300)), return_exceptions=True)
    await client.aclose()
    errors = [r for r in results if isinstance(r, Exception)]
    print(f"default pool: {len(errors)} of 300 concurrent hits raised {type(errors[0]).__name__}")
    assert errors


async def test_make_client_queues_instead_of_raising(prefix):
    client = make_client(REDIS_URL, max_connections=20)
    fw = FixedWindow(client, 10_000, 60_000, prefix)
    results = await asyncio.gather(*(fw.hit("u") for _ in range(300)))
    await client.aclose()
    assert all(r.allowed for r in results)
    print("make_client with 20 connections: 300 of 300 concurrent hits decided")
