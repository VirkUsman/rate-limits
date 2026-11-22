import asyncio
import time

import pytest
from redis.asyncio import Redis
from redis.exceptions import RedisError

from ratelimits import ConcurrencyLimiter, FixedWindow, SlidingLog, TokenBucket
from ratelimits.client import make_client
from ratelimits.guard import Guard, GuardedConcurrency
from tests.conftest import REDIS_URL

DEAD_URL = "redis://127.0.0.1:1/0"  # nothing listens on port 1


def limiters(client, prefix):
    return [
        FixedWindow(client, 5, 60_000, prefix),
        SlidingLog(client, 5, 60_000, prefix),
        TokenBucket(client, 5, 1, prefix),
    ]


@pytest.mark.parametrize("index", [0, 1, 2])
async def test_fail_open_admits_when_redis_is_down(index, prefix):
    client = make_client(DEAD_URL)
    errors = []
    guard = Guard(limiters(client, prefix)[index], fail_open=True, on_error=errors.append)
    started = time.perf_counter()
    decision = await guard.hit("u")
    took = time.perf_counter() - started
    await client.aclose()
    assert decision.allowed and decision.degraded
    assert len(errors) == 1
    assert took < 1.0, f"a dead Redis cost the request {took:.2f}s"


@pytest.mark.parametrize("index", [0, 1, 2])
async def test_fail_closed_refuses_when_redis_is_down(index, prefix):
    client = make_client(DEAD_URL)
    guard = Guard(limiters(client, prefix)[index], fail_open=False)
    decision = await guard.hit("u")
    await client.aclose()
    assert not decision.allowed and decision.degraded
    assert decision.retry_after_ms > 0


async def test_without_a_guard_the_error_reaches_the_caller(prefix):
    client = make_client(DEAD_URL)
    with pytest.raises(RedisError):
        await FixedWindow(client, 5, 60_000, prefix).hit("u")
    await client.aclose()


async def test_concurrency_guard_both_ways(prefix):
    client = make_client(DEAD_URL)
    cc = ConcurrencyLimiter(client, 2, 5000, prefix)
    opened, lease = await GuardedConcurrency(cc, fail_open=True).acquire("u")
    assert opened.allowed and opened.degraded
    assert not await lease.release()  # nothing was taken, nothing to give back
    closed, none = await GuardedConcurrency(cc, fail_open=False).acquire("u")
    assert not closed.allowed and none is None
    await client.aclose()


async def test_a_stalled_redis_times_out_and_then_recovers(prefix):
    client = make_client(REDIS_URL, command_timeout_s=0.2)
    admin = Redis.from_url(REDIS_URL)
    guard = Guard(FixedWindow(client, 100, 60_000, prefix), fail_open=False)
    assert not (await guard.hit("u")).degraded
    await admin.execute_command("CLIENT", "PAUSE", 800, "ALL")
    started = time.perf_counter()
    stalled = await guard.hit("u")
    took = time.perf_counter() - started
    assert stalled.degraded and not stalled.allowed
    assert took < 0.6
    await asyncio.sleep(0.9)
    recovered = await guard.hit("u")
    assert recovered.allowed and not recovered.degraded
    await client.aclose()
    await admin.aclose()


async def test_a_refused_call_that_timed_out_may_still_have_been_counted(prefix):
    """Fail-closed says no to the caller. Did Redis count the request anyway?"""
    client = make_client(REDIS_URL, command_timeout_s=0.2)
    admin = Redis.from_url(REDIS_URL)
    guard = Guard(FixedWindow(client, 3, 60_000, prefix), fail_open=False)
    await admin.execute_command("CLIENT", "PAUSE", 800, "ALL")
    stalled = await guard.hit("u")
    assert stalled.degraded
    await asyncio.sleep(0.9)
    fresh = Guard(FixedWindow(admin, 3, 60_000, prefix), fail_open=False)
    admitted = sum([(await fresh.hit("u")).allowed for _ in range(5)])
    print(f"after one timed-out call: {admitted} of the 3 allowed hits were still available")
    assert admitted == 3
    await client.aclose()
    await admin.aclose()
