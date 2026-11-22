"""50 clients, each with its own connection, all hitting one subject at once.

The numbers printed here are the ones in the README. Run with `pytest -s`.
"""

import asyncio
import time

from redis.asyncio import Redis

from ratelimits import (
    ConcurrencyLimiter,
    FixedWindow,
    SlidingCounter,
    SlidingLog,
    TokenBucket,
)
from tests.conftest import REDIS_URL

CLIENTS = 50
PER_CLIENT = 40  # 2000 attempts against a limit of 500
LIMIT = 500


async def hammer(make, hit):
    """Return (admitted, attempts, seconds) with CLIENTS concurrent connections."""
    clients = [Redis.from_url(REDIS_URL) for _ in range(CLIENTS)]
    limiters = [make(c) for c in clients]
    admitted = 0

    async def worker(limiter):
        nonlocal admitted
        for _ in range(PER_CLIENT):
            if (await hit(limiter)).allowed:
                admitted += 1

    start = time.perf_counter()
    await asyncio.gather(*(worker(lim) for lim in limiters))
    elapsed = time.perf_counter() - start
    for c in clients:
        await c.aclose()
    return admitted, CLIENTS * PER_CLIENT, elapsed


async def test_fixed_window_admits_exactly_the_limit(prefix):
    admitted, attempts, _ = await hammer(
        lambda r: FixedWindow(r, LIMIT, 60_000, prefix), lambda lim: lim.hit("shared")
    )
    print(f"fixed window: admitted {admitted} of {attempts}, limit {LIMIT}")
    assert admitted == LIMIT


async def test_sliding_log_admits_exactly_the_limit(prefix):
    admitted, attempts, _ = await hammer(
        lambda r: SlidingLog(r, LIMIT, 60_000, prefix), lambda lim: lim.hit("shared")
    )
    print(f"sliding log: admitted {admitted} of {attempts}, limit {LIMIT}")
    assert admitted == LIMIT


async def test_sliding_counter_admits_exactly_the_limit(prefix):
    admitted, attempts, _ = await hammer(
        lambda r: SlidingCounter(r, LIMIT, 3_600_000, prefix), lambda lim: lim.hit("shared")
    )
    print(f"sliding counter: admitted {admitted} of {attempts}, limit {LIMIT}")
    assert admitted == LIMIT


async def test_token_bucket_admits_capacity_plus_what_refilled(prefix):
    admitted, attempts, elapsed = await hammer(
        lambda r: TokenBucket(r, LIMIT, 10, prefix), lambda lim: lim.hit("shared")
    )
    refilled = 10 * elapsed
    print(
        f"token bucket: admitted {admitted} of {attempts}, capacity {LIMIT}, "
        f"refill allowance {refilled:.1f} in {elapsed:.2f}s"
    )
    assert LIMIT <= admitted <= LIMIT + refilled + 1


async def test_concurrency_never_exceeds_the_limit(prefix):
    limit = 10
    clients = [Redis.from_url(REDIS_URL) for _ in range(CLIENTS)]
    in_flight = 0
    peak = 0
    entered = 0
    refused = 0

    async def worker(client):
        nonlocal in_flight, peak, entered, refused
        cc = ConcurrencyLimiter(client, limit, 10_000, prefix)
        for _ in range(20):
            decision, lease = await cc.acquire("shared")
            if not decision.allowed:
                refused += 1
                continue
            in_flight += 1
            entered += 1
            peak = max(peak, in_flight)
            await asyncio.sleep(0.005)
            in_flight -= 1
            await lease.release()

    await asyncio.gather(*(worker(c) for c in clients))
    for c in clients:
        await c.aclose()
    print(
        f"concurrency: limit {limit}, peak in flight {peak}, entered {entered}, refused {refused}"
    )
    assert peak <= limit
    assert entered > 0 and refused > 0
