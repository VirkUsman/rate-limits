"""Why the scripts read TIME inside Redis instead of taking a timestamp argument."""

import asyncio

from ratelimits import FixedWindow, TokenBucket
from tests.naive import ClientClock, NaiveFixedWindow, NaiveTokenBucket

LIMIT = 50
WINDOW_MS = 1000
SKEWS_MS = [-2000, 0, 2000]  # three app servers, none of them wildly wrong


async def test_skewed_client_clocks_multiply_the_limit(redis, prefix):
    naive = [NaiveFixedWindow(redis, LIMIT, WINDOW_MS, prefix, ClientClock(s)) for s in SKEWS_MS]
    results = await asyncio.gather(*(n.hit("u") for n in naive for _ in range(LIMIT * 2)))
    admitted = sum(results)
    print(f"client clocks off by {SKEWS_MS} ms: admitted {admitted}, limit {LIMIT}")
    assert admitted == LIMIT * len(SKEWS_MS)


async def test_redis_clock_ignores_which_server_asked(redis, prefix):
    # Same three servers. They share the real limiter, which has no clock argument.
    fw = FixedWindow(redis, LIMIT, 60_000, prefix)
    results = await asyncio.gather(*(fw.hit("u") for _ in SKEWS_MS for _ in range(LIMIT * 2)))
    admitted = sum(r.allowed for r in results)
    print(f"redis clock: admitted {admitted}, limit {LIMIT}")
    assert admitted == LIMIT


async def test_one_fast_client_clock_starves_everyone_on_a_token_bucket(redis, prefix):
    fast = NaiveTokenBucket(redis, 5, 10, prefix, ClientClock(skew_ms=3_600_000))
    honest = NaiveTokenBucket(redis, 5, 10, prefix, ClientClock(0))
    assert await fast.hit("u")  # writes a timestamp one hour in the future
    await asyncio.sleep(0.5)  # 5 tokens would have refilled
    assert not await honest.hit("u")
    admitted = sum([await honest.hit("u") for _ in range(10)])
    print(f"naive bucket after one client one hour fast: honest clients admitted {admitted}")
    assert admitted == 0


async def test_the_real_bucket_does_not_have_that_failure(redis, prefix):
    tb = TokenBucket(redis, capacity=5, refill_per_sec=10, prefix=prefix)
    for _ in range(5):
        assert (await tb.hit("u")).allowed
    assert not (await tb.hit("u")).allowed
    await asyncio.sleep(0.35)
    assert (await tb.hit("u")).allowed
