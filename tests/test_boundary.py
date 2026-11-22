"""The same burst, straddling a window boundary, against every algorithm.

Limit 100 per 2 s. `limit` requests are sent just before a fixed-window
boundary and `limit` more just after it, all inside about 350 ms.
"""

import asyncio

from ratelimits import FixedWindow, SlidingCounter, SlidingLog, TokenBucket

LIMIT = 100
WINDOW_MS = 2000


async def server_ms(redis) -> int:
    sec, usec = await redis.time()
    return sec * 1000 + usec // 1000


async def burst(hit, n: int) -> int:
    results = await asyncio.gather(*(hit() for _ in range(n)))
    return sum(1 for r in results if r.allowed)


async def straddle(redis, hit) -> int:
    """Admitted count for LIMIT requests 150 ms before and LIMIT after a boundary."""
    now = await server_ms(redis)
    to_boundary = WINDOW_MS - now % WINDOW_MS
    if to_boundary < 400:  # not enough room to send the first burst
        await asyncio.sleep((to_boundary + 50) / 1000)
        now = await server_ms(redis)
        to_boundary = WINDOW_MS - now % WINDOW_MS
    await asyncio.sleep((to_boundary - 150) / 1000)
    before = await burst(hit, LIMIT)
    await asyncio.sleep(0.2)
    after = await burst(hit, LIMIT)
    print(f"  before boundary {before}, after boundary {after}")
    return before + after


async def test_fixed_window_admits_twice_the_limit_across_a_boundary(redis, prefix):
    fw = FixedWindow(redis, LIMIT, WINDOW_MS, prefix)
    total = await straddle(redis, lambda: fw.hit("u"))
    print(f"fixed window: {total} admitted in about 350 ms, limit {LIMIT} per {WINDOW_MS} ms")
    assert total == 2 * LIMIT


async def test_sliding_log_holds_the_limit_across_a_boundary(redis, prefix):
    log = SlidingLog(redis, LIMIT, WINDOW_MS, prefix)
    total = await straddle(redis, lambda: log.hit("u"))
    print(f"sliding log: {total} admitted in about 350 ms")
    assert total == LIMIT


async def test_sliding_counter_nearly_holds_the_limit_across_a_boundary(redis, prefix):
    sc = SlidingCounter(redis, LIMIT, WINDOW_MS, prefix)
    total = await straddle(redis, lambda: sc.hit("u"))
    print(f"sliding counter: {total} admitted in about 350 ms")
    assert LIMIT <= total <= LIMIT + 10


async def test_token_bucket_allows_capacity_plus_refill_across_a_boundary(redis, prefix):
    tb = TokenBucket(redis, LIMIT, LIMIT / (WINDOW_MS / 1000), prefix)
    total = await straddle(redis, lambda: tb.hit("u"))
    print(f"token bucket: {total} admitted in about 350 ms")
    assert LIMIT <= total <= LIMIT + 25
