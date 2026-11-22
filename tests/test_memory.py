from ratelimits import FixedWindow, SlidingCounter, SlidingLog, TokenBucket


async def bytes_for(redis, prefix) -> int:
    total = 0
    async for key in redis.scan_iter(match=f"{prefix}*"):
        total += await redis.memory_usage(key)
    return total


async def test_memory_per_subject_at_a_limit_of_1000(redis, prefix):
    limit = 1000
    sizes = {}
    for name, make in {
        "sliding log": lambda p: SlidingLog(redis, limit, 3_600_000, p),
        "fixed window": lambda p: FixedWindow(redis, limit, 3_600_000, p),
        "sliding counter": lambda p: SlidingCounter(redis, limit, 3_600_000, p),
        "token bucket": lambda p: TokenBucket(redis, limit, 1, p),
    }.items():
        p = f"{prefix}{name.replace(' ', '')}"
        limiter = make(p)
        for _ in range(limit):
            await limiter.hit("u")
        sizes[name] = await bytes_for(redis, p)
    print("bytes per subject at 1000 admitted requests:", sizes)
    assert sizes["sliding log"] > 50 * sizes["fixed window"]
    assert sizes["sliding log"] > 50 * sizes["token bucket"]
    assert sizes["sliding counter"] < 200
