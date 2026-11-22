import asyncio

import pytest

from ratelimits import (
    ConcurrencyLimiter,
    FixedWindow,
    SlidingCounter,
    SlidingLog,
    TokenBucket,
)


async def test_fixed_window_admits_the_limit_then_refuses(redis, prefix):
    fw = FixedWindow(redis, limit=3, window_ms=60_000, prefix=prefix)
    results = [await fw.hit("u") for _ in range(5)]
    assert [r.allowed for r in results] == [True, True, True, False, False]
    assert [r.remaining for r in results[:3]] == [2, 1, 0]
    assert 0 < results[3].retry_after_ms <= 60_000


async def test_fixed_window_subjects_are_independent(redis, prefix):
    fw = FixedWindow(redis, limit=1, window_ms=60_000, prefix=prefix)
    assert (await fw.hit("a")).allowed
    assert (await fw.hit("b")).allowed
    assert not (await fw.hit("a")).allowed


async def test_fixed_window_cost_is_all_or_nothing(redis, prefix):
    fw = FixedWindow(redis, limit=5, window_ms=60_000, prefix=prefix)
    assert (await fw.hit("u", cost=4)).allowed
    assert not (await fw.hit("u", cost=2)).allowed
    assert (await fw.hit("u", cost=1)).allowed


async def test_fixed_window_retry_after_is_honest(redis, prefix):
    fw = FixedWindow(redis, limit=1, window_ms=400, prefix=prefix)
    await fw.hit("u")
    denied = await fw.hit("u")
    if denied.allowed:  # the first hit landed on the last ms of a window
        denied = await fw.hit("u")
    assert not denied.allowed
    await asyncio.sleep(denied.retry_after_ms / 1000)
    assert (await fw.hit("u")).allowed


async def test_fixed_window_keys_expire(redis, prefix):
    fw = FixedWindow(redis, limit=1, window_ms=300, prefix=prefix)
    await fw.hit("u")
    keys = [k async for k in redis.scan_iter(match=f"{prefix}*")]
    assert keys and await redis.pttl(keys[0]) <= 300


async def test_sliding_log_is_exact(redis, prefix):
    log = SlidingLog(redis, limit=3, window_ms=500, prefix=prefix)
    assert [(await log.hit("u")).allowed for _ in range(4)] == [True, True, True, False]
    await asyncio.sleep(0.55)
    assert (await log.hit("u")).allowed


async def test_sliding_log_retry_after_is_honest(redis, prefix):
    log = SlidingLog(redis, limit=2, window_ms=400, prefix=prefix)
    await log.hit("u")
    await asyncio.sleep(0.15)
    await log.hit("u")
    denied = await log.hit("u")
    assert not denied.allowed
    assert 150 < denied.retry_after_ms <= 400
    await asyncio.sleep(denied.retry_after_ms / 1000)
    assert (await log.hit("u")).allowed
    # the second entry is still inside the window, so the next one is refused
    assert not (await log.hit("u")).allowed


async def test_sliding_counter_weights_the_previous_window(redis, prefix):
    sc = SlidingCounter(redis, limit=10, window_ms=1000, prefix=prefix)
    # Start just after a window boundary so the whole burst lands in one window.
    now_ms = int((await redis.time())[0] * 1000 + (await redis.time())[1] / 1000)
    await asyncio.sleep((1000 - now_ms % 1000 + 20) / 1000)
    assert all([(await sc.hit("u")).allowed for _ in range(10)])
    assert not (await sc.hit("u")).allowed
    # Next window, early on: most of the previous 10 still counts.
    await asyncio.sleep(1.0)
    assert not (await sc.hit("u")).allowed
    await asyncio.sleep(0.9)
    assert (await sc.hit("u")).allowed


async def test_token_bucket_starts_full_and_refills(redis, prefix):
    tb = TokenBucket(redis, capacity=3, refill_per_sec=10, prefix=prefix)
    assert [(await tb.hit("u")).allowed for _ in range(4)] == [True, True, True, False]
    await asyncio.sleep(0.25)
    assert (await tb.hit("u")).allowed
    assert (await tb.hit("u")).allowed


async def test_token_bucket_retry_after_is_honest(redis, prefix):
    tb = TokenBucket(redis, capacity=1, refill_per_sec=3, prefix=prefix)
    await tb.hit("u")
    for _ in range(20):
        denied = await tb.hit("u")
        assert not denied.allowed
        await asyncio.sleep(denied.retry_after_ms / 1000)
        retry = await tb.hit("u")
        assert retry.allowed, f"waited the advertised {denied.retry_after_ms} ms and was refused"
        await asyncio.sleep(0.01)


async def test_token_bucket_does_not_overfill(redis, prefix):
    tb = TokenBucket(redis, capacity=2, refill_per_sec=100, prefix=prefix)
    await tb.hit("u")
    await asyncio.sleep(0.2)
    assert [(await tb.hit("u")).allowed for _ in range(3)] == [True, True, False]


async def test_concurrency_limit_and_release(redis, prefix):
    cc = ConcurrencyLimiter(redis, limit=2, lease_ttl_ms=5000, prefix=prefix)
    d1, l1 = await cc.acquire("u")
    d2, l2 = await cc.acquire("u")
    d3, l3 = await cc.acquire("u")
    assert (d1.allowed, d2.allowed, d3.allowed) == (True, True, False)
    assert l3 is None
    assert await l1.release()
    d4, l4 = await cc.acquire("u")
    assert d4.allowed and l4 is not None


async def test_concurrency_double_release_frees_one_slot_only(redis, prefix):
    cc = ConcurrencyLimiter(redis, limit=1, lease_ttl_ms=5000, prefix=prefix)
    _, lease = await cc.acquire("u")
    assert await lease.release()
    assert not await lease.release()
    _, other = await cc.acquire("u")
    assert other is not None
    assert not (await cc.acquire("u"))[0].allowed


async def test_concurrency_lease_expires_when_client_dies(redis, prefix):
    cc = ConcurrencyLimiter(redis, limit=1, lease_ttl_ms=200, prefix=prefix)
    assert (await cc.acquire("u"))[0].allowed  # never released
    denied, _ = await cc.acquire("u")
    assert not denied.allowed and 0 < denied.retry_after_ms <= 200
    await asyncio.sleep(0.25)
    assert (await cc.acquire("u"))[0].allowed


async def test_expired_lease_cannot_free_the_next_holders_slot(redis, prefix):
    cc = ConcurrencyLimiter(redis, limit=1, lease_ttl_ms=150, prefix=prefix)
    _, slow = await cc.acquire("u")
    await asyncio.sleep(0.2)
    _, fresh = await cc.acquire("u")
    assert fresh is not None
    assert not await slow.release()
    assert not (await cc.acquire("u"))[0].allowed


async def test_extend_keeps_a_live_lease_and_refuses_a_dead_one(redis, prefix):
    cc = ConcurrencyLimiter(redis, limit=1, lease_ttl_ms=300, prefix=prefix)
    _, lease = await cc.acquire("u")
    for _ in range(3):
        await asyncio.sleep(0.15)
        assert await lease.extend()
    assert not (await cc.acquire("u"))[0].allowed
    await asyncio.sleep(0.35)
    assert not await lease.extend()


@pytest.mark.parametrize("flush", [True])
async def test_scripts_survive_script_flush(redis, prefix, flush):
    fw = FixedWindow(redis, limit=100, window_ms=60_000, prefix=prefix)
    assert (await fw.hit("u")).allowed
    await redis.script_flush()
    assert (await fw.hit("u")).allowed


async def test_a_cost_above_the_limit_is_an_error_not_a_retry_hint(redis, prefix):
    tb = TokenBucket(redis, capacity=5, refill_per_sec=1, prefix=prefix)
    fw = FixedWindow(redis, limit=5, window_ms=1000, prefix=prefix)
    # Before the check existed this returned retry_after_ms=3000, and waiting 3 s
    # then asking again returned 3000 again, for ever.
    with pytest.raises(ValueError):
        await tb.hit("u", cost=8)
    with pytest.raises(ValueError):
        await fw.hit("u", cost=6)
