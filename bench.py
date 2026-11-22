"""Throughput and latency per limiter, 50 concurrent clients, one subject each.

REDIS_URL=redis://127.0.0.1:6379/0 uv run python bench.py
"""

import asyncio
import os
import statistics
import time
import uuid

from redis.asyncio import Redis

from ratelimits import ConcurrencyLimiter, FixedWindow, SlidingCounter, SlidingLog, TokenBucket

URL = os.environ.get("REDIS_URL", "redis://127.0.0.1:6379/0")
CLIENTS = 50
SECONDS = 3.0
HUGE = 10**9


async def run(name, make, call):
    prefix = f"bench{uuid.uuid4().hex[:8]}"
    clients = [Redis.from_url(URL) for _ in range(CLIENTS)]
    latencies: list[float] = []
    deadline = time.perf_counter() + SECONDS

    async def worker(i):
        limiter = make(clients[i], prefix)
        while time.perf_counter() < deadline:
            t0 = time.perf_counter()
            await call(limiter, f"s{i}")
            latencies.append(time.perf_counter() - t0)

    await asyncio.gather(*(worker(i) for i in range(CLIENTS)))
    for c in clients:
        async for key in c.scan_iter(match=f"{prefix}*"):
            await c.delete(key)
        await c.aclose()
    latencies.sort()
    ops = len(latencies) / SECONDS
    p50 = statistics.median(latencies) * 1000
    p99 = latencies[int(len(latencies) * 0.99)] * 1000
    print(f"{name:16} {ops:9.0f} ops/s   p50 {p50:5.2f} ms   p99 {p99:5.2f} ms")


async def acquire_release(limiter, subject):
    _, lease = await limiter.acquire(subject)
    await lease.release()


async def hit(limiter, subject):
    await limiter.hit(subject)


CASES = [
    ("fixed window", lambda r, p: FixedWindow(r, HUGE, 60_000, p), hit),
    ("sliding log", lambda r, p: SlidingLog(r, HUGE, 60_000, p), hit),
    ("sliding counter", lambda r, p: SlidingCounter(r, HUGE, 60_000, p), hit),
    ("token bucket", lambda r, p: TokenBucket(r, HUGE, 1, p), hit),
    ("concurrency", lambda r, p: ConcurrencyLimiter(r, HUGE, 10_000, p), acquire_release),
]


async def main():
    print(f"{CLIENTS} clients, {SECONDS:.0f} s each, one Redis on this machine")
    print("(concurrency rows time acquire plus release as one iteration, two Redis calls)")
    for name, make, call in CASES:
        await run(name, make, call)


asyncio.run(main())
