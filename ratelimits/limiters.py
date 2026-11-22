from __future__ import annotations

import uuid
from collections.abc import Sequence

from redis.asyncio import Redis

from ratelimits.base import Decision, load_script


def _decision(raw: Sequence[int]) -> Decision:
    return Decision(allowed=bool(raw[0]), remaining=int(raw[1]), retry_after_ms=int(raw[2]))


def _check_cost(cost: int, ceiling: int) -> None:
    if cost < 1:
        raise ValueError("cost must be at least 1")
    if cost > ceiling:
        raise ValueError(f"cost {cost} can never fit in a limit of {ceiling}")


class FixedWindow:
    def __init__(self, redis: Redis, limit: int, window_ms: int, prefix: str = "rl:fw"):
        self.limit, self.window_ms, self.prefix = limit, window_ms, prefix
        self._script = redis.register_script(load_script("fixed_window"))

    async def hit(self, subject: str, cost: int = 1) -> Decision:
        _check_cost(cost, self.limit)
        raw = await self._script(
            keys=[f"{self.prefix}:{subject}"], args=[self.limit, self.window_ms, cost]
        )
        return _decision(raw)


class SlidingLog:
    def __init__(self, redis: Redis, limit: int, window_ms: int, prefix: str = "rl:log"):
        self.limit, self.window_ms, self.prefix = limit, window_ms, prefix
        self._script = redis.register_script(load_script("sliding_log"))

    async def hit(self, subject: str) -> Decision:
        raw = await self._script(
            keys=[f"{self.prefix}:{subject}"],
            args=[self.limit, self.window_ms, uuid.uuid4().hex],
        )
        return _decision(raw)


class SlidingCounter:
    def __init__(self, redis: Redis, limit: int, window_ms: int, prefix: str = "rl:sc"):
        self.limit, self.window_ms, self.prefix = limit, window_ms, prefix
        self._script = redis.register_script(load_script("sliding_counter"))

    async def hit(self, subject: str) -> Decision:
        raw = await self._script(
            keys=[f"{self.prefix}:{subject}"], args=[self.limit, self.window_ms]
        )
        return _decision(raw)


class TokenBucket:
    def __init__(self, redis: Redis, capacity: int, refill_per_sec: float, prefix: str = "rl:tb"):
        if refill_per_sec <= 0:
            raise ValueError("refill_per_sec must be positive")
        self.capacity, self.refill_per_sec, self.prefix = capacity, refill_per_sec, prefix
        self._script = redis.register_script(load_script("token_bucket"))

    async def hit(self, subject: str, cost: int = 1) -> Decision:
        _check_cost(cost, self.capacity)
        raw = await self._script(
            keys=[f"{self.prefix}:{subject}"],
            args=[self.capacity, self.refill_per_sec, cost],
        )
        return _decision(raw)


class Lease:
    def __init__(self, limiter: ConcurrencyLimiter, subject: str, lease_id: str):
        self._limiter, self.subject, self.lease_id = limiter, subject, lease_id

    async def release(self) -> bool:
        return await self._limiter.release(self.subject, self.lease_id)

    async def extend(self) -> bool:
        return await self._limiter.extend(self.subject, self.lease_id)


class ConcurrencyLimiter:
    """At most `limit` leases held at once. A lease that is never released
    stops counting after `lease_ttl_ms`, so a crashed client cannot hold a slot forever."""

    def __init__(self, redis: Redis, limit: int, lease_ttl_ms: int, prefix: str = "rl:cc"):
        self.limit, self.lease_ttl_ms, self.prefix = limit, lease_ttl_ms, prefix
        self._acquire = redis.register_script(load_script("concurrency_acquire"))
        self._release = redis.register_script(load_script("concurrency_release"))
        self._extend = redis.register_script(load_script("concurrency_extend"))

    def _key(self, subject: str) -> str:
        return f"{self.prefix}:{subject}"

    async def acquire(self, subject: str) -> tuple[Decision, Lease | None]:
        lease_id = uuid.uuid4().hex
        raw = await self._acquire(
            keys=[self._key(subject)], args=[self.limit, self.lease_ttl_ms, lease_id]
        )
        decision = _decision(raw)
        return decision, (Lease(self, subject, lease_id) if decision.allowed else None)

    async def release(self, subject: str, lease_id: str) -> bool:
        return bool(await self._release(keys=[self._key(subject)], args=[lease_id]))

    async def extend(self, subject: str, lease_id: str) -> bool:
        return bool(
            await self._extend(keys=[self._key(subject)], args=[self.lease_ttl_ms, lease_id])
        )
