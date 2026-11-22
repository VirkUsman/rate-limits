from __future__ import annotations

from collections.abc import Callable
from typing import Any, Protocol

from redis.exceptions import RedisError

from ratelimits.base import Decision
from ratelimits.limiters import ConcurrencyLimiter, Lease

# Closed means "ask again in a second", the same hint for every caller.
CLOSED_RETRY_MS = 1000


class _Hits(Protocol):
    async def hit(self, subject: str, *args: Any, **kwargs: Any) -> Decision: ...


def _fallback(fail_open: bool) -> Decision:
    return Decision(
        allowed=fail_open,
        remaining=0,
        retry_after_ms=0 if fail_open else CLOSED_RETRY_MS,
        degraded=True,
    )


class Guard:
    """Wraps any limiter with a `hit` method. When Redis cannot answer
    (down, refusing connections, or slower than the client timeout) the
    result is `fail_open` instead of an exception in the request path."""

    def __init__(
        self,
        limiter: _Hits,
        fail_open: bool,
        on_error: Callable[[Exception], None] | None = None,
    ):
        self.limiter, self.fail_open, self.on_error = limiter, fail_open, on_error

    async def hit(self, subject: str, *args: Any, **kwargs: Any) -> Decision:
        try:
            return await self.limiter.hit(subject, *args, **kwargs)
        except (RedisError, OSError) as exc:
            if self.on_error:
                self.on_error(exc)
            return _fallback(self.fail_open)


class _NoLease:
    async def release(self) -> bool:
        return False

    async def extend(self) -> bool:
        return False


class GuardedConcurrency:
    def __init__(
        self,
        limiter: ConcurrencyLimiter,
        fail_open: bool,
        on_error: Callable[[Exception], None] | None = None,
    ):
        self.limiter, self.fail_open, self.on_error = limiter, fail_open, on_error

    async def acquire(self, subject: str) -> tuple[Decision, Lease | _NoLease | None]:
        try:
            return await self.limiter.acquire(subject)
        except (RedisError, OSError) as exc:
            if self.on_error:
                self.on_error(exc)
            decision = _fallback(self.fail_open)
            return decision, (_NoLease() if decision.allowed else None)
