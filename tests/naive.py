"""What the limiters would look like if the caller supplied the time.

Used only to show the failure. Same logic as the real scripts, except `now`
comes from the application server's own clock.
"""

import time

FIXED = """
local limit, window, now = tonumber(ARGV[1]), tonumber(ARGV[2]), tonumber(ARGV[3])
local key = KEYS[1] .. ':' .. math.floor(now / window)
local used = redis.call('INCR', key)
if used == 1 then redis.call('PEXPIRE', key, window) end
if used > limit then return 0 end
return 1
"""

BUCKET = """
local capacity, rate, now = tonumber(ARGV[1]), tonumber(ARGV[2]), tonumber(ARGV[3])
local s = redis.call('HMGET', KEYS[1], 'tokens', 'ts')
local tokens, ts = tonumber(s[1]), tonumber(s[2])
if tokens == nil then tokens = capacity ts = now end
tokens = math.min(capacity, tokens + (now - ts) * rate / 1000)
local allowed = 0
if tokens >= 1 then tokens = tokens - 1 allowed = 1 end
redis.call('HSET', KEYS[1], 'tokens', tokens, 'ts', now)
return allowed
"""


class ClientClock:
    """An application server whose clock is `skew_ms` away from true time."""

    def __init__(self, skew_ms: int = 0):
        self.skew_ms = skew_ms

    def now_ms(self) -> int:
        return int(time.time() * 1000) + self.skew_ms


class NaiveFixedWindow:
    def __init__(self, redis, limit, window_ms, prefix, clock: ClientClock):
        self.limit, self.window_ms, self.prefix, self.clock = limit, window_ms, prefix, clock
        self._script = redis.register_script(FIXED)

    async def hit(self, subject: str) -> bool:
        return bool(
            await self._script(
                keys=[f"{self.prefix}:{subject}"],
                args=[self.limit, self.window_ms, self.clock.now_ms()],
            )
        )


class NaiveTokenBucket:
    def __init__(self, redis, capacity, refill_per_sec, prefix, clock: ClientClock):
        self.capacity, self.rate, self.prefix, self.clock = capacity, refill_per_sec, prefix, clock
        self._script = redis.register_script(BUCKET)

    async def hit(self, subject: str) -> bool:
        return bool(
            await self._script(
                keys=[f"{self.prefix}:{subject}"],
                args=[self.capacity, self.rate, self.clock.now_ms()],
            )
        )
