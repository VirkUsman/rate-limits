# rate-limits

_Built with AI assistance._

Five rate limiters written as Redis Lua scripts, so the check and the update are
one atomic step, plus a small ASGI middleware and a guard that decides what
happens when Redis is unreachable. Every behaviour claimed below is pinned by a
test that ran against a real Redis 8.

```
ratelimits/lua/        the scripts, one file each
ratelimits/limiters.py FixedWindow, SlidingLog, SlidingCounter, TokenBucket, ConcurrencyLimiter
ratelimits/guard.py    fail-open or fail-closed when Redis cannot answer
ratelimits/client.py   a Redis client whose pool waits instead of raising
ratelimits/asgi.py     429 with Retry-After, X-RateLimit-Remaining on success
tests/                 48 tests, about 24 s
bench.py               the throughput table below
```

Python 3.12, redis-py 8 (asyncio). Run the suite with a Redis on any port:

    REDIS_URL=redis://127.0.0.1:6379/0 uv run pytest -s

The tests only create keys under a random prefix and delete them afterwards.

## What 50 concurrent clients admitted

50 separate connections, 2000 attempts against one subject, limit 500. The
count of admitted requests, measured:

| Limiter | Admitted | Notes |
|---|---|---|
| Fixed window | 500 | exact |
| Sliding log | 500 | exact |
| Sliding counter | 500 | exact (1 h window so no rollover mid-run) |
| Token bucket | 500 | capacity 500, refill 10/s, the run lasted 0.12 s |
| Concurrency, limit 10 | peak 10 in flight | 20 acquire/release loops per client, 88 entered, 912 refused |

Nothing was admitted over the limit in any run. The script is the whole
critical section: a GET then an INCR from the client would not hold this.

## The fixed window admits twice the limit

Limit 100 per 2 s. The test waits for a window boundary (read from Redis),
sends 100 requests 150 ms before it and 100 more about 50 ms after, so all 200
land inside roughly 350 ms.

| Limiter | Admitted in ~350 ms across the boundary | Limit |
|---|---|---|
| Fixed window | **200** | 100 |
| Sliding log | 100 | 100 |
| Sliding counter | 105 (5 to 7 over in repeated runs) | 100 |
| Token bucket (capacity 100, 50/s) | 111 | 100 |

`test_fixed_window_admits_twice_the_limit_across_a_boundary` asserts the 200.
The counter overshoots because it assumes the previous window's requests were
spread evenly, and these were not. The bucket's extra is the refill during the
350 ms. The log is exact and pays for it in memory, below.

## Memory per subject

After 1000 admitted requests for one subject (`MEMORY USAGE`, bytes):

| Sliding log | Fixed window | Sliding counter | Token bucket |
|---|---|---|---|
| 110,138 | 58 | 63 | 101 |

The log stores one entry per admitted request, so its cost grows with the
limit. At 100 million subjects with a limit of 1000 that is the difference
between gigabytes and a laptop-sized dataset.

## Throughput on this machine

`bench.py`: 50 clients for 3 s each, one subject per client, limit set so
nothing is refused. Apple silicon laptop, Redis 8.10 on localhost, Python
asyncio client. The Python process is the bottleneck, not Redis, which is why
four different scripts land within 15% of each other.

| Limiter | ops/s | p50 | p99 |
|---|---|---|---|
| Fixed window | 24,053 | 1.99 ms | 2.71 ms |
| Sliding log | 20,934 | 2.38 ms | 3.09 ms |
| Sliding counter | 21,461 | 2.21 ms | 5.78 ms |
| Token bucket | 20,988 | 2.27 ms | 4.49 ms |
| Concurrency (acquire plus release per iteration) | 9,998 iterations, so about 20,000 calls | 4.70 ms | 10.66 ms |

One run each, on a machine doing other work. Treat the ordering as unproven and
the order of magnitude as measured.

## Time comes from Redis

Each script calls `TIME` itself and takes no timestamp argument. The reason is
in `tests/test_clock.py`, using a copy of the logic that accepts the caller's
clock:

- Three app servers with clocks at -2 s, 0 and +2 s, a 1 s window and a limit
  of 50: **150 admitted**. Each skew lands in a different window key, so each
  server has its own budget.
- The same three servers through the real limiter: 50 admitted.
- A token bucket where one client's clock is an hour fast: it writes a refill
  timestamp an hour ahead, every honest client then computes a negative refill,
  and 10 of 10 honest requests were refused after waiting long enough to
  refill 5 tokens.

## When Redis is down

`Guard(limiter, fail_open=True|False)` turns a Redis error into a decision
marked `degraded=True`, so the request path never sees an exception.
`GuardedConcurrency` does the same for leases (the fail-open lease is a no-op
you can still call `release` on). Tested against a port with nothing on it and
against `CLIENT PAUSE`, which makes Redis accept connections and answer nothing:

- Dead Redis: a decision in under 1 s with `make_client`'s 0.25 s timeouts.
- Stalled Redis, 0.2 s command timeout: the guarded call returned in under
  0.6 s, and normal decisions resumed after the pause ended.
- A call that timed out and was refused by a fail-closed guard did not consume
  budget: all 3 of 3 allowed hits were still available afterwards. That held
  because the client dropped the connection while Redis was paused. A script
  that had already started would be counted, and this test cannot reach that case.

Fail-open protects availability and leaves the backend unprotected while Redis
is down. Fail-closed does the reverse, and turns a Redis outage into a full
outage of whatever the middleware fronts. Neither is right everywhere, so
nothing defaults for you: the argument is required.

## Problems the tests found

**1. A burst of 300 raised instead of deciding.** `redis.asyncio`'s default
pool allows 100 connections and raises `MaxConnectionsError` beyond that. With
300 concurrent calls, 200 raised. A limiter that throws under exactly the
load it exists for is worse than none. `make_client` uses a
`BlockingConnectionPool` so callers wait up to 2 s for a connection, and with
20 connections 300 of 300 calls got a decision
(`tests/test_pool.py`, which keeps the failing default as a test).

**2. A cost larger than the limit returned a retry hint that never came true.**
A token bucket of capacity 5 asked for cost 8 answered `retry_after_ms=3000`,
and asking again after waiting 3 s answered 3000 again. Cost above the limit
is now a `ValueError`, and a non-positive refill rate is rejected for the same
reason.

**3. A surprise that is a behaviour, not a bug:** the sliding log held
110 KB for one busy subject (table above). It is recorded because it decides
which algorithm a real deployment can afford.

## Limits

- **Redis Cluster.** The fixed window and sliding counter build their window
  keys inside the script from `KEYS[1]`, which a cluster would reject as an
  undeclared key access. Not tested on a cluster.
- **One Redis is a single point.** There is no replication story. The scripts
  call `TIME`, which is replicated by effects from Redis 5, and an older server
  needs `redis.replicate_commands()` first.
- **Redis's own clock is trusted.** A step adjustment on the Redis host would
  move every window. Not tested.
- **The sliding counter is an estimate**, off by up to the measured 5 to 7
  requests per 100 at a boundary, and larger bursts could be off by more.
- **The fail-open and fail-closed behaviour covers connection errors and
  timeouts.** A script error (for instance a wrong key type) raises through
  the guard on purpose.
- **Leases do not heartbeat themselves.** `extend()` exists and is tested; a
  caller doing work longer than the TTL has to call it.
- **Subjects are whatever string you pass.** Behind a proxy the default ASGI
  key is the proxy's address. No header trust is built in.
- **Benchmarks are one machine, one run each.** Redis was local, so network
  latency is absent.
- **No metrics, no per-route configuration, no dynamic limits.**

## The example service

    uv sync --extra example
    REDIS_URL=redis://127.0.0.1:6379/0 uv run uvicorn examples.fastapi_app:app

A token bucket of 20 with refill 5 per second, fail-open. `docker build .`
produces the same app; the Dockerfile was not built on the machine this was
written on.
