import httpx
from fastapi import FastAPI

from examples import fastapi_app
from ratelimits import FixedWindow
from ratelimits.asgi import RateLimitMiddleware
from ratelimits.client import make_client
from ratelimits.guard import Guard


def build(limiter, key=None):
    app = FastAPI()
    kwargs = {"key": key} if key else {}
    app.add_middleware(RateLimitMiddleware, limiter=limiter, **kwargs)

    @app.get("/x")
    async def x():
        return {"ok": True}

    return httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t")


async def test_429_carries_retry_after_and_allowed_carries_remaining(redis, prefix):
    http = build(FixedWindow(redis, 2, 60_000, prefix))
    first, second, third = [await http.get("/x") for _ in range(3)]
    assert (first.status_code, second.status_code, third.status_code) == (200, 200, 429)
    assert first.headers["x-ratelimit-remaining"] == "1"
    assert second.headers["x-ratelimit-remaining"] == "0"
    assert 1 <= int(third.headers["retry-after"]) <= 60
    assert third.json() == {"detail": "rate limit exceeded"}


async def test_each_client_key_has_its_own_budget(redis, prefix):
    http = build(
        FixedWindow(redis, 1, 60_000, prefix), key=lambda s: dict(s["headers"])[b"x-user"].decode()
    )
    assert (await http.get("/x", headers={"x-user": "a"})).status_code == 200
    assert (await http.get("/x", headers={"x-user": "b"})).status_code == 200
    assert (await http.get("/x", headers={"x-user": "a"})).status_code == 429


async def test_redis_down_follows_the_guard_choice(prefix):
    dead = make_client("redis://127.0.0.1:1/0")
    open_ = build(Guard(FixedWindow(dead, 1, 60_000, prefix), fail_open=True))
    closed = build(Guard(FixedWindow(dead, 1, 60_000, prefix), fail_open=False))
    ok = await open_.get("/x")
    assert ok.status_code == 200 and "x-ratelimit-remaining" not in ok.headers
    assert (await closed.get("/x")).status_code == 429
    await dead.aclose()


async def test_the_example_app_serves_and_limits():
    http = httpx.AsyncClient(
        transport=httpx.ASGITransport(app=fastapi_app.app), base_url="http://t"
    )
    codes = [(await http.get("/ping")).status_code for _ in range(25)]
    assert codes[:20] == [200] * 20 and 429 in codes[20:]
    await fastapi_app.redis.delete("example:127.0.0.1")
    await fastapi_app.redis.aclose()
