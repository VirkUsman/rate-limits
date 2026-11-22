"""Run: REDIS_URL=redis://127.0.0.1:6379/0 uvicorn examples.fastapi_app:app"""

import os

from fastapi import FastAPI

from ratelimits import TokenBucket
from ratelimits.asgi import RateLimitMiddleware
from ratelimits.client import make_client
from ratelimits.guard import Guard

redis = make_client(os.environ.get("REDIS_URL", "redis://127.0.0.1:6379/0"))
bucket = TokenBucket(redis, capacity=20, refill_per_sec=5, prefix="example")

app = FastAPI()
app.add_middleware(RateLimitMiddleware, limiter=Guard(bucket, fail_open=True))


@app.get("/ping")
async def ping() -> dict[str, str]:
    return {"ok": "pong"}
