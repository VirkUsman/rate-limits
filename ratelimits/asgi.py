from __future__ import annotations

import math
from collections.abc import Awaitable, Callable
from typing import Any, Protocol

from ratelimits.base import Decision

Scope = dict[str, Any]
Receive = Callable[[], Awaitable[dict[str, Any]]]
Send = Callable[[dict[str, Any]], Awaitable[None]]


class _Hits(Protocol):
    async def hit(self, subject: str) -> Decision: ...


def client_ip(scope: Scope) -> str:
    client = scope.get("client")
    return client[0] if client else "unknown"


class RateLimitMiddleware:
    """Pure ASGI, so it works under FastAPI, Starlette or anything else.

    The subject is the client address by default. Behind a proxy that is the
    proxy, so pass `key` and read the header your proxy sets and you trust.
    """

    def __init__(
        self,
        app: Callable[[Scope, Receive, Send], Awaitable[None]],
        limiter: _Hits,
        key: Callable[[Scope], str] = client_ip,
    ):
        self.app, self.limiter, self.key = app, limiter, key

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        decision = await self.limiter.hit(self.key(scope))
        if decision.allowed:
            await self.app(scope, receive, self._with_headers(send, decision))
            return
        retry_s = max(1, math.ceil(decision.retry_after_ms / 1000))
        body = b'{"detail":"rate limit exceeded"}'
        await send(
            {
                "type": "http.response.start",
                "status": 429,
                "headers": [
                    (b"content-type", b"application/json"),
                    (b"content-length", str(len(body)).encode()),
                    (b"retry-after", str(retry_s).encode()),
                    (b"x-ratelimit-remaining", b"0"),
                ],
            }
        )
        await send({"type": "http.response.body", "body": body})

    @staticmethod
    def _with_headers(send: Send, decision: Decision) -> Send:
        async def wrapped(message: dict[str, Any]) -> None:
            if message["type"] == "http.response.start" and not decision.degraded:
                message["headers"] = [
                    *message.get("headers", []),
                    (b"x-ratelimit-remaining", str(decision.remaining).encode()),
                ]
            await send(message)

        return wrapped
