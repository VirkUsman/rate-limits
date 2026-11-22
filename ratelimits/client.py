from __future__ import annotations

from redis.asyncio import BlockingConnectionPool, Redis


def make_client(
    url: str,
    max_connections: int = 100,
    pool_wait_s: float = 2.0,
    connect_timeout_s: float = 0.25,
    command_timeout_s: float = 0.25,
) -> Redis:
    """A client suited to sitting in front of every request.

    The default asyncio pool raises MaxConnectionsError once more than 100
    calls are in flight. Here callers wait up to `pool_wait_s` for a free
    connection instead, and a dead server fails in a quarter of a second
    rather than the library default of five.
    """
    pool = BlockingConnectionPool.from_url(
        url,
        max_connections=max_connections,
        timeout=pool_wait_s,
        socket_connect_timeout=connect_timeout_s,
        socket_timeout=command_timeout_s,
    )
    return Redis(connection_pool=pool)
