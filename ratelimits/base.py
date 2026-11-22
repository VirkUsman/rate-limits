from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

LUA_DIR = Path(__file__).parent / "lua"


def load_script(name: str) -> str:
    return (LUA_DIR / f"{name}.lua").read_text()


@dataclass(frozen=True)
class Decision:
    allowed: bool
    remaining: int
    # Milliseconds until a retry could succeed. 0 when allowed.
    retry_after_ms: int
    # True when Redis could not be asked and the answer is the configured fallback.
    degraded: bool = False
