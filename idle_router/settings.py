"""Plugin settings, read once from environment variables."""

from __future__ import annotations

import logging
import os
from collections.abc import Mapping
from dataclasses import dataclass

logger = logging.getLogger("idle_router")

DEFAULT_GROUPS = ""
DEFAULT_STALE_SECONDS = 3600.0
DEFAULT_SESSION_MEMORY_SECONDS = 120.0


def _number(env: Mapping[str, str], name: str, default: float) -> float:
    raw = env.get(name)
    if raw is None or raw.strip() == "":
        return default
    try:
        value = float(raw)
    except ValueError:
        logger.warning("idle_router: %s=%r is not a number, using %s", name, raw, default)
        return default
    if value <= 0:
        logger.warning("idle_router: %s=%r must be greater than 0, using %s", name, raw, default)
        return default
    return value


def _port(env: Mapping[str, str], name: str) -> int | None:
    raw = env.get(name)
    if raw is None or raw.strip() == "":
        return None
    try:
        port = int(raw)
    except ValueError:
        port = -1
    if not 0 < port < 65536:
        logger.warning("idle_router: %s=%r is not a valid port, status endpoint disabled", name, raw)
        return None
    return port


@dataclass(frozen=True)
class Settings:
    groups: frozenset[str] = frozenset()
    stale_seconds: float = DEFAULT_STALE_SECONDS
    session_memory_seconds: float = DEFAULT_SESSION_MEMORY_SECONDS
    log_level: str = "INFO"
    status_host: str = "127.0.0.1"
    status_port: int | None = None
    test_raise: bool = False

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> "Settings":
        env = os.environ if env is None else env
        groups = frozenset(g.strip() for g in env.get("IDLE_ROUTER_GROUPS", DEFAULT_GROUPS).split(",") if g.strip())
        return cls(
            groups=groups,
            stale_seconds=_number(env, "IDLE_ROUTER_STALE_SECONDS", DEFAULT_STALE_SECONDS),
            session_memory_seconds=_number(env, "IDLE_ROUTER_SESSION_MEMORY_SECONDS", DEFAULT_SESSION_MEMORY_SECONDS),
            log_level=(env.get("IDLE_ROUTER_LOG_LEVEL") or "INFO").strip().upper(),
            status_host=(env.get("IDLE_ROUTER_STATUS_HOST") or "127.0.0.1").strip(),
            status_port=_port(env, "IDLE_ROUTER_STATUS_PORT"),
            test_raise=(env.get("IDLE_ROUTER_TEST_RAISE") or "").strip().lower() in {"1", "true", "yes"},
        )
