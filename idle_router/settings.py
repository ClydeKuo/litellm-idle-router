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
DEFAULT_PROBE_PATH = "/health"
DEFAULT_PROBE_TIMEOUT_SECONDS = 0.5


def _list(env: Mapping[str, str], name: str) -> tuple[str, ...]:
    return tuple(dict.fromkeys(x.strip() for x in env.get(name, "").split(",") if x.strip()))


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
    probe_groups: frozenset[str] = frozenset()
    probe_path: str = DEFAULT_PROBE_PATH
    probe_load_fields: tuple[str, ...] = ()
    probe_ready_field: str | None = None
    probe_timeout_seconds: float = DEFAULT_PROBE_TIMEOUT_SECONDS

    @property
    def probe_active(self) -> bool:
        """Backend load probing is on: probe groups and the load fields to sum are both configured."""
        return bool(self.probe_groups and self.probe_load_fields)

    def probes(self, group: str | None) -> bool:
        return group is not None and self.probe_active and group in self.probe_groups

    def routes(self, group: str | None) -> bool:
        """The plugin picks cards for this group (idle-first, or by backend load for probe groups)."""
        # Probe groups are routed even when probing is inactive (no load fields): they fall back to idle-first.
        return group is not None and (group in self.groups or group in self.probe_groups)

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> "Settings":
        env = os.environ if env is None else env
        groups = frozenset(g.strip() for g in env.get("IDLE_ROUTER_GROUPS", DEFAULT_GROUPS).split(",") if g.strip())
        probe_groups = frozenset(_list(env, "IDLE_ROUTER_PROBE_GROUPS"))
        probe_load_fields = _list(env, "IDLE_ROUTER_PROBE_LOAD_FIELDS")
        if probe_groups and not probe_load_fields:
            logger.warning(
                "idle_router: IDLE_ROUTER_PROBE_GROUPS is set but IDLE_ROUTER_PROBE_LOAD_FIELDS is empty, "
                "backend load probing is disabled (those groups use idle-first)"
            )
        probe_path = (env.get("IDLE_ROUTER_PROBE_PATH") or DEFAULT_PROBE_PATH).strip() or DEFAULT_PROBE_PATH
        if not probe_path.startswith("/"):
            probe_path = "/" + probe_path
        return cls(
            groups=groups,
            stale_seconds=_number(env, "IDLE_ROUTER_STALE_SECONDS", DEFAULT_STALE_SECONDS),
            session_memory_seconds=_number(env, "IDLE_ROUTER_SESSION_MEMORY_SECONDS", DEFAULT_SESSION_MEMORY_SECONDS),
            log_level=(env.get("IDLE_ROUTER_LOG_LEVEL") or "INFO").strip().upper(),
            status_host=(env.get("IDLE_ROUTER_STATUS_HOST") or "127.0.0.1").strip(),
            status_port=_port(env, "IDLE_ROUTER_STATUS_PORT"),
            test_raise=(env.get("IDLE_ROUTER_TEST_RAISE") or "").strip().lower() in {"1", "true", "yes"},
            probe_groups=probe_groups,
            probe_path=probe_path,
            probe_load_fields=probe_load_fields,
            probe_ready_field=(env.get("IDLE_ROUTER_PROBE_READY_FIELD") or "").strip() or None,
            probe_timeout_seconds=_number(env, "IDLE_ROUTER_PROBE_TIMEOUT_SECONDS", DEFAULT_PROBE_TIMEOUT_SECONDS),
        )
