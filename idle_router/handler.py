"""The LiteLLM callback: idle-first card selection for new sessions of enabled model groups."""

from __future__ import annotations

import asyncio
import logging
import random
import sys
import time
from collections.abc import Awaitable, Callable, Mapping
from typing import Any

import httpx
import litellm
from litellm.integrations.custom_logger import CustomLogger

from idle_router import request_info as ri
from idle_router import status_server
from idle_router.probe import ProbeResult, probe_all, probe_url
from idle_router.selector import choose, choose_probe
from idle_router.settings import Settings
from idle_router.store import CardState, InFlightStore, MemoryInFlightStore

logger = logging.getLogger("idle_router")

SessionKey = tuple[str, str | None, str]  # (group, caller key, session id)
Prober = Callable[[Mapping[str, str | None], float], Awaitable[dict[str, ProbeResult]]]


def configure_logging(level: str) -> None:
    logger.setLevel(getattr(logging, level, logging.INFO))
    if not logger.handlers:
        handler = logging.StreamHandler(sys.stderr)
        handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(message)s"))
        logger.addHandler(handler)
        logger.propagate = False


def _affinity_check() -> CustomLogger | None:
    try:
        from litellm.router_utils.pre_call_checks.deployment_affinity_check import DeploymentAffinityCheck
    except ImportError:
        return None
    return next((cb for cb in litellm.callbacks if isinstance(cb, DeploymentAffinityCheck)), None)


class IdleRouter(CustomLogger):
    # Ask LiteLLM to call async_log_failed_attempt for every failed attempt, not only the last one.
    logs_every_failed_attempt = True

    def __init__(
        self,
        settings: Settings,
        store: InFlightStore | None = None,
        rng: random.Random | None = None,
        clock: Callable[[], float] = time.monotonic,
        prober: Prober | None = None,
    ) -> None:
        super().__init__()
        self.settings = settings
        self.clock = clock
        self.rng = rng or random.Random()
        self.store: InFlightStore = store or MemoryInFlightStore(settings.stale_seconds, on_expire=self._on_expire)
        self._sessions: dict[SessionKey, tuple[str, float]] = {}  # -> (card, expires)
        self._status_started = False
        self._status_task: asyncio.Task | None = None
        self._client: httpx.AsyncClient | None = None
        self.prober: Prober = prober or self._probe_backends
        self.last_assigned: dict[str, dict[str, float]] = {}  # probe group -> card -> time of last pick
        self.last_probes: dict[str, dict[str, ProbeResult]] = {}  # probe group -> card -> last probe result
        configure_logging(settings.log_level)
        if not settings.groups:
            logger.warning("idle_router: IDLE_ROUTER_GROUPS is empty, the plugin will not route any group")

    # -- status endpoint -------------------------------------------------------------------------

    def _ensure_status_server(self) -> None:
        if self._status_started or self.settings.status_port is None:
            return
        self._status_started = True
        try:
            self._status_task = asyncio.get_running_loop().create_task(
                status_server.start_status_server(
                    self.settings.status_host,
                    self.settings.status_port,
                    lambda: status_server.render(
                        self.store, self.clock(), probes=self.last_probes, last_assigned=self.last_assigned
                    ),
                )
            )
        except Exception as e:  # noqa: BLE001
            logger.error("idle_router status endpoint not started error=%r", e)

    async def close_status_server(self) -> None:
        task, self._status_task = self._status_task, None
        if task is None:
            return
        try:
            server = await task
            if server is not None:
                server.close()
                await server.wait_closed()
        except Exception as e:  # noqa: BLE001
            logger.warning("idle_router status endpoint close failed error=%r", e)

    async def async_setup_proxy(self) -> None:
        """Proxy startup: open the status endpoint before traffic. Must never raise (it would abort startup)."""
        try:
            self._ensure_status_server()
            if self._status_task is not None:
                await self._status_task
        except Exception as e:  # noqa: BLE001
            logger.error("idle_router status endpoint not started error=%r", e)
        return None

    async def async_close_proxy(self) -> None:
        await self.close_status_server()
        client, self._client = self._client, None
        if client is not None:
            await client.aclose()

    # -- backend load probe ----------------------------------------------------------------------

    async def _probe_backends(self, urls: Mapping[str, str | None], now: float) -> dict[str, ProbeResult]:
        if self._client is None:
            # Backends are on the local network: never route probes through proxy env vars.
            self._client = httpx.AsyncClient(trust_env=False)
        return await probe_all(self._client, urls, self.settings, now)

    # -- helpers ---------------------------------------------------------------------------------

    def enabled(self, group: str | None) -> bool:
        return self.settings.routes(group)

    @staticmethod
    def _on_expire(group: str, card: str, call_id: str, age: float) -> None:
        logger.warning("idle_router stale slot expired group=%s card=%s call=%s age_s=%.0f", group, card, call_id, age)

    def _remembered(self, key: SessionKey | None, cards: list[str], now: float) -> str | None:
        if key is None:
            return None
        entry = self._sessions.get(key)
        if entry is None:
            return None
        card, expires = entry
        if expires <= now:
            del self._sessions[key]
            return None
        return card if card in cards else None

    def _remember(self, key: SessionKey | None, card: str, now: float) -> None:
        if key is None:
            return
        if len(self._sessions) > 10_000:
            for k in [k for k, (_, exp) in self._sessions.items() if exp <= now]:
                del self._sessions[k]
        self._sessions[key] = (card, now + self.settings.session_memory_seconds)

    def _describe(self, states: dict[str, CardState], now: float) -> str:
        parts = []
        for card, s in states.items():
            idle = "never" if s.last_end is None else f"{max(0.0, now - s.last_end):.1f}s"
            parts.append(f"{card}:{s.in_flight}/{idle}")
        return " ".join(parts)

    @staticmethod
    def _describe_probe(states: dict[str, CardState], probes: Mapping[str, ProbeResult]) -> str:
        parts = []
        for card, s in states.items():
            p = probes.get(card)
            if p is None:
                parts.append(f"{card}:-+{s.in_flight}/none")
                continue
            load = "-" if p.load is None else f"{p.load:g}"
            state = "ok" if p.ok else (p.error or "not_ready")
            parts.append(f"{card}:{load}+{s.in_flight}/{state}")
        return " ".join(parts)

    def _log(self, group: str, session: str | None, reason: str, chosen: str, cards: str) -> None:
        logger.info(
            "idle_router group=%s session=%s reason=%s chosen=%s cards=%s",
            group, (session or "-")[:8], reason, chosen, cards,
        )

    # -- selection -------------------------------------------------------------------------------

    async def async_filter_deployments(
        self,
        model: str,
        healthy_deployments: list,
        messages: Any,
        request_kwargs: dict | None = None,
        parent_otel_span: Any = None,
    ) -> list:
        group = model
        session: str | None = None
        try:
            self._ensure_status_server()
            if not self.enabled(group):
                return healthy_deployments
            kwargs = request_kwargs or {}
            session = ri.session_id(kwargs)
            if self.settings.test_raise:
                raise RuntimeError("idle_router test raise")
            bound = ri.bound_field(kwargs)
            if bound is not None:
                # Status/content of a video job, a stored response, a file...: LiteLLM sends it back to the
                # deployment that owns the object. Picking a card here would send it to the wrong one.
                self._log(group, session, "bound", "-", bound)
                return healthy_deployments
            if len(healthy_deployments) <= 1:
                chosen = ri.deployment_id(healthy_deployments[0]) if healthy_deployments else "-"
                self._log(group, session, "single", chosen or "-", "")
                return healthy_deployments

            affinity = _affinity_check()
            if affinity is not None:
                narrowed = await affinity.async_filter_deployments(
                    model=model,
                    healthy_deployments=list(healthy_deployments),
                    messages=messages,
                    request_kwargs=kwargs,
                    parent_otel_span=parent_otel_span,
                )
                if isinstance(narrowed, list) and len(narrowed) == 1:
                    self._log(group, session, "pinned", ri.deployment_id(narrowed[0]) or "?", "")
                    return narrowed

            failed = ri.failed_cards(kwargs)
            by_card = {}
            for deployment in healthy_deployments:
                card = ri.deployment_id(deployment)
                if card is not None and card not in failed and card not in by_card:
                    by_card[card] = deployment
            if not by_card:
                self._log(group, session, "all_failed", "-", ",".join(sorted(failed)))
                return healthy_deployments
            now = self.clock()
            key: SessionKey | None = (group, ri.caller_key(kwargs), session) if session else None
            chosen = self._remembered(key, list(by_card), now)
            reason = "same_session"
            probes: dict[str, ProbeResult] | None = None
            if chosen is None and self.settings.probes(group):
                urls = {card: probe_url(ri.api_base(d), self.settings.probe_path) for card, d in by_card.items()}
                probes = await self.prober(urls, now)
                now = self.clock()
                # From here to the acquire there is no await: picks that finished while we were probing are
                # in this snapshot, and concurrent requests see this pick.
                states = self.store.snapshot(group, by_card, now)
                chosen = self._remembered(key, list(by_card), now)  # same new session picked meanwhile?
                if chosen is None:
                    chosen = choose_probe(states, probes, self.last_assigned.get(group, {}), self.rng)
                    reason = "picked_probe" if any(p.ok for p in probes.values()) else "picked_probe_blind"
            else:
                # From here to the acquire there is no await: concurrent requests see this pick.
                states = self.store.snapshot(group, by_card, now)
                if chosen is None:
                    chosen = choose(states, self.rng)
                    reason = "picked"
            call = ri.call_id(kwargs)
            if call is not None:  # without an id no hook could release it; the send hook may still count it
                self.store.acquire(group, chosen, call, now)
            self._remember(key, chosen, now)
            if self.settings.probes(group):
                self.last_assigned.setdefault(group, {})[chosen] = now
            if probes is not None:
                self.last_probes.setdefault(group, {}).update(probes)
                self._log(group, session, reason, chosen, self._describe_probe(states, probes))
            else:
                self._log(group, session, reason, chosen, self._describe(states, now))
            return [by_card[chosen]]
        except Exception as e:  # noqa: BLE001 - F9: never fail a request
            logger.warning(
                "idle_router group=%s session=%s reason=error_fallback error=%r", group, (session or "-")[:8], e
            )
            return healthy_deployments

    # -- counting --------------------------------------------------------------------------------

    def _acquire_sent(self, kwargs: Any) -> None:
        try:
            self._ensure_status_server()
            group = ri.model_group(kwargs)
            if not self.enabled(group):
                return
            card, call = ri.card_id(kwargs), ri.call_id(kwargs)
            if card is None or call is None:
                return
            self.store.acquire(group, card, call, self.clock())  # type: ignore[arg-type]  # enabled() => str
        except Exception as e:  # noqa: BLE001
            logger.warning("idle_router acquire failed error=%r", e)

    def _release(self, kwargs: Any, hook: str) -> None:
        try:
            call = ri.call_id(kwargs)
            if call is None:
                return
            # Match on (call id, card) only: the group in a hook's metadata may differ from the one the
            # filter acquired under (aliases, fallback hops).
            card, now = ri.card_id(kwargs), self.clock()
            if card is not None:
                self.store.release_card(card, call, now)
            else:
                self.store.release_call(call, now)
        except Exception as e:  # noqa: BLE001
            logger.warning("idle_router release failed hook=%s error=%r", hook, e)

    async def async_pre_call_deployment_hook(self, kwargs: dict, call_type: Any) -> dict | None:
        self._acquire_sent(kwargs)
        return None

    async def async_post_call_success_deployment_hook(self, request_data: dict, response: Any, call_type: Any) -> Any:
        self._release(request_data, "success_deployment")
        return None

    async def async_post_call_failure_deployment_hook(
        self, request_data: Any, exception: Exception, call_type: Any, fallback_depth: int | None = None
    ) -> None:
        self._release(request_data, "failure_deployment")

    async def async_log_success_event(self, kwargs: Any, response_obj: Any, start_time: Any, end_time: Any) -> None:
        self._release(kwargs, "log_success")

    async def async_log_failure_event(self, kwargs: Any, response_obj: Any, start_time: Any, end_time: Any) -> None:
        self._release(kwargs, "log_failure")

    async def async_log_failed_attempt(self, kwargs: Any, start_time: Any, end_time: Any) -> None:
        self._release(kwargs, "log_failed_attempt")

    async def async_post_call_streaming_iterator_hook(self, user_api_key_dict: Any, response: Any, request_data: Any):
        try:
            call = ri.call_id(request_data)
        except Exception:  # noqa: BLE001
            call = None
        try:
            async for item in response:
                yield item
        finally:
            if call is not None:
                try:
                    self.store.release_call(call, self.clock())
                except Exception as e:  # noqa: BLE001
                    logger.warning("idle_router release failed hook=stream error=%r", e)
