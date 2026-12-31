"""Shared fixtures for handler tests."""

from __future__ import annotations

import asyncio
from typing import Any

from litellm.router_utils.pre_call_checks.deployment_affinity_check import DeploymentAffinityCheck

GROUP = "gpu-pool"


def deployments(n: int = 5, group: str = GROUP) -> list[dict[str, Any]]:
    return [{"model_name": group, "model_info": {"id": f"card-{i}"}} for i in range(1, n + 1)]


def filter_kwargs(call_id: str, session_id: str | None = None, key_hash: str = "hash-a", group: str = GROUP) -> dict:
    md: dict[str, Any] = {"model_group": group, "user_api_key_hash": key_hash}
    if session_id is not None:
        md["session_id"] = session_id
    return {"litellm_call_id": call_id, "litellm_metadata": md, "model": group}


def sent_kwargs(call_id: str, card: str, group: str = GROUP, session_id: str | None = None) -> dict:
    """Shape of async_pre_call_deployment_hook / failure / success deployment hook kwargs (probe results)."""
    md: dict[str, Any] = {"model_group": group, "model_info": {"id": card}, "user_api_key_hash": "hash-a"}
    if session_id is not None:
        md["session_id"] = session_id
    return {"litellm_call_id": call_id, "model_info": {"id": card}, "litellm_metadata": md, "model": "openai/x"}


def logged_kwargs(call_id: str, card: str, group: str = GROUP) -> dict:
    """Shape of async_log_success_event / async_log_failure_event kwargs (probe results)."""
    return {
        "litellm_call_id": call_id,
        "litellm_params": {"model_info": {"id": card}, "metadata": {"model_group": group}},
        "model": "fake-model",
        "standard_logging_object": {"model_group": group, "model_id": card},
    }


def stream_request_data(call_id: str, card: str, group: str = GROUP) -> dict:
    return {
        "litellm_call_id": call_id,
        "litellm_metadata": {"model_group": group, "model_info": {"id": card}, "deployment": "openai/x"},
        "model": group,
    }


class FakeAffinity(DeploymentAffinityCheck):
    """A DeploymentAffinityCheck whose filter answer the test controls."""

    def __init__(self, pinned: dict[str, str] | None = None, yield_first: bool = True) -> None:  # noqa: D107
        self.pinned = pinned or {}  # session_id -> card
        self.yield_first = yield_first
        self.calls = 0

    async def async_filter_deployments(self, model, healthy_deployments, messages, request_kwargs=None, parent_otel_span=None):
        self.calls += 1
        if self.yield_first:
            await asyncio.sleep(0)
        sid = (request_kwargs or {}).get("litellm_metadata", {}).get("session_id")
        card = self.pinned.get(sid)
        for d in healthy_deployments:
            if d["model_info"]["id"] == card:
                return [d]
        return healthy_deployments


class Clock:
    def __init__(self, t: float = 1000.0) -> None:
        self.t = t

    def __call__(self) -> float:
        return self.t


def deployments_with_base(n: int = 5, group: str = GROUP) -> list[dict[str, Any]]:
    return [
        {"model_name": group, "litellm_params": {"api_base": f"http://{d['model_info']['id']}:8000/v1"}, **d}
        for d in deployments(n, group)
    ]


class FakeProber:
    """Stands in for probe_all: records the URLs it was asked for and answers from ``results``."""

    def __init__(self, results: dict | None = None, yield_first: bool = False, error: Exception | None = None) -> None:
        self.results = results or {}
        self.yield_first = yield_first
        self.error = error
        self.calls: list[dict[str, str | None]] = []

    async def __call__(self, urls, now):
        self.calls.append(dict(urls))
        if self.yield_first:
            await asyncio.sleep(0)
        if self.error is not None:
            raise self.error
        from idle_router.probe import ProbeResult

        missing = ProbeResult(load=None, ready=False, error="timeout", probed_at=now)
        return {card: self.results.get(card, missing) for card in urls}
