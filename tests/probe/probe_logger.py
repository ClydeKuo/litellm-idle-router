"""Task 1 probe: records which CustomLogger hooks fire, and with which ids, on LiteLLM 1.113.3."""

from __future__ import annotations

import json
import os
import time
from collections.abc import Mapping
from typing import Any

import litellm
from litellm.integrations.custom_logger import CustomLogger

OUT = os.environ.get("PROBE_OUT", "probe.jsonl")


def _get(obj: Any, *path: str) -> Any:
    for key in path:
        if isinstance(obj, Mapping):
            obj = obj.get(key)
        else:
            obj = getattr(obj, key, None)
        if obj is None:
            return None
    return obj


def _tag(kwargs: Any) -> str | None:
    import re

    text = json.dumps(_get(kwargs, "messages") or _get(kwargs, "input") or "", default=str)
    m = re.search(r"\[\[tag=([^\]]*)\]\]", text)
    return m.group(1) if m else None


def _ids(kwargs: Any) -> dict[str, Any]:
    if not isinstance(kwargs, Mapping):
        return {"type": type(kwargs).__name__}
    md = kwargs.get("metadata") if isinstance(kwargs.get("metadata"), Mapping) else {}
    lmd = kwargs.get("litellm_metadata") if isinstance(kwargs.get("litellm_metadata"), Mapping) else {}
    lp = kwargs.get("litellm_params") if isinstance(kwargs.get("litellm_params"), Mapping) else {}
    slo = kwargs.get("standard_logging_object") if isinstance(kwargs.get("standard_logging_object"), Mapping) else {}
    return {
        "tag": _tag(kwargs),
        "call_id": kwargs.get("litellm_call_id"),
        "lp.call_id": lp.get("litellm_call_id"),
        "model_info.id": _get(kwargs, "model_info", "id"),
        "lp.model_info.id": _get(lp, "model_info", "id"),
        "md.model_info.id": _get(md, "model_info", "id"),
        "lp.md.model_info.id": _get(lp, "metadata", "model_info", "id"),
        "md.deployment": md.get("deployment"),
        "md.model_group": md.get("model_group"),
        "lmd.model_group": lmd.get("model_group"),
        "lp.md.model_group": _get(lp, "metadata", "model_group"),
        "slo.model_id": slo.get("model_id"),
        "slo.model_group": slo.get("model_group"),
        "slo.id": slo.get("id"),
        "md.session_id": md.get("session_id") or lmd.get("session_id"),
        "model": kwargs.get("model"),
        "keys": sorted(str(k) for k in kwargs.keys())[:80],
        "md.keys": sorted(str(k) for k in md.keys())[:80],
        "lmd.keys": sorted(str(k) for k in lmd.keys())[:80],
    }


def record(hook: str, kwargs: Any, **extra: Any) -> None:
    line = {"hook": hook, "t": time.monotonic(), **_ids(kwargs), **extra}
    with open(OUT, "a") as f:  # probe only: tiny local append, blocking is irrelevant here
        f.write(json.dumps(line, default=str) + "\n")


class Probe(CustomLogger):
    logs_every_failed_attempt = True

    def __init__(self) -> None:
        super().__init__()
        self._order_logged = False

    def filters_deployments_for(self, request_kwargs: Mapping[str, object]) -> bool:
        record("filters_deployments_for", request_kwargs)
        return True

    async def async_filter_deployments(self, model, healthy_deployments, messages, request_kwargs=None, parent_otel_span=None):
        if not self._order_logged:
            self._order_logged = True
            record("callback_order", {}, order=[type(c).__name__ for c in litellm.callbacks])
        record(
            "filter",
            request_kwargs or {},
            group=model,
            candidates=[_get(d, "model_info", "id") for d in healthy_deployments],
            messages_tag=_tag({"messages": messages}),
        )
        return healthy_deployments

    async def async_log_pre_api_call(self, model, messages, kwargs):
        record("log_pre_api_call", kwargs)

    async def async_pre_call_deployment_hook(self, kwargs, call_type):
        record("pre_call_deployment_hook", kwargs, call_type=str(call_type))
        return None

    async def async_post_call_success_deployment_hook(self, request_data, response, call_type):
        record("success_deployment_hook", request_data, response_type=type(response).__name__)
        return None

    async def async_post_call_failure_deployment_hook(self, request_data, exception, call_type, fallback_depth=None):
        record("failure_deployment_hook", request_data, exc=type(exception).__name__)

    async def async_log_success_event(self, kwargs, response_obj, start_time, end_time):
        record("log_success", kwargs)

    async def async_log_failure_event(self, kwargs, response_obj, start_time, end_time):
        record("log_failure", kwargs)

    async def async_log_failed_attempt(self, kwargs, start_time, end_time):
        record("log_failed_attempt", kwargs)

    async def async_post_call_failure_hook(self, request_data, original_exception, user_api_key_dict, traceback_str=None):
        record("post_call_failure_hook", request_data, exc=type(original_exception).__name__)

    async def async_post_call_success_hook(self, data, user_api_key_dict, response):
        record("post_call_success_hook", data)

    async def async_post_call_streaming_iterator_hook(self, user_api_key_dict, response, request_data):
        record("stream_iter_start", request_data)
        how = "completed"
        try:
            async for item in response:
                yield item
        except BaseException as e:  # noqa: BLE001 - probe records everything
            how = type(e).__name__
            raise
        finally:
            record("stream_iter_finally", request_data, how=how)


probe_instance = Probe()
