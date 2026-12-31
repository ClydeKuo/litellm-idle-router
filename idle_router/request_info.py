"""Read ids out of the kwargs LiteLLM 1.113.3 passes to hooks (paths: docs/probe-results.md)."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any


def _get(obj: Any, *path: str) -> Any:
    for key in path:
        if not isinstance(obj, Mapping):
            return None
        obj = obj.get(key)
    return obj


def _str(value: Any) -> str | None:
    return value if isinstance(value, str) and value else None


def _metadata_dicts(kwargs: Any) -> list[Mapping[str, Any]]:
    out = [m for key in ("litellm_metadata", "metadata") if isinstance(m := _get(kwargs, key), Mapping)]
    if isinstance(lp_md := _get(kwargs, "litellm_params", "metadata"), Mapping):
        out.append(lp_md)
    return out


def call_id(kwargs: Any) -> str | None:
    return _str(_get(kwargs, "litellm_call_id")) or _str(_get(kwargs, "litellm_params", "litellm_call_id"))


def card_id(kwargs: Any) -> str | None:
    for path in (("model_info", "id"), ("litellm_params", "model_info", "id")):
        if found := _str(_get(kwargs, *path)):
            return found
    for md in _metadata_dicts(kwargs):
        if found := _str(_get(md, "model_info", "id")):
            return found
    return _str(_get(kwargs, "standard_logging_object", "model_id"))


def model_group(kwargs: Any) -> str | None:
    for md in _metadata_dicts(kwargs):
        if found := _str(md.get("model_group")):
            return found
    return _str(_get(kwargs, "standard_logging_object", "model_group"))


def deployment_id(deployment: Any) -> str | None:
    return _str(_get(deployment, "model_info", "id"))


def _affinity_cls() -> Any:
    try:
        from litellm.router_utils.pre_call_checks.deployment_affinity_check import DeploymentAffinityCheck
    except ImportError:
        return None
    return DeploymentAffinityCheck


def session_id(request_kwargs: Any) -> str | None:
    """Session id exactly as LiteLLM's session affinity reads it (fallback: metadata ``session_id``)."""
    cls = _affinity_cls()
    if cls is not None and isinstance(request_kwargs, Mapping):
        try:
            return cls._get_session_id_from_request_kwargs(request_kwargs)
        except Exception:  # noqa: BLE001 - private helper may change between versions
            pass
    for md in _metadata_dicts(request_kwargs):
        if found := md.get("session_id"):
            return str(found)
    return None


def caller_key(request_kwargs: Any) -> str | None:
    """The caller scope LiteLLM uses for session pins (API key hash, or user id)."""
    cls = _affinity_cls()
    if cls is not None and isinstance(request_kwargs, Mapping):
        try:
            return cls.get_user_key_from_request_kwargs(request_kwargs)
        except Exception:  # noqa: BLE001
            pass
    for md in _metadata_dicts(request_kwargs):
        if found := md.get("user_api_key_hash"):
            return str(found)
    return None


# Request fields that point at an object living on one specific deployment (a video job, a stored
# response, an uploaded file, ...). LiteLLM routes such a request back to that deployment itself, using
# the id; the plugin must leave these requests alone or it would send them to a card that does not have
# the object (a "not found" error).
BOUND_FIELDS = (
    "video_id",              # GET/DELETE /v1/videos/{id}, /content, remix, edit, extend
    "previous_response_id",  # Responses API continuation
    "response_id",           # GET/DELETE /v1/responses/{id}, cancel, input_items
    "file_id",
    "batch_id",
    "container_id",
)


def bound_field(request_kwargs: Any) -> str | None:
    """The first field that ties this request to an existing object on one deployment, or None."""
    if not isinstance(request_kwargs, Mapping):
        return None
    return next((name for name in BOUND_FIELDS if _str(request_kwargs.get(name))), None)


def failed_cards(request_kwargs: Any) -> frozenset[str]:
    """Deployments that already failed in this request (LiteLLM passes them in, it does not remove them)."""
    if not isinstance(request_kwargs, Mapping):
        return frozenset()
    try:
        from litellm.litellm_core_utils.routing_common_utils import deployment_ids_failed_in_request

        return frozenset(deployment_ids_failed_in_request(request_kwargs))
    except Exception:  # noqa: BLE001 - helper may move between versions
        pass
    out: set[str] = set()
    for key in ("_excluded_deployment_ids", "_retry_skipped_deployment_ids"):
        value = request_kwargs.get(key)
        if isinstance(value, list | tuple | set | frozenset):
            out.update(v for v in value if isinstance(v, str))
    return frozenset(out)


def api_base(deployment: Any) -> str | None:
    return _str(_get(deployment, "litellm_params", "api_base"))
