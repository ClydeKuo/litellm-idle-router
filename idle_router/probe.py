"""Ask each backend how busy it is: build the probe URL, fetch all cards in parallel, parse the JSON."""

from __future__ import annotations

import asyncio
import json
import math
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any
from urllib.parse import urlsplit

import httpx

from idle_router.settings import Settings


@dataclass(frozen=True)
class ProbeResult:
    load: float | None  # sum of the configured load fields; None when the probe failed
    ready: bool
    error: str | None  # None when the reply was usable (see the error strings in parse_probe / probe_one)
    probed_at: float

    @property
    def ok(self) -> bool:
        return self.error is None and self.ready


def probe_url(api_base: Any, path: str) -> str | None:
    """Origin (scheme://host[:port]) of ``api_base`` followed by ``path``; None if unusable."""
    if not isinstance(api_base, str) or not api_base:
        return None
    try:
        parts = urlsplit(api_base)
        parts.port  # noqa: B018 - raises ValueError on a non-numeric port
    except ValueError:
        return None
    if not parts.scheme or not parts.hostname:
        return None
    return f"{parts.scheme}://{parts.netloc}{path}"


def _failed(error: str, now: float) -> ProbeResult:
    return ProbeResult(load=None, ready=False, error=error, probed_at=now)


def parse_probe(
    status: int, body: bytes, load_fields: Sequence[str], ready_field: str | None, now: float
) -> ProbeResult:
    if status != 200:
        return _failed(f"http_{status}", now)
    try:
        data = json.loads(body)
    except (ValueError, UnicodeDecodeError):
        return _failed("bad_json", now)
    if not isinstance(data, dict):
        return _failed("not_object", now)
    load = 0.0
    for name in load_fields:
        if name not in data:
            return _failed(f"missing:{name}", now)
        value = data[name]
        if isinstance(value, bool) or not isinstance(value, int | float) or not math.isfinite(value):
            return _failed(f"not_number:{name}", now)
        if value < 0:
            return _failed(f"negative:{name}", now)
        load += value
    ready = True
    if ready_field is not None and ready_field in data:
        flag = data[ready_field]
        if not isinstance(flag, bool):
            return _failed("ready_not_bool", now)
        ready = flag
    return ProbeResult(load=load, ready=ready, error=None, probed_at=now)


async def probe_one(client: httpx.AsyncClient, url: str | None, settings: Settings, now: float) -> ProbeResult:
    if url is None:
        return _failed("no_url", now)
    try:
        # One deadline for the whole probe (httpx's own timeout applies per phase: connect, each read, ...).
        async with asyncio.timeout(settings.probe_timeout_seconds):
            r = await client.get(url, timeout=settings.probe_timeout_seconds)
    except (TimeoutError, httpx.TimeoutException):
        return _failed("timeout", now)
    except (httpx.HTTPError, OSError):
        return _failed("connect", now)
    except Exception:  # noqa: BLE001 - e.g. httpx.InvalidURL: one bad card must never sink the others
        return _failed("error", now)
    return parse_probe(r.status_code, r.content, settings.probe_load_fields, settings.probe_ready_field, now)


async def probe_all(
    client: httpx.AsyncClient, urls: Mapping[str, str | None], settings: Settings, now: float
) -> dict[str, ProbeResult]:
    cards = list(urls)
    results = await asyncio.gather(*(probe_one(client, urls[card], settings, now) for card in cards))
    return dict(zip(cards, results, strict=True))
