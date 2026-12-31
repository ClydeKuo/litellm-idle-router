"""Read-only status endpoint (``GET /status``), stdlib asyncio only, served on LiteLLM's event loop."""

from __future__ import annotations

import asyncio
import json
import logging
import time
from collections.abc import Callable, Mapping
from typing import Any

from idle_router.store import InFlightStore

logger = logging.getLogger("idle_router")

VERSION = "0.2.0"
_READ_TIMEOUT = 5.0
_REASONS = {200: "OK", 400: "Bad Request", 404: "Not Found", 405: "Method Not Allowed"}


def render(
    store: InFlightStore,
    now: float,
    probes: Mapping[str, Mapping[str, Any]] | None = None,
    last_assigned: Mapping[str, Mapping[str, float]] | None = None,
) -> dict[str, Any]:
    """JSON view of the store. ``now`` is on the store's (monotonic) clock. For probe groups, ``probes``
    (group -> card -> ProbeResult) and ``last_assigned`` (group -> card -> time) add fields per card."""
    wall_offset = time.time() - now
    probes = probes or {}
    last_assigned = last_assigned or {}
    groups: dict[str, Any] = {}
    for group, cards in store.dump(now).items():
        out: dict[str, Any] = {}
        for card, s in sorted(cards.items()):
            entry: dict[str, Any] = {
                "in_flight": s.in_flight,
                "slots": [{"call_id": call, "age_s": round(now - started, 3)} for call, started in s.slots],
                "last_end_unix": None if s.last_end is None else s.last_end + wall_offset,
                "idle_s": None if s.last_end is None else round(max(0.0, now - s.last_end), 3),
            }
            probe = probes.get(group, {}).get(card)
            if probe is not None:
                entry.update(
                    backend_load=probe.load,
                    ready=probe.ready,
                    probe_error=probe.error,
                    probed_age_s=round(max(0.0, now - probe.probed_at), 3),
                )
            assigned = last_assigned.get(group, {}).get(card)
            if assigned is not None:
                entry["last_assigned_age_s"] = round(max(0.0, now - assigned), 3)
            out[card] = entry
        groups[group] = out
    return {"version": VERSION, "groups": groups}


async def _respond(writer: asyncio.StreamWriter, status: int, body: dict[str, Any] | None = None) -> None:
    payload = json.dumps(body if body is not None else {"error": _REASONS[status]}).encode()
    head = (
        f"HTTP/1.1 {status} {_REASONS[status]}\r\nContent-Type: application/json\r\n"
        f"Content-Length: {len(payload)}\r\nConnection: close\r\n\r\n"
    ).encode()
    writer.write(head + payload)
    await writer.drain()


def _handler(dump: Callable[[], dict[str, Any]]):
    async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            try:
                head = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), _READ_TIMEOUT)
            except (asyncio.IncompleteReadError, asyncio.LimitOverrunError, TimeoutError):
                return
            parts = head.split(b"\r\n", 1)[0].split(b" ")
            if len(parts) != 3 or not parts[2].startswith(b"HTTP/"):
                await _respond(writer, 400)
                return
            method, target = parts[0], parts[1].split(b"?", 1)[0]
            if target != b"/status":
                await _respond(writer, 404)
            elif method != b"GET":
                await _respond(writer, 405)
            else:
                await _respond(writer, 200, dump())
        except Exception as e:  # noqa: BLE001 - never let the status page hurt the gateway
            logger.warning("idle_router status request failed error=%r", e)
        finally:
            try:
                writer.close()
            except Exception:  # noqa: BLE001
                pass

    return handle


async def start_status_server(host: str, port: int, dump: Callable[[], dict[str, Any]]) -> asyncio.Server | None:
    try:
        server = await asyncio.start_server(_handler(dump), host, port)
    except OSError as e:
        logger.error("idle_router status endpoint not started on %s:%s error=%r", host, port, e)
        return None
    logger.info("idle_router status endpoint on http://%s:%s/status", host, port)
    return server
