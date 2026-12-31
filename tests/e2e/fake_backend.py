"""Fake OpenAI-compatible inference card for tests.

Behaves like one single-GPU server with parallel 1: it handles one request at a time and queues the rest.
Behaviour is controlled by directives in the last user message text:

    [[tag=<str>]]      label recorded in the request log (used to find which card served a request)
    [[sleep=<sec>]]    processing time (default 0.2)
    [[status=<int>]]   reply with this HTTP status and an OpenAI-style error body
    [[hang]]           never reply (until the client goes away, max 120 s)
    [[chunks=<int>]]   number of content chunks when streaming (default 5)

Video API (like an OpenAI-compatible async video server): POST /v1/videos creates a job that exists
only on this card; GET /v1/videos/{id} and /content answer 404 "not found" on any other card.

Health (for the backend load probe): GET /health -> {"queued", "running", "ready"}, where
running counts video jobs still running (see "video_seconds").

Control endpoints: GET /_log, POST /_reset, POST /_control with any of
{"fail_next": n, "status": 500, "video_seconds": s, "health_queued": n, "health_ready": bool,
 "health_delay": s, "health_status": code}.
"""

from __future__ import annotations

import asyncio
import json
import re
import time
import uuid
from typing import Any

from aiohttp import web

_DIRECTIVE = re.compile(r"\[\[(\w+)(?:=([^\]]*))?\]\]")


def parse_directives(body: dict[str, Any]) -> dict[str, str]:
    """Directives anywhere in the conversation (chat ``messages`` or Responses ``input``); later ones win."""
    text = json.dumps(body.get("messages") if "messages" in body else body.get("input"), default=str)
    return {key: (value if value else "1") for key, value in _DIRECTIVE.findall(text)}


class FakeBackend:
    def __init__(self, name: str, port: int) -> None:
        self.name = name
        self.port = port
        self.log: list[dict[str, Any]] = []
        self.fail_next = 0
        self.fail_status = 500
        self._lock = asyncio.Lock()
        self._runner: web.AppRunner | None = None
        self.videos: dict[str, dict[str, Any]] = {}
        self._reset_health()

    def _reset_health(self) -> None:
        self.video_seconds = 0.0  # how long a new video job stays "in_progress"
        self.health_queued = 0
        self.health_ready = True
        self.health_delay = 0.0
        self.health_status = 200

    # -- lifecycle -------------------------------------------------------------------------------

    async def start(self) -> None:
        app = web.Application()
        app.router.add_post("/v1/chat/completions", self._chat)
        app.router.add_post("/chat/completions", self._chat)
        app.router.add_post("/v1/responses", self._responses)
        app.router.add_post("/responses", self._responses)
        for prefix in ("/v1", ""):
            app.router.add_post(f"{prefix}/videos", self._video_create)
            app.router.add_get(f"{prefix}/videos/{{video_id}}", self._video_status)
            app.router.add_get(f"{prefix}/videos/{{video_id}}/content", self._video_content)
        app.router.add_get("/v1/models", self._models)
        app.router.add_get("/models", self._models)
        app.router.add_get("/health", self._health)
        app.router.add_get("/_log", self._get_log)
        app.router.add_post("/_reset", self._reset)
        app.router.add_post("/_control", self._control)
        self._runner = web.AppRunner(app, handler_cancellation=True)
        await self._runner.setup()
        site = web.TCPSite(self._runner, "127.0.0.1", self.port, reuse_address=True)
        await site.start()

    async def stop(self) -> None:
        if self._runner is not None:
            await self._runner.cleanup()
            self._runner = None
        self._lock = asyncio.Lock()

    @property
    def running(self) -> bool:
        return self._runner is not None

    # -- control ---------------------------------------------------------------------------------

    async def _models(self, request: web.Request) -> web.Response:
        return web.json_response({"object": "list", "data": [{"id": "fake-model", "object": "model"}]})

    def _running_videos(self) -> int:
        now = time.time()
        return sum(1 for job in self.videos.values() if job["_done_at"] > now)

    async def _health(self, request: web.Request) -> web.Response:
        if self.health_delay:
            await asyncio.sleep(self.health_delay)
        if self.health_status != 200:
            return web.json_response({"error": "unhealthy"}, status=self.health_status)
        return web.json_response({
            "status": "ok", "ready": self.health_ready,
            "queued": self.health_queued, "running": self._running_videos(),
        })

    async def _get_log(self, request: web.Request) -> web.Response:
        return web.json_response(self.log)

    async def _reset(self, request: web.Request) -> web.Response:
        self.log.clear()
        self.videos.clear()
        self._reset_health()
        self.fail_next = 0
        return web.json_response({"ok": True})

    async def _control(self, request: web.Request) -> web.Response:
        body = await request.json()
        self.fail_next = int(body.get("fail_next", self.fail_next))
        self.fail_status = int(body.get("status", self.fail_status))
        self.video_seconds = float(body.get("video_seconds", self.video_seconds))
        self.health_queued = int(body.get("health_queued", self.health_queued))
        self.health_ready = bool(body.get("health_ready", self.health_ready))
        self.health_delay = float(body.get("health_delay", self.health_delay))
        self.health_status = int(body.get("health_status", self.health_status))
        return web.json_response({"ok": True})

    # -- video ---------------------------------------------------------------------------------------

    async def _video_create(self, request: web.Request) -> web.Response:
        if request.content_type == "application/json":
            body = await request.json()
        else:
            body = {k: v for k, v in (await request.post()).items() if isinstance(v, str)}
        video_id = f"vid_{self.name}_{uuid.uuid4().hex[:8]}"
        job = {
            "id": video_id, "object": "video", "model": str(body.get("model") or "fake-model"),
            "status": "completed", "progress": 100, "created_at": int(time.time()),
            "completed_at": int(time.time()), "expires_at": None, "error": None,
            "remixed_from_video_id": None, "seconds": "1", "size": str(body.get("size") or "960x544"),
        }
        job["_done_at"] = time.time() + self.video_seconds
        self.videos[video_id] = job
        self.log.append({"tag": None, "api": "video_create", "video_id": video_id, "status": 200, "outcome": "ok"})
        return web.json_response(self._public(job))

    def _public(self, job: dict[str, Any]) -> dict[str, Any]:
        running = job["_done_at"] > time.time()
        return {**{k: v for k, v in job.items() if not k.startswith("_")},
                "status": "in_progress" if running else "completed", "progress": 50 if running else 100}

    def _video_lookup(self, request: web.Request, api: str) -> dict[str, Any] | None:
        video_id = request.match_info["video_id"]
        job = self.videos.get(video_id)
        self.log.append({"tag": None, "api": api, "video_id": video_id, "status": 200 if job else 404,
                         "outcome": "ok" if job else "not_found"})
        return job

    @staticmethod
    def _video_not_found() -> web.Response:
        return web.json_response(
            {"error": {"message": "video not found", "type": "invalid_request_error"}}, status=404
        )

    async def _video_status(self, request: web.Request) -> web.Response:
        job = self._video_lookup(request, "video_status")
        return web.json_response(self._public(job)) if job else self._video_not_found()

    async def _video_content(self, request: web.Request) -> web.Response:
        job = self._video_lookup(request, "video_content")
        if not job:
            return self._video_not_found()
        return web.Response(body=b"FAKE-MP4 " + job["id"].encode(), content_type="video/mp4")

    # -- inference -------------------------------------------------------------------------------

    @staticmethod
    def _client_gone(request: web.Request) -> bool:
        transport = request.transport
        return transport is None or transport.is_closing()

    async def _wait(self, request: web.Request, seconds: float) -> bool:
        """Sleep in small steps; False if the client went away."""
        deadline = time.monotonic() + seconds
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return True
            if self._client_gone(request):
                return False
            await asyncio.sleep(min(0.05, remaining))

    async def _chat(self, request: web.Request) -> web.StreamResponse:
        return await self._handle(request, "chat")

    async def _responses(self, request: web.Request) -> web.StreamResponse:
        return await self._handle(request, "responses")

    async def _handle(self, request: web.Request, api: str) -> web.StreamResponse:
        body = await request.json()
        directives = parse_directives(body)
        stream = bool(body.get("stream"))
        entry: dict[str, Any] = {
            "tag": directives.get("tag"),
            "arrived": time.time(),
            "start": None,
            "end": None,
            "stream": stream,
            "api": api,
            "status": None,
            "outcome": None,
        }
        self.log.append(entry)
        try:
            async with self._lock:
                entry["start"] = time.time()
                return await self._serve(request, body, directives, stream, entry, api)
        finally:
            entry["end"] = time.time()
            if entry["outcome"] is None:
                entry["outcome"] = "aborted"

    async def _serve(
        self,
        request: web.Request,
        body: dict[str, Any],
        directives: dict[str, str],
        stream: bool,
        entry: dict[str, Any],
        api: str,
    ) -> web.StreamResponse:
        status = int(directives["status"]) if "status" in directives else None
        if status is None and self.fail_next > 0:
            self.fail_next -= 1
            status = self.fail_status
        if status is not None and status >= 400:
            entry["status"] = status
            entry["outcome"] = "error"
            return web.json_response(
                {"error": {"message": f"fake error {status} from {self.name}", "type": "server_error"}},
                status=status,
            )
        if "hang" in directives:
            await self._wait(request, 120)
            entry["outcome"] = "hang_end"
            raise web.HTTPServiceUnavailable()

        sleep = float(directives.get("sleep", "0.2"))
        n = max(1, int(directives.get("chunks", "5")))
        text = f"served-by {self.name}"
        words = [f"{text} " if i == 0 else f"part{i} " for i in range(n)]
        full_text = "".join(words)
        model = str(body.get("model") or "fake-model")
        fmt = _ChatFormat(model) if api == "chat" else _ResponsesFormat(model)

        if not stream:
            if not await self._wait(request, sleep):
                entry["outcome"] = "client_gone"
                return web.Response(status=499)
            entry["status"] = 200
            entry["outcome"] = "ok"
            return web.json_response(fmt.full(full_text))

        response = web.StreamResponse(headers={"Content-Type": "text/event-stream", "Cache-Control": "no-cache"})
        await response.prepare(request)
        entry["status"] = 200
        try:
            for event in fmt.start():
                await response.write(event)
            for word in words:
                if not await self._wait(request, sleep / n):
                    entry["outcome"] = "client_gone"
                    return response
                await response.write(fmt.delta(word))
            for event in fmt.end(full_text):
                await response.write(event)
            await response.write_eof()
            entry["outcome"] = "ok"
        except (ConnectionResetError, asyncio.CancelledError):
            entry["outcome"] = "client_gone"
            raise
        return response


_USAGE_CHAT = {"prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15}
_USAGE_RESP = {"input_tokens": 10, "output_tokens": 5, "total_tokens": 15}


def _sse(payload: dict[str, Any], event: str | None = None) -> bytes:
    head = f"event: {event}\n" if event else ""
    return f"{head}data: {json.dumps(payload)}\n\n".encode()


class _ChatFormat:
    def __init__(self, model: str) -> None:
        self.model = model
        self.id = f"chatcmpl-{uuid.uuid4().hex[:12]}"
        self.created = int(time.time())

    def _chunk(self, delta: dict[str, Any], finish: str | None = None, usage: bool = False) -> bytes:
        payload: dict[str, Any] = {
            "id": self.id, "object": "chat.completion.chunk", "created": self.created, "model": self.model,
            "choices": [{"index": 0, "delta": delta, "finish_reason": finish}],
        }
        if usage:
            payload["usage"] = _USAGE_CHAT
        return _sse(payload)

    def full(self, text: str) -> dict[str, Any]:
        return {
            "id": self.id, "object": "chat.completion", "created": self.created, "model": self.model,
            "choices": [{"index": 0, "message": {"role": "assistant", "content": text}, "finish_reason": "stop"}],
            "usage": _USAGE_CHAT,
        }

    def start(self) -> list[bytes]:
        return [self._chunk({"role": "assistant", "content": ""})]

    def delta(self, text: str) -> bytes:
        return self._chunk({"content": text})

    def end(self, text: str) -> list[bytes]:
        return [self._chunk({}, finish="stop", usage=True), b"data: [DONE]\n\n"]


class _ResponsesFormat:
    def __init__(self, model: str) -> None:
        self.model = model
        self.id = f"resp_{uuid.uuid4().hex[:16]}"
        self.item_id = f"msg_{uuid.uuid4().hex[:16]}"
        self.created = int(time.time())
        self.seq = 0

    def _response(self, status: str, text: str | None) -> dict[str, Any]:
        output = [] if text is None else [self._item(text, "completed")]
        return {
            "id": self.id, "object": "response", "created_at": self.created, "status": status, "model": self.model,
            "output": output, "usage": _USAGE_RESP if text is not None else None,
            "parallel_tool_calls": True, "tool_choice": "auto", "tools": [],
        }

    def _item(self, text: str, status: str) -> dict[str, Any]:
        return {
            "id": self.item_id, "type": "message", "role": "assistant", "status": status,
            "content": [{"type": "output_text", "text": text, "annotations": []}],
        }

    def _event(self, kind: str, **fields: Any) -> bytes:
        self.seq += 1
        return _sse({"type": kind, "sequence_number": self.seq, **fields}, event=kind)

    def full(self, text: str) -> dict[str, Any]:
        return self._response("completed", text)

    def start(self) -> list[bytes]:
        item = {"id": self.item_id, "type": "message", "role": "assistant", "status": "in_progress", "content": []}
        part = {"type": "output_text", "text": "", "annotations": []}
        return [
            self._event("response.created", response=self._response("in_progress", None)),
            self._event("response.in_progress", response=self._response("in_progress", None)),
            self._event("response.output_item.added", output_index=0, item=item),
            self._event("response.content_part.added", item_id=self.item_id, output_index=0, content_index=0, part=part),
        ]

    def delta(self, text: str) -> bytes:
        return self._event("response.output_text.delta", item_id=self.item_id, output_index=0, content_index=0, delta=text)

    def end(self, text: str) -> list[bytes]:
        part = {"type": "output_text", "text": text, "annotations": []}
        return [
            self._event("response.output_text.done", item_id=self.item_id, output_index=0, content_index=0, text=text),
            self._event("response.content_part.done", item_id=self.item_id, output_index=0, content_index=0, part=part),
            self._event("response.output_item.done", output_index=0, item=self._item(text, "completed")),
            self._event("response.completed", response=self._response("completed", text)),
        ]
