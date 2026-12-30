"""End-to-end harness: local redis-server, fake cards and a real LiteLLM proxy, all on 127.0.0.1."""

from __future__ import annotations

import asyncio
import json
import os
import shutil
import socket
import sys
import tempfile
import time
import uuid
from pathlib import Path
from typing import Any, Literal

import httpx
import yaml

from tests.e2e.fake_backend import FakeBackend

REPO_ROOT = Path(__file__).resolve().parents[2]
MASTER_KEY = "sk-test-master-key"
# Lines LiteLLM prints only when it has a database attached.
DATABASE_LOG_MARKERS = ("prisma migrate", "Datasource \"client\"", "Prisma migration lock")
POOL = "gpu-pool"
OTHER = "other-chat"
VIDEO = "video"


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def build_config(
    backends: dict[str, FakeBackend],
    redis_port: int,
    callbacks: list[str],
    timeout: float,
    num_retries: int = 2,
) -> dict[str, Any]:
    model_list: list[dict[str, Any]] = []
    for name, backend in backends.items():
        api_base = f"http://127.0.0.1:{backend.port}/v1"
        if name.startswith("card-"):
            group = POOL
        elif name.startswith("other-"):
            group = OTHER
        else:
            group = VIDEO
        entry: dict[str, Any] = {
            "model_name": group,
            "litellm_params": {
                "model": "openai/fake-model",
                "api_base": api_base,
                "api_key": "fake-key",
                "timeout": timeout,
                "stream_timeout": timeout,
            },
            "model_info": {"id": name},
        }
        if group == VIDEO:
            entry["litellm_params"].pop("stream_timeout")
            entry["model_info"].update({"mode": "video_generation", "disable_background_health_check": True})
        model_list.append(entry)
    return {
        "model_list": model_list,
        "litellm_settings": {
            "drop_params": False,
            "request_timeout": timeout,
            "num_retries": num_retries,
            "callbacks": callbacks,
        },
        "router_settings": {
            "routing_strategy": "simple-shuffle",
            "optional_pre_call_checks": ["session_affinity"],
            "deployment_affinity_ttl_seconds": 2592000,
            "session_affinity_repin_on_failover": True,
            "redis_host": "127.0.0.1",
            "redis_port": redis_port,
            "allowed_fails": 1,
            "cooldown_time": 60,
        },
        "general_settings": {
            "master_key": MASTER_KEY,
            "background_health_checks": False,
        },
    }


class Harness:
    def __init__(
        self,
        callbacks: list[str] | None = None,
        env: dict[str, str] | None = None,
        timeout: float = 30,
        n_pool: int = 5,
        n_other: int = 2,
        n_video: int = 2,
        extra_pythonpath: list[str] | None = None,
    ) -> None:
        self.callbacks = callbacks if callbacks is not None else ["idle_router.proxy_handler_instance"]
        self.env = {"IDLE_ROUTER_GROUPS": POOL, **(env or {})}
        self.timeout = timeout
        self.n = (n_pool, n_other, n_video)
        self.extra_pythonpath = extra_pythonpath or []
        self.tmp = Path(tempfile.mkdtemp(prefix="idle-router-e2e-"))
        self.backends: dict[str, FakeBackend] = {}
        self.redis_port = free_port()
        self.proxy_port = free_port()
        self.status_port: int | None = None
        self._redis: asyncio.subprocess.Process | None = None
        self._proxy: asyncio.subprocess.Process | None = None
        self._proxy_log_no = 0
        self.client = httpx.AsyncClient(timeout=120, trust_env=False)
        self.keep_tmp = False
        self._files: list[Any] = []

    def _log_file(self, path: Path) -> Any:
        f = open(path, "wb")  # noqa: SIM115 - closed in __aexit__
        self._files.append(f)
        return f

    @property
    def proxy_url(self) -> str:
        return f"http://127.0.0.1:{self.proxy_port}"

    @property
    def status_url(self) -> str | None:
        return None if self.status_port is None else f"http://127.0.0.1:{self.status_port}/status"

    @property
    def proxy_log(self) -> Path:
        return self.tmp / f"proxy-{self._proxy_log_no}.log"

    def proxy_logs_text(self) -> str:
        return "\n".join(p.read_text(errors="replace") for p in sorted(self.tmp.glob("proxy-*.log")))

    # -- lifecycle -------------------------------------------------------------------------------

    async def __aenter__(self) -> "Harness":
        try:
            await self.start_redis()
            await self.start_backends(*self.n)
            await self.start_proxy()
        except BaseException:
            self.keep_tmp = True
            await self.__aexit__(None, None, None)
            raise
        return self

    async def __aexit__(self, exc_type: object, exc: object, tb: object) -> None:
        if exc_type is not None:
            self.keep_tmp = True
        await self.stop_proxy()
        for backend in self.backends.values():
            await backend.stop()
        if self._redis is not None and self._redis.returncode is None:
            self._redis.terminate()
            await self._redis.wait()
        await self.client.aclose()
        for f in self._files:
            f.close()
        if self.keep_tmp:
            print(f"[harness] logs kept in {self.tmp}", file=sys.stderr)
        else:
            shutil.rmtree(self.tmp, ignore_errors=True)

    async def start_redis(self) -> None:
        redis_dir = self.tmp / "redis"
        redis_dir.mkdir()
        self._redis = await asyncio.create_subprocess_exec(
            shutil.which("redis-server") or "redis-server",
            "--port", str(self.redis_port), "--bind", "127.0.0.1", "--dir", str(redis_dir),
            "--appendonly", "yes", "--save", "", "--protected-mode", "no",
            stdout=self._log_file(self.tmp / "redis.log"), stderr=asyncio.subprocess.STDOUT,
        )
        for _ in range(100):
            try:
                _, writer = await asyncio.open_connection("127.0.0.1", self.redis_port)
                writer.close()
                return
            except OSError:
                await asyncio.sleep(0.05)
        raise RuntimeError("redis-server did not start")

    async def start_backends(self, n_pool: int = 5, n_other: int = 2, n_video: int = 2) -> None:
        names = [f"card-{i}" for i in range(1, n_pool + 1)]
        names += [f"other-{i}" for i in range(1, n_other + 1)]
        names += [f"video-{i}" for i in range(1, n_video + 1)]
        for name in names:
            backend = FakeBackend(name, free_port())
            await backend.start()
            self.backends[name] = backend

    async def stop_backend(self, name: str) -> None:
        await self.backends[name].stop()

    async def start_backend(self, name: str) -> None:
        await self.backends[name].start()

    def write_config(self) -> Path:
        path = self.tmp / "config.yaml"
        path.write_text(yaml.safe_dump(build_config(self.backends, self.redis_port, self.callbacks, self.timeout)))
        return path

    async def start_proxy(self, env: dict[str, str] | None = None) -> None:
        if env is not None:
            self.env.update(env)
        config = self.write_config()
        proc_env = {k: v for k, v in os.environ.items() if k.lower() not in {"http_proxy", "https_proxy", "all_proxy"}}
        proc_env.update(
            {
                "PYTHONPATH": os.pathsep.join([str(REPO_ROOT), *self.extra_pythonpath]),
                "NO_PROXY": "127.0.0.1,localhost",
                "no_proxy": "127.0.0.1,localhost",
                "LITELLM_TELEMETRY": "False",
                "PYTHONUNBUFFERED": "1",
            }
        )
        # The tests must never reach a real database. Dropping DATABASE_URL is not enough: LiteLLM calls
        # load_dotenv(), which searches upward from the litellm package directory, so a venv that lives
        # inside a gateway project picks up that project's .env (and its production DATABASE_URL).
        for key in [k for k in proc_env if k.startswith("DATABASE_") or k in {"DIRECT_URL", "STORE_MODEL_IN_DB"}]:
            proc_env.pop(key)
        proc_env["PYTHON_DOTENV_DISABLED"] = "1"
        proc_env.update(self.env)
        if "IDLE_ROUTER_STATUS_PORT" in proc_env:
            self.status_port = int(proc_env["IDLE_ROUTER_STATUS_PORT"])
        self._proxy_log_no += 1
        litellm_bin = Path(sys.executable).parent / "litellm"
        self._proxy = await asyncio.create_subprocess_exec(
            str(litellm_bin), "--config", str(config), "--host", "127.0.0.1", "--port", str(self.proxy_port),
            "--num_workers", "1",
            stdout=self._log_file(self.proxy_log), stderr=asyncio.subprocess.STDOUT, env=proc_env, cwd=str(self.tmp),
        )
        deadline = time.monotonic() + 120
        while time.monotonic() < deadline:
            if self._proxy.returncode is not None:
                raise RuntimeError(f"litellm exited early, see {self.proxy_log}")
            try:
                r = await self.client.get(f"{self.proxy_url}/health/liveliness", timeout=2)
                if r.status_code == 200:
                    self._assert_no_database()
                    return
            except httpx.HTTPError:
                pass
            await asyncio.sleep(0.3)
        raise RuntimeError(f"litellm did not become ready, see {self.proxy_log}")

    def _assert_no_database(self) -> None:
        """Abort the run if the proxy connected to a database anyway (it would write test traffic there)."""
        log = self.proxy_log.read_text(errors="replace")
        markers = [m for m in DATABASE_LOG_MARKERS if m in log]
        if markers:
            self.keep_tmp = True
            if self._proxy is not None and self._proxy.returncode is None:
                self._proxy.kill()
            raise RuntimeError(
                f"litellm connected to a database ({', '.join(markers)}); aborting so no test traffic is written "
                f"there. Use a venv outside any gateway project, see {self.proxy_log}"
            )

    async def stop_proxy(self) -> None:
        if self._proxy is not None and self._proxy.returncode is None:
            self._proxy.terminate()
            try:
                await asyncio.wait_for(self._proxy.wait(), 20)
            except TimeoutError:
                self._proxy.kill()
                await self._proxy.wait()
        self._proxy = None

    async def flush_redis(self) -> None:
        """Drop everything in the test Redis (pins and cooldowns)."""
        proc = await asyncio.create_subprocess_exec(
            shutil.which("redis-cli") or "redis-cli", "-p", str(self.redis_port), "FLUSHALL",
            stdout=asyncio.subprocess.DEVNULL,
        )
        await proc.wait()

    async def fresh_proxy(self, env: dict[str, str] | None = None) -> None:
        """Restart the proxy with an empty Redis: no pins, no cooldowns, plugin state cleared."""
        await self.stop_proxy()
        await self.flush_redis()
        await self.start_proxy(env)

    async def restart_proxy(self, env: dict[str, str] | None = None) -> None:
        await self.stop_proxy()
        await self.start_proxy(env)

    # -- requests --------------------------------------------------------------------------------

    def headers(self, session_id: str | None, api_key: str | None = None) -> dict[str, str]:
        h = {"Authorization": f"Bearer {api_key or MASTER_KEY}", "anthropic-version": "2023-06-01"}
        if session_id is not None:
            h["X-Claude-Code-Session-Id"] = session_id
        return h

    @staticmethod
    def prompt(tag: str, sleep: float, extra: str) -> str:
        return f"hello [[tag={tag}]] [[sleep={sleep}]] {extra}".strip()

    def build(
        self, endpoint: Literal["messages", "chat", "responses"], text: str, model: str, stream: bool
    ) -> tuple[str, dict[str, Any]]:
        if endpoint == "messages":
            return "/v1/messages", {
                "model": model, "max_tokens": 64, "stream": stream,
                "messages": [{"role": "user", "content": text}],
            }
        if endpoint == "chat":
            return "/v1/chat/completions", {
                "model": model, "stream": stream, "messages": [{"role": "user", "content": text}],
            }
        return "/v1/responses", {"model": model, "stream": stream, "input": text}

    async def request(
        self,
        endpoint: Literal["messages", "chat", "responses"] = "messages",
        *,
        tag: str | None = None,
        session_id: str | None = None,
        model: str = POOL,
        stream: bool = True,
        sleep: float = 0.2,
        extra_directives: str = "",
        api_key: str | None = None,
    ) -> dict[str, Any]:
        tag = tag or uuid.uuid4().hex[:10]
        path, body = self.build(endpoint, self.prompt(tag, sleep, extra_directives), model, stream)
        headers = self.headers(session_id, api_key)
        if stream:
            text_parts: list[str] = []
            async with self.client.stream("POST", self.proxy_url + path, json=body, headers=headers) as r:
                async for chunk in r.aiter_text():
                    text_parts.append(chunk)
                status = r.status_code
            text = "".join(text_parts)
        else:
            r = await self.client.post(self.proxy_url + path, json=body, headers=headers)
            status, text = r.status_code, r.text
        return {"status": status, "text": text, "tag": tag, "backend": self.which_backend(tag, ok_only=True)}

    async def disconnect_after_first_chunk(
        self,
        endpoint: Literal["messages", "chat", "responses"] = "messages",
        *,
        tag: str | None = None,
        session_id: str | None = None,
        model: str = POOL,
        sleep: float = 5.0,
    ) -> str:
        tag = tag or uuid.uuid4().hex[:10]
        path, body = self.build(endpoint, self.prompt(tag, sleep, "[[chunks=10]]"), model, True)
        client = httpx.AsyncClient(timeout=60, trust_env=False)
        try:
            async with client.stream("POST", self.proxy_url + path, json=body, headers=self.headers(session_id)) as r:
                async for _ in r.aiter_bytes():
                    break
        finally:
            await client.aclose()
        return tag

    async def disconnect_after(
        self,
        seconds: float,
        endpoint: Literal["messages", "chat", "responses"] = "messages",
        *,
        tag: str | None = None,
        session_id: str | None = None,
        model: str = POOL,
        sleep: float = 0.2,
    ) -> str:
        """Send a streaming request and drop the connection after ``seconds``, whatever has arrived."""
        tag = tag or uuid.uuid4().hex[:10]
        path, body = self.build(endpoint, self.prompt(tag, sleep, ""), model, True)
        client = httpx.AsyncClient(timeout=60, trust_env=False)

        async def run() -> None:
            async with client.stream("POST", self.proxy_url + path, json=body, headers=self.headers(session_id)) as r:
                async for _ in r.aiter_bytes():
                    pass

        task = asyncio.create_task(run())
        try:
            await asyncio.wait_for(asyncio.shield(task), seconds)
        except TimeoutError:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        finally:
            await client.aclose()
        return tag

    def which_backend(self, tag: str, ok_only: bool = False) -> str | None:
        found = None
        for name, backend in self.backends.items():
            for entry in backend.log:
                if entry["tag"] == tag and (not ok_only or entry["outcome"] == "ok"):
                    found = name
        return found

    def backends_for(self, tag: str) -> list[str]:
        """Every card that received a request with this tag, in arrival order."""
        hits = [(e["arrived"], name) for name, b in self.backends.items() for e in b.log if e["tag"] == tag]
        return [name for _, name in sorted(hits)]

    def reset_logs(self) -> None:
        for backend in self.backends.values():
            backend.log.clear()
            backend.fail_next = 0

    async def status(self) -> dict[str, Any]:
        assert self.status_url is not None
        r = await self.client.get(self.status_url)
        r.raise_for_status()
        return r.json()

    async def in_flight(self, group: str = POOL) -> dict[str, int]:
        data = await self.status()
        return {card: info["in_flight"] for card, info in data.get("groups", {}).get(group, {}).items()}

    async def wait_released(self, group: str = POOL, timeout: float = 5.0) -> dict[str, int]:
        deadline = time.monotonic() + timeout
        counts: dict[str, int] = {}
        while time.monotonic() < deadline:
            counts = await self.in_flight(group)
            if all(v == 0 for v in counts.values()):
                return counts
            await asyncio.sleep(0.1)
        raise AssertionError(f"not released after {timeout}s: {json.dumps(counts)}")
