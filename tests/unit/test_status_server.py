import asyncio
import json
import socket
import unittest
from unittest import mock

from idle_router import status_server
from idle_router.handler import IdleRouter
from idle_router.settings import Settings
from idle_router.store import MemoryInFlightStore
from tests.unit.helpers import GROUP, Clock, deployments, filter_kwargs


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


async def http(port, request: bytes) -> tuple[int, dict | None]:
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    writer.write(request)
    await writer.drain()
    raw = await reader.read()
    writer.close()
    head, _, body = raw.partition(b"\r\n\r\n")
    status = int(head.split(b" ")[1])
    return status, (json.loads(body) if body and status == 200 else None)


class StatusServerTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.store = MemoryInFlightStore(3600)
        self.port = free_port()
        self.clock = Clock()
        self.server = await status_server.start_status_server(
            "127.0.0.1", self.port, lambda: status_server.render(self.store, self.clock())
        )
        self.assertIsNotNone(self.server)

    async def asyncTearDown(self):
        self.server.close()
        await self.server.wait_closed()

    async def test_status_json(self):
        self.store.acquire("gpu-pool", "card-1", "c1", self.clock() - 2)
        self.store.snapshot("gpu-pool", ["card-2"], self.clock())
        status, body = await http(self.port, b"GET /status HTTP/1.1\r\nHost: x\r\n\r\n")
        self.assertEqual(status, 200)
        card1 = body["groups"]["gpu-pool"]["card-1"]
        self.assertEqual(card1["in_flight"], 1)
        self.assertEqual(card1["slots"][0]["call_id"], "c1")
        self.assertAlmostEqual(card1["slots"][0]["age_s"], 2.0, places=3)
        self.assertIsNone(card1["last_end_unix"])
        self.assertIsNone(card1["idle_s"])
        self.assertEqual(body["groups"]["gpu-pool"]["card-2"]["in_flight"], 0)
        self.assertEqual(body["version"], "0.2.0")

    async def test_idle_and_last_end(self):
        self.store.acquire("gpu-pool", "card-1", "c1", self.clock() - 10)
        self.store.release("gpu-pool", "card-1", "c1", self.clock() - 4)
        _, body = await http(self.port, b"GET /status HTTP/1.1\r\n\r\n")
        card1 = body["groups"]["gpu-pool"]["card-1"]
        self.assertAlmostEqual(card1["idle_s"], 4.0, places=3)
        self.assertIsInstance(card1["last_end_unix"], float)

    async def test_404(self):
        status, _ = await http(self.port, b"GET /nope HTTP/1.1\r\n\r\n")
        self.assertEqual(status, 404)

    async def test_405_post(self):
        status, _ = await http(self.port, b"POST /status HTTP/1.1\r\nContent-Length: 0\r\n\r\n")
        self.assertEqual(status, 405)

    async def test_garbage_request(self):
        status, _ = await http(self.port, b"\x00\x01garbage\r\n\r\n")
        self.assertEqual(status, 400)

    async def test_bind_conflict_returns_none(self):
        with self.assertLogs("idle_router", "ERROR"):
            again = await status_server.start_status_server("127.0.0.1", self.port, lambda: {})
        self.assertIsNone(again)


class HandlerStartsServerTest(unittest.IsolatedAsyncioTestCase):
    async def test_handler_starts_once(self):
        port = free_port()
        router = IdleRouter(Settings(groups=frozenset({GROUP}), status_port=port), store=MemoryInFlightStore(3600))
        calls = []
        real = status_server.start_status_server

        async def spy(*a, **k):
            calls.append(a)
            return await real(*a, **k)

        with mock.patch.object(status_server, "start_status_server", spy), mock.patch("litellm.callbacks", [router]):
            with self.assertLogs("idle_router", "INFO"):
                await router.async_filter_deployments("gpu-pool", deployments(), None, filter_kwargs("c1"))
                await router.async_filter_deployments("gpu-pool", deployments(), None, filter_kwargs("c2"))
            await asyncio.sleep(0.1)
            status, body = await http(port, b"GET /status HTTP/1.1\r\n\r\n")
        self.assertEqual(len(calls), 1)
        self.assertEqual(status, 200)
        self.assertEqual(sum(c["in_flight"] for c in body["groups"]["gpu-pool"].values()), 2)
        await router.close_status_server()

    async def test_no_port_no_server(self):
        router = IdleRouter(Settings(groups=frozenset({GROUP})), store=MemoryInFlightStore(3600))
        with mock.patch.object(status_server, "start_status_server") as start, mock.patch("litellm.callbacks", [router]):
            with self.assertLogs("idle_router", "INFO"):
                await router.async_filter_deployments("gpu-pool", deployments(), None, filter_kwargs("c1"))
        start.assert_not_called()


class SetupProxyTest(unittest.IsolatedAsyncioTestCase):
    async def test_setup_proxy_starts_server_before_traffic(self):
        port = free_port()
        router = IdleRouter(Settings(groups=frozenset({GROUP}), status_port=port), store=MemoryInFlightStore(3600))
        with self.assertLogs("idle_router", "INFO"):
            self.assertIsNone(await router.async_setup_proxy())
        status, body = await http(port, b"GET /status HTTP/1.1\r\n\r\n")
        self.assertEqual((status, body["groups"]), (200, {}))
        await router.async_close_proxy()
        with self.assertRaises(OSError):
            await http(port, b"GET /status HTTP/1.1\r\n\r\n")

    async def test_setup_proxy_never_raises(self):
        router = IdleRouter(Settings(groups=frozenset({GROUP}), status_port=free_port()), store=MemoryInFlightStore(3600))
        with mock.patch.object(status_server, "start_status_server", side_effect=RuntimeError("boom")):
            with self.assertLogs("idle_router", "ERROR"):
                self.assertIsNone(await router.async_setup_proxy())
        await router.async_close_proxy()


class RenderProbeTest(unittest.TestCase):
    def test_probe_fields(self):
        from idle_router.probe import ProbeResult

        store, now = MemoryInFlightStore(3600), 1000.0
        store.snapshot("video", ["v1", "v2"], now)
        body = status_server.render(
            store, now,
            probes={"video": {"v1": ProbeResult(2, True, None, now - 1), "v2": ProbeResult(None, False, "timeout", now)}},
            last_assigned={"video": {"v1": now - 3}},
        )
        v1, v2 = body["groups"]["video"]["v1"], body["groups"]["video"]["v2"]
        self.assertEqual((v1["backend_load"], v1["ready"], v1["probe_error"]), (2, True, None))
        self.assertAlmostEqual(v1["probed_age_s"], 1.0, places=3)
        self.assertAlmostEqual(v1["last_assigned_age_s"], 3.0, places=3)
        self.assertEqual((v2["backend_load"], v2["probe_error"]), (None, "timeout"))
        self.assertNotIn("last_assigned_age_s", v2)
        self.assertEqual(v1["in_flight"], 0)

    def test_without_probe_info_unchanged(self):
        store = MemoryInFlightStore(3600)
        store.snapshot("gpu-pool", ["c1"], 1.0)
        self.assertNotIn("backend_load", status_server.render(store, 1.0)["groups"]["gpu-pool"]["c1"])
