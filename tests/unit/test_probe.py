import json
import unittest

import httpx

from idle_router.probe import ProbeResult, parse_probe, probe_all, probe_url
from idle_router.settings import Settings

F = ("queued", "running")


class ProbeUrlTest(unittest.TestCase):
    def test_origin_plus_path(self):
        self.assertEqual(probe_url("http://h:8000/v1", "/health"), "http://h:8000/health")
        self.assertEqual(probe_url("https://h/v1/", "/health"), "https://h/health")
        self.assertEqual(probe_url("http://h:8000", "/health"), "http://h:8000/health")
        self.assertEqual(probe_url("http://h:8000/v1?x=1", "/health"), "http://h:8000/health")

    def test_unusable(self):
        for base in (None, "", "h:8000/v1", "/v1", 42):
            with self.subTest(base=base):
                self.assertIsNone(probe_url(base, "/health"))


class ParseTest(unittest.TestCase):
    def p(self, body, status=200, ready="ready"):
        raw = body if isinstance(body, bytes) else json.dumps(body).encode()
        return parse_probe(status, raw, F, ready, 5.0)

    def test_sum_and_ready(self):
        r = self.p({"queued": 2, "running": 1, "ready": True})
        self.assertEqual((r.load, r.ready, r.error, r.ok, r.probed_at), (3, True, None, True, 5.0))

    def test_not_ready(self):
        r = self.p({"queued": 0, "running": 0, "ready": False})
        self.assertEqual((r.load, r.ready, r.error, r.ok), (0, False, None, False))

    def test_ready_absent_means_ready(self):
        self.assertTrue(self.p({"queued": 0, "running": 0}).ok)

    def test_no_ready_field_configured(self):
        r = parse_probe(200, json.dumps({"queued": 1, "running": 0, "ready": False}).encode(), F, None, 1.0)
        self.assertTrue(r.ok)

    def test_failures(self):
        cases = [
            ({"queued": 1}, "missing:running"),
            ({"queued": True, "running": 0}, "not_number:queued"),
            ({"queued": "1", "running": 0}, "not_number:queued"),
            ({"queued": -1, "running": 0}, "negative:queued"),
            ({"queued": 0, "running": 0, "ready": "yes"}, "ready_not_bool"),
            ([1, 2], "not_object"),
            (b"<html>", "bad_json"),
        ]
        for body, err in cases:
            with self.subTest(err=err):
                r = self.p(body)
                self.assertEqual((r.error, r.ok, r.load), (err, False, None))

    def test_http_status(self):
        self.assertEqual(self.p({"queued": 0, "running": 0}, status=503).error, "http_503")


class ProbeAllTest(unittest.IsolatedAsyncioTestCase):
    async def test_mixed(self):
        def handler(request):
            if request.url.host == "a":
                return httpx.Response(200, json={"queued": 1, "running": 0})
            if request.url.host == "b":
                raise httpx.ConnectError("down")
            raise httpx.ReadTimeout("slow")

        settings = Settings(probe_groups=frozenset({"g"}), probe_load_fields=F)
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as c:
            res = await probe_all(
                c, {"A": "http://a/health", "B": "http://b/health", "C": "http://c/health", "D": None}, settings, 1.0
            )
        self.assertEqual({k: v.error for k, v in res.items()}, {"A": None, "B": "connect", "C": "timeout", "D": "no_url"})
        self.assertEqual(res["A"].load, 1)
        self.assertIsInstance(res["A"], ProbeResult)


class ReviewFixesTest(unittest.IsolatedAsyncioTestCase):
    async def test_unparsable_api_base_is_no_url(self):
        for base in ("http://[::1/v1", "http://host:abc/v1", "http://:8000/v1"):
            with self.subTest(base=base):
                self.assertIsNone(probe_url(base, "/health"))

    async def test_unexpected_error_fails_one_card_only(self):
        def handler(request):
            if request.url.host == "bad":
                raise RuntimeError("weird")
            return httpx.Response(200, json={"queued": 0, "running": 0})

        settings = Settings(probe_groups=frozenset({"g"}), probe_load_fields=F)
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as c:
            res = await probe_all(c, {"A": "http://ok/health", "B": "http://bad/health"}, settings, 1.0)
        self.assertEqual((res["A"].error, res["B"].error), (None, "error"))

    def test_nan_and_infinity_are_not_numbers(self):
        for raw in (b'{"queued": NaN, "running": 0}', b'{"queued": Infinity, "running": 0}'):
            with self.subTest(raw=raw):
                self.assertEqual(parse_probe(200, raw, F, None, 1.0).error, "not_number:queued")

    async def test_timeout_bounds_the_whole_probe(self):
        import asyncio
        import time

        async def handler(request):
            await asyncio.sleep(1.0)  # httpx phase timeouts do not see this; only a total deadline does
            return httpx.Response(200, json={"queued": 0, "running": 0})

        settings = Settings(probe_groups=frozenset({"g"}), probe_load_fields=F, probe_timeout_seconds=0.1)
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as c:
            t0 = time.monotonic()
            res = await probe_all(c, {"A": "http://slow/health"}, settings, 1.0)
        self.assertEqual(res["A"].error, "timeout")
        self.assertLess(time.monotonic() - t0, 0.5)
