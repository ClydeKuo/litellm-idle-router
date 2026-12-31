"""Acceptance tests (cases 1–10 in the README) against a real LiteLLM 1.113.3 proxy.

Each test gets its own Redis, fake cards and proxy (see tests/e2e/harness.py). Run: ./run_tests.sh
"""

from __future__ import annotations

import asyncio
import os
import unittest
import uuid

from tests.e2e.harness import OTHER, POOL, VIDEO, Harness, free_port

CARDS = [f"card-{i}" for i in range(1, 6)]


def new_session() -> str:
    return f"sess-{uuid.uuid4().hex[:12]}"


class E2E(unittest.IsolatedAsyncioTestCase):
    timeout = 30.0
    extra_env: dict[str, str] = {}

    async def asyncSetUp(self) -> None:
        env = {"IDLE_ROUTER_STATUS_PORT": str(free_port()), **self.extra_env}
        self.h = Harness(env=env, timeout=self.timeout)
        await self.h.__aenter__()
        self.background: list[asyncio.Task] = []

    async def asyncTearDown(self) -> None:
        for task in self.background:
            if not task.done():
                task.cancel()
        await asyncio.gather(*self.background, return_exceptions=True)
        self.h.keep_tmp = os.environ.get("IDLE_ROUTER_KEEP_LOGS") == "1"
        await self.h.__aexit__(None, None, None)

    # -- helpers ---------------------------------------------------------------------------------

    def start(self, **kwargs) -> asyncio.Task:
        task = asyncio.create_task(self.h.request(**kwargs))
        self.background.append(task)
        return task

    async def wait_in_flight(self, predicate, timeout: float = 10.0) -> dict[str, int]:
        deadline = asyncio.get_running_loop().time() + timeout
        counts: dict[str, int] = {}
        while asyncio.get_running_loop().time() < deadline:
            counts = await self.h.in_flight()
            if predicate(counts):
                return counts
            await asyncio.sleep(0.05)
        self.fail(f"in_flight never matched: {counts}")

    async def ok(self, **kwargs) -> dict:
        r = await self.h.request(**kwargs)
        self.assertEqual(r["status"], 200, r["text"][:500])
        self.assertIsNotNone(r["backend"], r)
        return r


class Acceptance(E2E):
    async def test_01_sequential_new_sessions_spread(self):
        served = [(await self.ok(session_id=new_session()))["backend"] for _ in range(5)]
        self.assertEqual(sorted(served), CARDS)
        await self.h.wait_released()

    async def test_02_busy_three_new_two(self):
        for _ in range(3):
            self.start(session_id=new_session(), sleep=4)
        counts = await self.wait_in_flight(lambda c: sum(c.values()) == 3)
        idle = sorted(card for card in CARDS if counts.get(card, 0) == 0)
        self.assertEqual(len(idle), 2, counts)
        served = [(await self.ok(session_id=new_session()))["backend"] for _ in range(2)]
        self.assertEqual(sorted(served), idle)

    async def test_03a_all_busy_fewest_in_flight(self):
        first = new_session()
        self.start(session_id=first, sleep=6)
        await self.wait_in_flight(lambda c: sum(c.values()) == 1)
        for _ in range(4):
            self.start(session_id=new_session(), sleep=6)
        counts = await self.wait_in_flight(lambda c: sum(c.values()) == 5 and all(c.get(x) == 1 for x in CARDS))
        # second request of the first session: pinned, queues on the same card -> that card has 2
        self.start(session_id=first, sleep=0.1)
        counts = await self.wait_in_flight(lambda c: sum(c.values()) == 6)
        busiest = [card for card, n in counts.items() if n == 2]
        self.assertEqual(len(busiest), 1, counts)
        r = await self.ok(session_id=new_session(), sleep=0.1)
        self.assertNotEqual(r["backend"], busiest[0])

    async def test_03b_all_busy_equal_earliest_end(self):
        for _ in range(5):
            await self.ok(session_id=new_session())
        for _ in range(5):
            self.start(session_id=new_session(), sleep=5)
        await self.wait_in_flight(lambda c: all(c.get(x) == 1 for x in CARDS))
        status = (await self.h.status())["groups"][POOL]
        expected = min(CARDS, key=lambda c: status[c]["last_end_unix"])
        r = await self.ok(session_id=new_session(), sleep=0.1)
        self.assertEqual(r["backend"], expected)

    async def test_04_session_sticky_20_rounds_and_restart(self):
        session = new_session()
        served = {(await self.ok(session_id=session))["backend"] for _ in range(20)}
        self.assertEqual(len(served), 1, served)
        await self.h.restart_proxy()
        again = await self.ok(session_id=session)
        self.assertEqual({again["backend"]}, served)

    async def test_05_card_down_repin_and_no_new(self):
        session = new_session()
        dead = (await self.ok(session_id=session))["backend"]
        await self.h.stop_backend(dead)
        moved = (await self.ok(session_id=session))["backend"]
        self.assertNotEqual(moved, dead)
        self.assertEqual((await self.ok(session_id=session))["backend"], moved)
        for _ in range(5):
            self.assertNotEqual((await self.ok(session_id=new_session()))["backend"], dead)
        await self.h.wait_released()

    async def test_06a_stream_disconnect_messages_releases(self):
        tag = await self.h.disconnect_after_first_chunk("messages", session_id=new_session(), sleep=8)
        self.assertTrue(self.h.backends_for(tag))
        await self.h.wait_released(timeout=3)

    async def test_06b_stream_disconnect_chat_releases(self):
        tag = await self.h.disconnect_after_first_chunk("chat", session_id=new_session(), sleep=8)
        self.assertTrue(self.h.backends_for(tag))
        await self.h.wait_released(timeout=3)

    async def test_06f_disconnect_while_queued_releases(self):
        for _ in range(5):
            self.start(session_id=new_session(), sleep=8)
        await self.wait_in_flight(lambda c: all(c.get(x) == 1 for x in CARDS))
        tag = await self.h.disconnect_after(1.0, "messages", session_id=new_session())
        # the request was still queued on its card (never started) when the client went away
        self.assertEqual([e["start"] for b in self.h.backends.values() for e in b.log if e["tag"] == tag], [None])
        # LiteLLM keeps it queued at the card until the card reaches it, so the card honestly stays busier
        # meanwhile; the slot is freed as soon as the card is done with it, not after the stale timeout.
        await asyncio.gather(*self.background)
        await self.h.wait_released(timeout=3)

    async def test_06d_5xx_releases(self):
        r = await self.h.request(session_id=new_session(), extra_directives="[[status=500]]")
        self.assertGreaterEqual(r["status"], 500)
        self.assertGreaterEqual(len(self.h.backends_for(r["tag"])), 1)
        await self.h.wait_released()

    async def test_06e_retry_moves_count_to_new_card(self):
        for _ in range(4):
            self.start(session_id=new_session(), sleep=3)
        counts = await self.wait_in_flight(lambda c: sum(c.values()) == 4)
        armed = next(card for card in CARDS if counts.get(card, 0) == 0)
        self.h.backends[armed].fail_next = 1
        r = await self.ok(session_id=new_session(), sleep=0.1)
        tried = self.h.backends_for(r["tag"])
        self.assertEqual(tried[0], armed, tried)
        self.assertNotEqual(r["backend"], armed)
        await asyncio.gather(*self.background)
        await self.h.wait_released()

    async def test_07_burst_five_new_sessions(self):
        results = await asyncio.gather(*(self.h.request(session_id=new_session(), sleep=2) for _ in range(5)))
        self.assertEqual([r["status"] for r in results], [200] * 5)
        self.assertEqual(sorted(r["backend"] for r in results), CARDS)
        await self.h.wait_released()

    async def test_09_disabled_group_untouched(self):
        served = set()
        for _ in range(20):
            r = await self.ok(endpoint="chat", model=OTHER, stream=False, sleep=0.01)
            served.add(r["backend"])
        self.assertEqual(served, {"other-1", "other-2"})
        await self.ok(session_id=new_session())  # make sure the plugin is active for gpu-pool
        self.assertNotIn(OTHER, (await self.h.status())["groups"])
        logs = self.h.proxy_logs_text()
        self.assertIn(f"group={POOL}", logs)
        self.assertNotIn(f"group={OTHER}", logs)

    async def test_concurrent_same_new_session_same_card(self):
        session = new_session()
        results = await asyncio.gather(*(self.h.request(session_id=session, sleep=1) for _ in range(2)))
        self.assertEqual([r["status"] for r in results], [200, 200])
        self.assertEqual(results[0]["backend"], results[1]["backend"])
        # One request picks; the other follows either via the plugin's session memory (both filters ran
        # before the first send) or via LiteLLM's pin (written at send time, so it often wins the race).
        # Which one is timing-dependent; the same_session path itself is covered by the unit tests.
        lines = [l for l in self.h.proxy_logs_text().splitlines() if f"session={session[:8]} " in l]
        reasons = sorted(l.split("reason=")[1].split()[0] for l in lines if "reason=" in l)
        self.assertEqual(reasons.count("picked"), 1, lines)
        self.assertEqual(len(reasons), 2, lines)
        self.assertIn(reasons[1] if reasons[0] == "picked" else reasons[0], {"same_session", "pinned"}, lines)

    async def test_chat_non_stream_and_responses_smoke(self):
        a = await self.ok(endpoint="chat", stream=False, session_id=new_session())
        b = await self.ok(endpoint="chat", stream=True, session_id=new_session())
        c = await self.ok(endpoint="responses", stream=False, session_id=new_session())
        d = await self.ok(endpoint="responses", stream=True, session_id=new_session())
        self.assertEqual(len({a["backend"], b["backend"], c["backend"], d["backend"]}), 4)
        await self.h.wait_released()


class BoundRequests(E2E):
    """Requests tied to an object on one deployment must go back to it, even with the group enabled."""

    extra_env = {"IDLE_ROUTER_GROUPS": f"{POOL},{VIDEO}"}

    async def test_video_status_and_content_go_to_creating_card(self):
        headers = self.h.headers(None)
        r = await self.h.client.post(
            f"{self.h.proxy_url}/v1/videos", headers=headers,
            json={"model": VIDEO, "prompt": "a paper boat", "size": "960x544"},
        )
        self.assertEqual(r.status_code, 200, r.text[:500])
        video_id = r.json()["id"]
        creator = next(
            name for name, b in self.h.backends.items()
            if any(e.get("api") == "video_create" for e in b.log)
        )
        # With 2 video cards, a plugin that re-picks these would get all 9 right with probability 1/512.
        for _ in range(8):
            s = await self.h.client.get(f"{self.h.proxy_url}/v1/videos/{video_id}", headers=headers)
            self.assertEqual(s.status_code, 200, s.text[:500])
            self.assertEqual(s.json()["status"], "completed")
        c = await self.h.client.get(f"{self.h.proxy_url}/v1/videos/{video_id}/content", headers=headers)
        self.assertEqual(c.status_code, 200, c.text[:500])
        self.assertIn(creator.encode(), c.content)
        lookups = [e for b in self.h.backends.values() for e in b.log if e.get("api") in {"video_status", "video_content"}]
        self.assertEqual({e["outcome"] for e in lookups}, {"ok"}, lookups)
        logs = self.h.proxy_logs_text()
        self.assertIn("reason=bound", logs)
        self.assertIn("video_id", logs)


class ProbeRouting(E2E):
    """Video group routed by the backends' own backlog (GET /health on the fake cards)."""

    extra_env = {
        "IDLE_ROUTER_PROBE_GROUPS": VIDEO,
        "IDLE_ROUTER_PROBE_LOAD_FIELDS": "queued,running",
        "IDLE_ROUTER_PROBE_READY_FIELD": "ready",
        "IDLE_ROUTER_PROBE_TIMEOUT_SECONDS": "0.5",
    }

    async def control(self, name: str, **settings) -> None:
        r = await self.h.client.post(f"http://127.0.0.1:{self.h.backends[name].port}/_control", json=settings)
        self.assertEqual(r.status_code, 200)

    async def submit(self) -> tuple[int, str | None]:
        r = await self.h.client.post(
            f"{self.h.proxy_url}/v1/videos", headers=self.h.headers(None),
            json={"model": VIDEO, "prompt": "a paper boat", "size": "960x544"},
        )
        if r.status_code != 200:
            return r.status_code, None
        video_id = r.json()["id"]
        owner = next((n for n, b in self.h.backends.items() if any(
            e.get("api") == "video_create" and e.get("video_id") and e["video_id"] in _decode(video_id)
            for e in b.log)), None)
        return r.status_code, owner

    async def test_submit_goes_to_smallest_backlog(self):
        for name in ("video-1", "video-2"):
            await self.control(name, video_seconds=30)
        await self.control("video-1", health_queued=3)
        owners = [(await self.submit())[1] for _ in range(4)]
        self.assertEqual(owners, ["video-2", "video-2", "video-2", "video-1"])
        self.assertIn("reason=picked_probe ", self.h.proxy_logs_text())

    async def test_burst_spreads(self):
        for name in ("video-1", "video-2"):
            await self.control(name, video_seconds=30)
        results = await asyncio.gather(*(self.submit() for _ in range(4)))
        self.assertEqual([s for s, _ in results], [200] * 4)
        owners = [o for _, o in results]
        self.assertEqual(sorted(owners.count(n) for n in ("video-1", "video-2")), [2, 2], owners)

    async def test_probe_down_avoided_and_blind_fallback(self):
        await self.control("video-1", health_status=503)
        owners = [(await self.submit())[1] for _ in range(3)]
        self.assertEqual(owners, ["video-2"] * 3)
        await self.control("video-2", health_status=503)
        status, owner = await self.submit()
        self.assertEqual(status, 200)
        self.assertIsNotNone(owner)
        self.assertIn("reason=picked_probe_blind", self.h.proxy_logs_text())

    async def test_slow_probe_bounded(self):
        await self.control("video-1", health_delay=5)
        t0 = asyncio.get_running_loop().time()
        status, owner = await self.submit()
        self.assertEqual(status, 200)
        self.assertLess(asyncio.get_running_loop().time() - t0, 2.0)
        self.assertEqual(owner, "video-2")


def _decode(video_id: str) -> str:
    """LiteLLM wraps the backend's id in a base64 id; the backend id is inside the decoded text."""
    import base64

    raw = video_id.removeprefix("video_")
    try:
        return base64.b64decode(raw + "=" * (-len(raw) % 4)).decode(errors="replace")
    except ValueError:
        return video_id


class BackendTimeout(E2E):
    timeout = 2.0

    async def test_06c_backend_timeout_releases(self):
        r = await self.h.request(session_id=new_session(), extra_directives="[[hang]]")
        self.assertGreaterEqual(r["status"], 400)
        self.assertGreaterEqual(len(self.h.backends_for(r["tag"])), 1)
        await self.h.wait_released()


class InternalError(E2E):
    extra_env = {"IDLE_ROUTER_TEST_RAISE": "1"}

    async def test_08_internal_exception_fallback(self):
        for _ in range(3):
            await self.ok(session_id=new_session())
        self.assertIn("reason=error_fallback", self.h.proxy_logs_text())


if __name__ == "__main__":
    unittest.main()
