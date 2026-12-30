"""Acceptance tests (cases 1–10 in the README) against a real LiteLLM 1.113.3 proxy.

Each test gets its own Redis, fake cards and proxy (see tests/e2e/harness.py). Run: ./run_tests.sh
"""

from __future__ import annotations

import asyncio
import os
import unittest
import uuid

from tests.e2e.harness import OTHER, POOL, Harness, free_port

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
