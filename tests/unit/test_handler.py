import asyncio
import random
import unittest
from unittest import mock

import litellm

from idle_router.handler import IdleRouter
from idle_router.settings import Settings
from idle_router.store import MemoryInFlightStore
from tests.unit.helpers import GROUP, Clock, FakeAffinity, deployments, filter_kwargs


def ids(result):
    return [d["model_info"]["id"] for d in result]


class HandlerTestBase(unittest.IsolatedAsyncioTestCase):
    settings = Settings(groups=frozenset({GROUP}))

    def setUp(self):
        self.clock = Clock()
        self.store = MemoryInFlightStore(stale_seconds=3600)
        self.router = IdleRouter(self.settings, store=self.store, rng=random.Random(1), clock=self.clock)
        self.affinity = FakeAffinity()
        patcher = mock.patch.object(litellm, "callbacks", [self.router, self.affinity])
        patcher.start()
        self.addCleanup(patcher.stop)

    async def pick(self, call_id, session_id=None, n=5, key_hash="hash-a", group=GROUP):
        with self.assertLogs("idle_router", "INFO") as logs:
            result = await self.router.async_filter_deployments(
                group, deployments(n, group), None, filter_kwargs(call_id, session_id, key_hash, group)
            )
        return result, "\n".join(logs.output)

    def in_flight(self, cards=("card-1", "card-2", "card-3", "card-4", "card-5")):
        snap = self.store.snapshot(GROUP, cards, self.clock())
        return {c: s.in_flight for c, s in snap.items()}


class FilterTest(HandlerTestBase):
    async def test_disabled_group_passthrough(self):
        deps = deployments(3, "video")
        result = await self.router.async_filter_deployments("video", deps, None, filter_kwargs("c1", group="video"))
        self.assertIs(result, deps)
        self.assertEqual(self.store.dump(self.clock()), {})

    async def test_single_candidate_passthrough(self):
        result, log = await self.pick("c1", n=1)
        self.assertEqual(ids(result), ["card-1"])
        self.assertIn("reason=single", log)
        self.assertEqual(self.in_flight(("card-1",)), {"card-1": 0})

    async def test_pinned_passthrough_no_acquire(self):
        self.affinity.pinned = {"S": "card-3"}
        result, log = await self.pick("c1", session_id="S")
        self.assertEqual(ids(result), ["card-3"])
        self.assertIn("reason=pinned", log)
        self.assertEqual(sum(self.in_flight().values()), 0)

    async def test_pinned_but_pinned_card_missing_picks(self):
        self.affinity.pinned = {"S": "card-9"}
        result, log = await self.pick("c1", session_id="S")
        self.assertEqual(len(result), 1)
        self.assertIn("reason=picked", log)
        self.assertEqual(self.in_flight()[ids(result)[0]], 1)

    async def test_picks_idle(self):
        for i, card in enumerate(("card-1", "card-2", "card-3")):
            self.store.acquire(GROUP, card, f"busy-{i}", self.clock())
        result, _ = await self.pick("c1", session_id="new")
        self.assertIn(ids(result)[0], {"card-4", "card-5"})

    async def test_picks_fewest_then_earliest_end(self):
        now = self.clock()
        for card, t in (("card-1", 5), ("card-2", 1), ("card-3", 3), ("card-4", 4), ("card-5", 2)):
            self.store.acquire(GROUP, card, f"old-{card}", now - 100)
            self.store.release(GROUP, card, f"old-{card}", now - 100 + t)
            self.store.acquire(GROUP, card, f"busy-{card}", now)
        self.store.acquire(GROUP, "card-2", "extra", now)
        result, _ = await self.pick("c1", session_id="new")
        self.assertEqual(ids(result), ["card-5"])

    async def test_log_line_format(self):
        self.store.acquire(GROUP, "card-1", "busy", self.clock() - 1)
        _, log = await self.pick("c1", session_id="abcdefghijklmnop", n=2)
        self.assertIn("group=gpu-pool", log)
        self.assertIn("session=abcdefgh ", log)
        self.assertIn("card-1:1/never", log)
        self.assertIn("chosen=card-2", log)

    async def test_concurrent_new_sessions_distinct(self):
        results = await asyncio.gather(
            *(
                self.router.async_filter_deployments(GROUP, deployments(), None, filter_kwargs(f"c{i}", f"s{i}"))
                for i in range(5)
            )
        )
        self.assertEqual(sorted(ids(r)[0] for r in results), [f"card-{i}" for i in range(1, 6)])
        self.assertEqual(set(self.in_flight().values()), {1})

    async def test_same_session_follows(self):
        first, _ = await self.pick("c1", session_id="S")
        second, log = await self.pick("c2", session_id="S")
        self.assertEqual(ids(first), ids(second))
        self.assertIn("reason=same_session", log)
        self.assertEqual(self.in_flight()[ids(first)[0]], 2)

    async def test_session_memory_scoped_by_caller(self):
        await self.pick("c1", session_id="S", key_hash="key-a")
        _, log = await self.pick("c2", session_id="S", key_hash="key-b")
        self.assertNotIn("reason=same_session", log)

    async def test_session_memory_expires(self):
        await self.pick("c1", session_id="S")
        self.clock.t += 121
        _, log = await self.pick("c2", session_id="S")
        self.assertIn("reason=picked", log)

    async def test_same_session_card_gone_picks_other(self):
        first, _ = await self.pick("c1", session_id="S")
        card = ids(first)[0]
        deps = [d for d in deployments() if d["model_info"]["id"] != card]
        with self.assertLogs("idle_router", "INFO") as logs:
            result = await self.router.async_filter_deployments(GROUP, deps, None, filter_kwargs("c2", "S"))
        self.assertNotEqual(ids(result), [card])
        self.assertIn("reason=picked", "\n".join(logs.output))

    async def test_no_session_id_still_picks(self):
        result, log = await self.pick("c1")
        self.assertEqual(len(result), 1)
        self.assertIn("reason=picked", log)
        self.assertIn("session=-", log)
        self.assertEqual(self.in_flight()[ids(result)[0]], 1)

    async def test_no_affinity_callback(self):
        with mock.patch.object(litellm, "callbacks", [self.router]):
            result, log = await self.pick("c1", session_id="S")
        self.assertEqual(len(result), 1)
        self.assertIn("reason=picked", log)

    async def test_store_exception_falls_back(self):
        deps = deployments()
        with mock.patch.object(self.store, "snapshot", side_effect=RuntimeError("boom")):
            with self.assertLogs("idle_router", "WARNING") as logs:
                result = await self.router.async_filter_deployments(GROUP, deps, None, filter_kwargs("c1"))
        self.assertIs(result, deps)
        self.assertIn("reason=error_fallback", "\n".join(logs.output))

    async def test_affinity_exception_falls_back(self):
        deps = deployments()
        with mock.patch.object(self.affinity, "async_filter_deployments", side_effect=RuntimeError("boom")):
            with self.assertLogs("idle_router", "WARNING"):
                result = await self.router.async_filter_deployments(GROUP, deps, None, filter_kwargs("c1", "S"))
        self.assertIs(result, deps)


class TestRaiseTest(HandlerTestBase):
    settings = Settings(groups=frozenset({GROUP}), test_raise=True)

    async def test_exception_falls_back(self):
        deps = deployments()
        with self.assertLogs("idle_router", "WARNING") as logs:
            result = await self.router.async_filter_deployments(GROUP, deps, None, filter_kwargs("c1"))
        self.assertIs(result, deps)
        self.assertIn("reason=error_fallback", "\n".join(logs.output))


class RetryExclusionTest(HandlerTestBase):
    async def retry_pick(self, call_id, session_id, failed, key="_excluded_deployment_ids"):
        kw = filter_kwargs(call_id, session_id)
        kw[key] = failed
        with self.assertLogs("idle_router", "INFO") as logs:
            result = await self.router.async_filter_deployments(GROUP, deployments(), None, kw)
        return result, "\n".join(logs.output)

    async def test_retry_never_goes_back_to_failed_card(self):
        for card in ("card-1", "card-2", "card-3", "card-4"):
            self.store.acquire(GROUP, card, f"busy-{card}", self.clock())
        result, _ = await self.retry_pick("c1", "S", ["card-5"])
        self.assertNotEqual(ids(result), ["card-5"])

    async def test_same_session_memory_skips_failed_card(self):
        first, _ = await self.pick("c1", session_id="S")
        card = ids(first)[0]
        self.store.release(GROUP, card, "c1", self.clock())
        result, log = await self.retry_pick("c1", "S", [card])
        self.assertNotEqual(ids(result), [card])
        self.assertIn("reason=picked", log)

    async def test_retry_skipped_ids_tuple_excluded(self):
        for card in ("card-1", "card-2", "card-3", "card-4"):
            self.store.acquire(GROUP, card, f"busy-{card}", self.clock())
        result, _ = await self.retry_pick("c1", None, ("card-5",), key="_retry_skipped_deployment_ids")
        self.assertNotEqual(ids(result), ["card-5"])

    async def test_all_candidates_failed_passthrough(self):
        deps = deployments(2)
        kw = filter_kwargs("c1")
        kw["_excluded_deployment_ids"] = ["card-1", "card-2"]
        with self.assertLogs("idle_router", "INFO") as logs:
            result = await self.router.async_filter_deployments(GROUP, deps, None, kw)
        self.assertIs(result, deps)
        self.assertIn("reason=all_failed", "\n".join(logs.output))
