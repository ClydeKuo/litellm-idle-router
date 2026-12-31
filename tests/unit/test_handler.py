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

    async def test_bound_requests_passthrough(self):
        """Requests tied to an object on one deployment (video job, stored response, ...) are left to LiteLLM."""
        for field in ("video_id", "previous_response_id", "response_id", "file_id", "batch_id", "container_id"):
            with self.subTest(field=field):
                deps = deployments(5)
                kwargs = {**filter_kwargs(f"c-{field}", session_id="S"), field: "obj_123"}
                with self.assertLogs("idle_router", "INFO") as logs:
                    result = await self.router.async_filter_deployments(GROUP, deps, None, kwargs)
                self.assertIs(result, deps)
                log = "\n".join(logs.output)
                self.assertIn("reason=bound", log)
                self.assertIn(field, log)
        self.assertEqual(sum(self.in_flight().values()), 0)
        self.assertEqual(self.affinity.calls, 0)

    async def test_empty_bound_field_is_ignored(self):
        kwargs = {**filter_kwargs("c1"), "video_id": "", "previous_response_id": None}
        with self.assertLogs("idle_router", "INFO") as logs:
            result = await self.router.async_filter_deployments(GROUP, deployments(5), None, kwargs)
        self.assertEqual(len(result), 1)
        self.assertIn("reason=picked", "\n".join(logs.output))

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


from idle_router.probe import ProbeResult  # noqa: E402
from tests.unit.helpers import FakeProber, deployments_with_base, sent_kwargs  # noqa: E402

VIDEO = "video"


def ok(load):
    return ProbeResult(load=load, ready=True, error=None, probed_at=0.0)


class ProbeFilterTest(unittest.IsolatedAsyncioTestCase):
    settings = Settings(groups=frozenset({GROUP}), probe_groups=frozenset({VIDEO}), probe_load_fields=("q",))

    def setUp(self):
        self.clock = Clock()
        self.store = MemoryInFlightStore(stale_seconds=3600)
        self.prober = FakeProber()
        self.router = IdleRouter(self.settings, store=self.store, rng=random.Random(1), clock=self.clock,
                                 prober=self.prober)
        self.affinity = FakeAffinity()
        patcher = mock.patch.object(litellm, "callbacks", [self.router, self.affinity])
        patcher.start()
        self.addCleanup(patcher.stop)

    async def pick(self, call_id, deps=None, session_id=None, extra=None, level="INFO"):
        deps = deps if deps is not None else deployments_with_base(3, VIDEO)
        kwargs = {**filter_kwargs(call_id, session_id, group=VIDEO), **(extra or {})}
        with self.assertLogs("idle_router", level) as logs:
            result = await self.router.async_filter_deployments(VIDEO, deps, None, kwargs)
        return result, "\n".join(logs.output)

    async def test_picks_smallest_backend_load(self):
        self.prober.results = {"card-1": ok(3), "card-2": ok(0), "card-3": ok(1)}
        result, log = await self.pick("c1")
        self.assertEqual(ids(result), ["card-2"])
        self.assertIn("reason=picked_probe ", log)
        self.assertIn("card-1:3+0/ok", log)
        self.assertEqual(self.prober.calls, [{f"card-{i}": f"http://card-{i}:8000/health" for i in (1, 2, 3)}])
        self.assertEqual(self.router.last_assigned[VIDEO], {"card-2": self.clock()})
        self.assertEqual(self.router.last_probes[VIDEO]["card-1"].load, 3)

    async def test_bound_pinned_single_never_probe(self):
        await self.pick("c1", extra={"video_id": "video_abc"})
        self.affinity.pinned = {"S": "card-2"}
        result, log = await self.pick("c2", session_id="S")
        self.assertEqual(ids(result), ["card-2"])
        self.assertIn("reason=pinned", log)
        await self.pick("c3", deps=deployments_with_base(1, VIDEO))
        self.assertEqual(self.prober.calls, [])
        self.assertEqual(self.router.last_assigned.get(VIDEO, {}), {})

    async def test_all_failed_blind_still_picks(self):
        result, log = await self.pick("c1")  # FakeProber answers every card with a timeout
        self.assertEqual(len(result), 1)
        self.assertIn("reason=picked_probe_blind", log)
        self.assertIn("card-1:-+0/timeout", log)

    async def test_missing_api_base_is_probe_failure(self):
        self.prober.results = {"card-3": ok(4)}
        result, _ = await self.pick("c1", deps=deployments(3, VIDEO))
        self.assertEqual(self.prober.calls, [{"card-1": None, "card-2": None, "card-3": None}])
        self.assertEqual(ids(result), ["card-3"])  # the only card the (fake) probe answered for

    async def test_concurrent_picks_spread(self):
        self.prober.results = {"card-1": ok(0), "card-2": ok(0)}
        self.prober.yield_first = True
        deps = deployments_with_base(2, VIDEO)
        with self.assertLogs("idle_router", "INFO"):
            a, b = await asyncio.gather(
                self.router.async_filter_deployments(VIDEO, deps, None, filter_kwargs("c1", group=VIDEO)),
                self.router.async_filter_deployments(VIDEO, deps, None, filter_kwargs("c2", group=VIDEO)),
            )
        self.assertEqual({ids(a)[0], ids(b)[0]}, {"card-1", "card-2"})

    async def test_prober_raising_falls_back(self):
        self.prober.error = RuntimeError("boom")
        deps = deployments_with_base(3, VIDEO)
        result, log = await self.pick("c1", deps=deps, level="WARNING")
        self.assertIs(result, deps)
        self.assertIn("reason=error_fallback", log)

    async def test_last_assigned_breaks_ties(self):
        self.prober.results = {f"card-{i}": ok(0) for i in (1, 2, 3)}
        first, _ = await self.pick("c1")
        self.store.release_call("c1", self.clock())
        self.clock.t += 1
        second, _ = await self.pick("c2")
        self.assertNotEqual(ids(first), ids(second))

    async def test_same_session_sets_last_assigned(self):
        self.prober.results = {f"card-{i}": ok(0) for i in (1, 2, 3)}
        first, _ = await self.pick("c1", session_id="S")
        self.clock.t += 5
        second, log = await self.pick("c2", session_id="S")
        self.assertEqual(ids(first), ids(second))
        self.assertIn("reason=same_session", log)
        self.assertEqual(self.router.last_assigned[VIDEO][ids(second)[0]], self.clock())

    async def test_non_probe_group_unchanged(self):
        with self.assertLogs("idle_router", "INFO") as logs:
            result = await self.router.async_filter_deployments(GROUP, deployments(5), None, filter_kwargs("c1"))
        self.assertEqual(len(result), 1)
        self.assertIn("reason=picked ", "\n".join(logs.output))
        self.assertEqual(self.prober.calls, [])

    async def test_counting_hooks_cover_probe_group(self):
        await self.router.async_pre_call_deployment_hook(sent_kwargs("c9", "card-1", group=VIDEO), None)
        self.assertEqual(self.store.snapshot(VIDEO, ["card-1"], self.clock())["card-1"].in_flight, 1)
