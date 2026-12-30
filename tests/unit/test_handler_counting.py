import asyncio
import unittest
from unittest import mock

from tests.unit.helpers import GROUP, logged_kwargs, sent_kwargs, stream_request_data
from tests.unit.test_handler import HandlerTestBase, ids


async def chunks(n=3, delay=0.0):
    for i in range(n):
        if delay:
            await asyncio.sleep(delay)
        yield f"chunk-{i}"


class CountingTest(HandlerTestBase):
    async def test_send_hook_counts_pinned(self):
        self.affinity.pinned = {"S": "card-3"}
        await self.pick("c1", session_id="S")
        self.assertIsNone(await self.router.async_pre_call_deployment_hook(sent_kwargs("c1", "card-3"), None))
        self.assertEqual(self.in_flight()["card-3"], 1)

    async def test_send_hook_idempotent_after_filter(self):
        result, _ = await self.pick("c1")
        card = ids(result)[0]
        await self.router.async_pre_call_deployment_hook(sent_kwargs("c1", card), None)
        await self.router.async_pre_call_deployment_hook(sent_kwargs("c1", card), None)
        self.assertEqual(self.in_flight()[card], 1)

    async def test_success_releases(self):
        result, _ = await self.pick("c1")
        card = ids(result)[0]
        self.clock.t += 2
        await self.router.async_log_success_event(logged_kwargs("c1", card), None, None, None)
        self.assertEqual(self.in_flight()[card], 0)
        self.assertEqual(self.store.snapshot(GROUP, [card], self.clock())[card].last_end, self.clock())

    async def test_success_deployment_hook_releases(self):
        await self.router.async_pre_call_deployment_hook(sent_kwargs("c1", "card-2"), None)
        self.assertEqual(self.in_flight()["card-2"], 1)
        self.assertIsNone(await self.router.async_post_call_success_deployment_hook(sent_kwargs("c1", "card-2"), object(), None))
        self.assertEqual(self.in_flight()["card-2"], 0)

    async def test_failure_releases(self):
        await self.router.async_pre_call_deployment_hook(sent_kwargs("c1", "card-2"), None)
        self.assertEqual(self.in_flight()["card-2"], 1)
        await self.router.async_log_failure_event(logged_kwargs("c1", "card-2"), None, None, None)
        self.assertEqual(self.in_flight()["card-2"], 0)

    async def test_failed_attempt_releases_only_that_card(self):
        await self.router.async_pre_call_deployment_hook(sent_kwargs("X", "card-1"), None)
        await self.router.async_post_call_failure_deployment_hook(sent_kwargs("X", "card-1"), RuntimeError(), None)
        await self.router.async_log_failed_attempt(logged_kwargs("X", "card-1"), None, None)
        await self.router.async_pre_call_deployment_hook(sent_kwargs("X", "card-2"), None)
        self.assertEqual((self.in_flight()["card-1"], self.in_flight()["card-2"]), (0, 1))

    async def test_failure_without_pre_call_releases(self):
        result, _ = await self.pick("c1")
        await self.router.async_log_failure_event({"litellm_call_id": "c1"}, None, None, None)
        self.assertEqual(self.in_flight()[ids(result)[0]], 0)

    async def test_stream_finally_releases_on_aclose(self):
        await self.router.async_pre_call_deployment_hook(sent_kwargs("c1", "card-1"), None)
        gen = self.router.async_post_call_streaming_iterator_hook(None, chunks(), stream_request_data("c1", "card-1"))
        self.assertEqual(await gen.__anext__(), "chunk-0")
        self.assertEqual(self.in_flight()["card-1"], 1)
        await gen.aclose()
        self.assertEqual(self.in_flight()["card-1"], 0)

    async def test_stream_passes_all_items(self):
        gen = self.router.async_post_call_streaming_iterator_hook(None, chunks(3), stream_request_data("c1", "card-1"))
        self.assertEqual([x async for x in gen], ["chunk-0", "chunk-1", "chunk-2"])

    async def test_stream_finally_releases_on_cancel(self):
        await self.router.async_pre_call_deployment_hook(sent_kwargs("c1", "card-1"), None)
        gen = self.router.async_post_call_streaming_iterator_hook(
            None, chunks(100, delay=0.01), stream_request_data("c1", "card-1")
        )

        async def consume():
            async for _ in gen:
                pass

        task = asyncio.create_task(consume())
        await asyncio.sleep(0.05)
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertEqual(self.in_flight()["card-1"], 0)

    async def test_stream_error_propagates_and_releases(self):
        async def broken():
            yield "a"
            raise ValueError("upstream broke")

        await self.router.async_pre_call_deployment_hook(sent_kwargs("c1", "card-1"), None)
        gen = self.router.async_post_call_streaming_iterator_hook(None, broken(), stream_request_data("c1", "card-1"))
        with self.assertRaises(ValueError):
            async for _ in gen:
                pass
        self.assertEqual(self.in_flight()["card-1"], 0)

    async def test_success_then_stream_finally_single_release(self):
        await self.router.async_pre_call_deployment_hook(sent_kwargs("c1", "card-1"), None)
        gen = self.router.async_post_call_streaming_iterator_hook(None, chunks(1), stream_request_data("c1", "card-1"))
        await gen.__anext__()
        released_at = self.clock.t = self.clock.t + 1
        await self.router.async_log_success_event(logged_kwargs("c1", "card-1"), None, None, None)
        self.clock.t += 5
        async for _ in gen:
            pass
        st = self.store.snapshot(GROUP, ["card-1"], self.clock())["card-1"]
        self.assertEqual((st.in_flight, st.last_end), (0, released_at))

    async def test_disabled_group_hooks_noop(self):
        await self.router.async_pre_call_deployment_hook(sent_kwargs("c1", "video-1", group="video"), None)
        self.assertEqual(self.store.dump(self.clock()), {})
        gen = self.router.async_post_call_streaming_iterator_hook(
            None, chunks(2), stream_request_data("c1", "video-1", group="video")
        )
        self.assertEqual([x async for x in gen], ["chunk-0", "chunk-1"])

    async def test_hook_exception_swallowed(self):
        with mock.patch.object(self.store, "acquire", side_effect=RuntimeError("boom")), mock.patch.object(
            self.store, "release", side_effect=RuntimeError("boom")
        ), mock.patch.object(self.store, "release_call", side_effect=RuntimeError("boom")):
            with self.assertLogs("idle_router", "WARNING"):
                self.assertIsNone(await self.router.async_pre_call_deployment_hook(sent_kwargs("c1", "card-1"), None))
                await self.router.async_log_success_event(logged_kwargs("c1", "card-1"), None, None, None)
                await self.router.async_log_failure_event(logged_kwargs("c1", "card-1"), None, None, None)
                await self.router.async_log_failed_attempt(logged_kwargs("c1", "card-1"), None, None)
                await self.router.async_post_call_failure_deployment_hook(sent_kwargs("c1", "card-1"), RuntimeError(), None)
                await self.router.async_post_call_success_deployment_hook(sent_kwargs("c1", "card-1"), object(), None)
                gen = self.router.async_post_call_streaming_iterator_hook(None, chunks(2), stream_request_data("c1", "card-1"))
                self.assertEqual([x async for x in gen], ["chunk-0", "chunk-1"])

    def test_logs_every_failed_attempt(self):
        self.assertTrue(self.router.logs_failed_attempt(RuntimeError()))


if __name__ == "__main__":
    unittest.main()


class ReviewFixesTest(HandlerTestBase):
    async def test_release_when_hook_group_differs_from_filter_group(self):
        result, _ = await self.pick("c1")
        card = ids(result)[0]
        await self.router.async_log_failure_event(logged_kwargs("c1", card, group="some-alias"), None, None, None)
        self.assertEqual(self.in_flight()[card], 0)

    async def test_stream_releases_when_request_group_unknown(self):
        result, _ = await self.pick("c1")
        card = ids(result)[0]
        data = stream_request_data("c1", card)
        del data["litellm_metadata"]["model_group"]
        gen = self.router.async_post_call_streaming_iterator_hook(None, chunks(1), data)
        self.assertEqual([x async for x in gen], ["chunk-0"])
        self.assertEqual(self.in_flight()[card], 0)

    async def test_missing_call_id_picks_without_acquire(self):
        from tests.unit.helpers import deployments, filter_kwargs

        kw = filter_kwargs("x")
        del kw["litellm_call_id"]
        with self.assertLogs("idle_router", "INFO"):
            result = await self.router.async_filter_deployments(GROUP, deployments(), None, kw)
        self.assertEqual(len(result), 1)
        self.assertEqual(sum(self.in_flight().values()), 0)
