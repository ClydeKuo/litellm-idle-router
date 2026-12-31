import unittest

from idle_router import request_info as ri
from tests.unit.helpers import filter_kwargs, logged_kwargs, sent_kwargs, stream_request_data


class RequestInfoTest(unittest.TestCase):
    def test_filter_kwargs(self):
        kw = filter_kwargs("c1", session_id="sess-1", key_hash="h1")
        self.assertEqual(ri.call_id(kw), "c1")
        self.assertEqual(ri.session_id(kw), "sess-1")
        self.assertEqual(ri.caller_key(kw), "h1")
        self.assertEqual(ri.model_group(kw), "gpu-pool")

    def test_no_session(self):
        self.assertIsNone(ri.session_id(filter_kwargs("c1")))

    def test_sent_kwargs(self):
        kw = sent_kwargs("c1", "card-2")
        self.assertEqual((ri.call_id(kw), ri.card_id(kw), ri.model_group(kw)), ("c1", "card-2", "gpu-pool"))

    def test_logged_kwargs(self):
        kw = logged_kwargs("c1", "card-3")
        self.assertEqual((ri.call_id(kw), ri.card_id(kw), ri.model_group(kw)), ("c1", "card-3", "gpu-pool"))

    def test_stream_request_data(self):
        kw = stream_request_data("c1", "card-4")
        self.assertEqual((ri.call_id(kw), ri.card_id(kw), ri.model_group(kw)), ("c1", "card-4", "gpu-pool"))

    def test_missing_everything(self):
        self.assertEqual((ri.call_id({}), ri.card_id({}), ri.model_group({})), (None, None, None))
        self.assertEqual((ri.call_id(None), ri.card_id("x"), ri.model_group(42)), (None, None, None))

    def test_deployment_id(self):
        self.assertEqual(ri.deployment_id({"model_info": {"id": "card-1"}}), "card-1")
        self.assertIsNone(ri.deployment_id({}))

    def test_bound_field(self):
        self.assertIsNone(ri.bound_field(filter_kwargs("c1", session_id="S")))
        self.assertEqual(ri.bound_field({"video_id": "video_abc"}), "video_id")
        self.assertEqual(ri.bound_field({"previous_response_id": "resp_1", "model": "m"}), "previous_response_id")
        self.assertIsNone(ri.bound_field({"video_id": "", "file_id": None}))
        self.assertIsNone(ri.bound_field(None))
