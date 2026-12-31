import random
import unittest
from collections import Counter

from idle_router.selector import choose, rank
from idle_router.store import CardState


def st(n, last=None):
    return CardState(n, last, ())


class SelectorTest(unittest.TestCase):
    def test_fewest_in_flight_wins(self):
        self.assertEqual(rank({"a": st(2), "b": st(1, 5.0), "c": st(3)}), ["b"])

    def test_earliest_last_end_wins_when_equal_in_flight(self):
        self.assertEqual(rank({"a": st(1, 9.0), "b": st(1, 3.0), "c": st(1, 5.0)}), ["b"])

    def test_never_used_beats_used(self):
        self.assertEqual(rank({"a": st(0, 1.0), "b": st(0, None)}), ["b"])

    def test_ties_keep_input_order(self):
        self.assertEqual(rank({"a": st(0), "b": st(0), "c": st(1)}), ["a", "b"])

    def test_ties_random(self):
        states = {f"card-{i}": st(0) for i in range(5)}
        rng = random.Random(0)
        counts = Counter(choose(states, rng) for _ in range(500))
        self.assertEqual(set(counts), set(states))
        self.assertTrue(all(v >= 50 for v in counts.values()), counts)

    def test_not_always_first(self):
        states = {"a": st(0), "b": st(0)}
        picks = {choose(states, random.Random(seed)) for seed in range(20)}
        self.assertEqual(picks, {"a", "b"})


from idle_router.probe import ProbeResult  # noqa: E402
from idle_router.selector import choose_probe, rank_probe  # noqa: E402


def ok(load):
    return ProbeResult(load=load, ready=True, error=None, probed_at=0.0)


BAD = ProbeResult(load=None, ready=False, error="timeout", probed_at=0.0)
NOT_READY = ProbeResult(load=0, ready=False, error=None, probed_at=0.0)


class ProbeRankTest(unittest.TestCase):
    def test_smallest_backend_load_plus_in_flight(self):
        self.assertEqual(rank_probe({"a": st(0), "b": st(0)}, {"a": ok(3), "b": ok(1)}, {}), ["b"])
        self.assertEqual(rank_probe({"a": st(0), "b": st(2)}, {"a": ok(1), "b": ok(0)}, {}), ["a"])

    def test_failed_and_not_ready_go_last(self):
        states = {"a": st(0), "b": st(0), "c": st(0)}
        self.assertEqual(rank_probe(states, {"a": BAD, "b": NOT_READY, "c": ok(9)}, {}), ["c"])

    def test_missing_probe_result_counts_as_failed(self):
        self.assertEqual(rank_probe({"a": st(0), "b": st(0)}, {"b": ok(5)}, {}), ["b"])

    def test_all_failed_uses_in_flight_then_last_assigned(self):
        self.assertEqual(rank_probe({"a": st(1), "b": st(0)}, {"a": BAD, "b": BAD}, {}), ["b"])
        self.assertEqual(rank_probe({"a": st(0), "b": st(0)}, {"a": BAD}, {"a": 5.0, "b": 9.0}), ["a"])

    def test_tie_break_last_assigned_never_first(self):
        states = {"a": st(0), "b": st(0), "c": st(0)}
        self.assertEqual(rank_probe(states, {k: ok(0) for k in "abc"}, {"a": 1.0, "b": 2.0}), ["c"])

    def test_full_tie_random(self):
        picks = {
            choose_probe({"a": st(0), "b": st(0)}, {"a": ok(0), "b": ok(0)}, {}, random.Random(s)) for s in range(20)
        }
        self.assertEqual(picks, {"a", "b"})
