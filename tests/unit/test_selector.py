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
