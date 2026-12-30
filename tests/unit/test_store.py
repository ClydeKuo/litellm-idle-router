import unittest

from idle_router.store import CardState, MemoryInFlightStore

G = "gpu-pool"


class StoreTest(unittest.TestCase):
    def setUp(self):
        self.expired = []
        self.s = MemoryInFlightStore(stale_seconds=10, on_expire=lambda *a: self.expired.append(a))

    def state(self, card, now=0.0, group=G):
        return self.s.snapshot(group, [card], now)[card]

    def test_acquire_release(self):
        self.s.acquire(G, "card-1", "c1", 1.0)
        self.assertEqual(self.state("card-1", 1.0).in_flight, 1)
        self.assertTrue(self.s.release(G, "card-1", "c1", 2.0))
        st = self.state("card-1", 2.0)
        self.assertEqual((st.in_flight, st.last_end), (0, 2.0))

    def test_release_idempotent(self):
        self.s.acquire(G, "card-1", "c1", 1.0)
        self.s.release(G, "card-1", "c1", 2.0)
        self.assertFalse(self.s.release(G, "card-1", "c1", 3.0))
        st = self.state("card-1", 3.0)
        self.assertEqual((st.in_flight, st.last_end), (0, 2.0))

    def test_acquire_idempotent(self):
        self.s.acquire(G, "card-1", "c1", 1.0)
        self.s.acquire(G, "card-1", "c1", 1.5)
        st = self.state("card-1", 2.0)
        self.assertEqual(st.in_flight, 1)
        self.assertEqual(st.slots, (("c1", 1.0),))

    def test_release_call_all_cards(self):
        self.s.acquire(G, "card-1", "X", 1.0)
        self.s.acquire(G, "card-2", "X", 1.0)
        self.s.acquire(G, "card-3", "Y", 1.0)
        self.assertEqual(self.s.release_call("X", 2.0), 2)
        self.assertEqual(self.s.release_call("X", 3.0), 0)
        snap = self.s.snapshot(G, ["card-1", "card-2", "card-3"], 3.0)
        self.assertEqual([snap[c].in_flight for c in ("card-1", "card-2", "card-3")], [0, 0, 1])
        self.assertEqual(snap["card-1"].last_end, 2.0)

    def test_retry_different_cards(self):
        self.s.acquire(G, "card-1", "X", 1.0)
        self.s.release(G, "card-1", "X", 2.0)
        self.s.acquire(G, "card-2", "X", 2.1)
        snap = self.s.snapshot(G, ["card-1", "card-2"], 3.0)
        self.assertEqual((snap["card-1"].in_flight, snap["card-1"].last_end), (0, 2.0))
        self.assertEqual(snap["card-2"].in_flight, 1)

    def test_reacquire_after_release_same_card(self):
        self.s.acquire(G, "card-1", "X", 1.0)
        self.s.release(G, "card-1", "X", 2.0)
        self.s.acquire(G, "card-1", "X", 3.0)
        self.assertEqual(self.state("card-1", 3.0).in_flight, 1)

    def test_stale_expiry(self):
        self.s.acquire(G, "card-1", "c1", 0.0)
        st = self.state("card-1", 11.0)
        self.assertEqual((st.in_flight, st.last_end), (0, 10.0))
        self.assertEqual(len(self.expired), 1)
        self.assertEqual(self.expired[0][:3], (G, "card-1", "c1"))
        self.state("card-1", 12.0)
        self.assertEqual(len(self.expired), 1)

    def test_groups_isolated(self):
        self.s.acquire("a", "card-1", "c1", 0.0)
        self.assertEqual(self.state("card-1", 1.0, group="a").in_flight, 1)
        self.assertEqual(self.state("card-1", 1.0, group="b").in_flight, 0)

    def test_unknown_card_snapshot(self):
        self.assertEqual(self.state("never", 1.0), CardState(0, None, ()))

    def test_dump_lists_seen_cards(self):
        self.s.snapshot(G, ["card-1", "card-2"], 0.0)
        self.s.acquire(G, "card-1", "c1", 0.0)
        d = self.s.dump(1.0)
        self.assertEqual(set(d[G]), {"card-1", "card-2"})
        self.assertEqual(d[G]["card-1"].in_flight, 1)

    def test_dump_expires_stale(self):
        self.s.acquire(G, "card-1", "c1", 0.0)
        self.assertEqual(self.s.dump(20.0)[G]["card-1"].in_flight, 0)


class ReleaseCardTest(unittest.TestCase):
    def test_release_card_any_group(self):
        s = MemoryInFlightStore(stale_seconds=10)
        s.acquire("gpu-pool", "card-1", "c1", 0.0)
        s.acquire("gpu-pool", "card-2", "c1", 0.0)
        self.assertEqual(s.release_card("card-1", "c1", 1.0), 1)
        self.assertEqual(s.release_card("card-1", "c1", 2.0), 0)
        snap = s.snapshot("gpu-pool", ["card-1", "card-2"], 2.0)
        self.assertEqual((snap["card-1"].in_flight, snap["card-1"].last_end, snap["card-2"].in_flight), (0, 1.0, 1))
