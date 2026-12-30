import unittest

from idle_router.settings import Settings


class SettingsTest(unittest.TestCase):
    def test_defaults(self):
        s = Settings.from_env({})
        self.assertEqual(s.groups, frozenset())
        self.assertEqual(s.stale_seconds, 3600)
        self.assertEqual(s.session_memory_seconds, 120)
        self.assertEqual(s.log_level, "INFO")
        self.assertIsNone(s.status_port)
        self.assertEqual(s.status_host, "127.0.0.1")
        self.assertFalse(s.test_raise)

    def test_groups_parsing(self):
        s = Settings.from_env({"IDLE_ROUTER_GROUPS": " gpu-pool, other ,,"})
        self.assertEqual(s.groups, frozenset({"gpu-pool", "other"}))

    def test_bad_number_falls_back(self):
        with self.assertLogs("idle_router", "WARNING"):
            s = Settings.from_env({"IDLE_ROUTER_STALE_SECONDS": "abc", "IDLE_ROUTER_STATUS_PORT": "x"})
        self.assertEqual(s.stale_seconds, 3600)
        self.assertIsNone(s.status_port)

    def test_values_read(self):
        s = Settings.from_env(
            {
                "IDLE_ROUTER_STALE_SECONDS": "10",
                "IDLE_ROUTER_SESSION_MEMORY_SECONDS": "5",
                "IDLE_ROUTER_STATUS_PORT": "9123",
                "IDLE_ROUTER_STATUS_HOST": "0.0.0.0",
                "IDLE_ROUTER_LOG_LEVEL": "debug",
                "IDLE_ROUTER_TEST_RAISE": "1",
            }
        )
        self.assertEqual((s.stale_seconds, s.session_memory_seconds, s.status_port), (10, 5, 9123))
        self.assertEqual((s.status_host, s.log_level, s.test_raise), ("0.0.0.0", "DEBUG", True))


class StaleZeroTest(unittest.TestCase):
    def test_zero_stale_rejected(self):
        with self.assertLogs("idle_router", "WARNING"):
            s = Settings.from_env({"IDLE_ROUTER_STALE_SECONDS": "0"})
        self.assertEqual(s.stale_seconds, 3600)
