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


class ProbeSettingsTest(unittest.TestCase):
    def test_probe_defaults(self):
        s = Settings.from_env({})
        self.assertEqual(
            (s.probe_groups, s.probe_path, s.probe_load_fields, s.probe_ready_field, s.probe_timeout_seconds),
            (frozenset(), "/health", (), None, 0.5),
        )
        self.assertFalse(s.probe_active)

    def test_probe_parsing(self):
        s = Settings.from_env({
            "IDLE_ROUTER_GROUPS": "chat",
            "IDLE_ROUTER_PROBE_GROUPS": " video , ",
            "IDLE_ROUTER_PROBE_PATH": "/status",
            "IDLE_ROUTER_PROBE_LOAD_FIELDS": "queued, running",
            "IDLE_ROUTER_PROBE_READY_FIELD": "ready",
            "IDLE_ROUTER_PROBE_TIMEOUT_SECONDS": "0.2",
        })
        self.assertEqual(s.probe_groups, frozenset({"video"}))
        self.assertEqual(s.probe_load_fields, ("queued", "running"))
        self.assertEqual((s.probe_path, s.probe_ready_field, s.probe_timeout_seconds), ("/status", "ready", 0.2))
        self.assertTrue(s.probe_active)
        self.assertTrue(s.routes("video") and s.routes("chat") and s.probes("video"))
        self.assertFalse(s.probes("chat") or s.routes("other") or s.routes(None))

    def test_probe_path_gets_leading_slash(self):
        s = Settings.from_env({"IDLE_ROUTER_PROBE_PATH": "health"})
        self.assertEqual(s.probe_path, "/health")

    def test_probe_groups_without_fields_disabled_with_warning(self):
        with self.assertLogs("idle_router", "WARNING"):
            s = Settings.from_env({"IDLE_ROUTER_PROBE_GROUPS": "video"})
        self.assertFalse(s.probe_active)
        self.assertTrue(s.routes("video"))  # spec: such groups fall back to idle-first
        self.assertFalse(s.probes("video"))
