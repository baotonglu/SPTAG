import unittest

from analyze import setting_summary
from publish import aggregate_container


class IncompleteResultsTest(unittest.TestCase):
    def test_failed_warmup_has_no_performance_or_recall_claim(self):
        setting = dict(name="tikv-direct-1", tenants=1)
        commands = [dict(label="r0-tikv-direct-1", returncode=1, error="Client exited 1")]
        value = setting_summary(setting, [], commands, {}, True)
        self.assertEqual(value["status"], "failed")
        self.assertEqual(value["failed_processes"], ["r0-tikv-direct-1"])
        self.assertNotIn("median_qps", value)
        self.assertNotIn("recall_at5", value)
        with self.assertRaises(AssertionError):
            setting_summary(setting, [], commands, {}, False)

    def test_partial_rounds_do_not_become_a_six_round_result(self):
        value = setting_summary(dict(name="tikv-managed-32", tenants=32),
                                [dict(qps=100), dict(qps=200)], [], {}, True)
        self.assertEqual(value["status"], "partial")
        self.assertEqual(value["verified_rounds"], 2)
        self.assertNotIn("median_qps", value)

    def test_complete_native_query_rounds_require_integrity_proof(self):
        rounds = [dict(qps=q, p99_ms=1, maxrss_kib=100, cpu_seconds=1,
                       read_bytes=0, write_bytes=0) for q in range(1, 7)]
        setting = dict(name="native-tikv-1", tenants=1)
        recalls = {1: dict(recall_at5=0.9, strict_id_recall_at5=0.9)}
        value = setting_summary(setting, rounds, [], recalls, True, native_verified=False)
        self.assertEqual(value["status"], "unverified-integrity")
        self.assertEqual(value["median_qps"], 3.5)
        value = setting_summary(setting, rounds, [], recalls, False)
        self.assertEqual(value["status"], "complete")

    def test_server_restart_counters_are_summed_by_lifecycle(self):
        def state(usage, reads, max_events, peak):
            return dict(
                **{"memory.max": str(12 << 30), "cpu.max": "800000 100000",
                   "memory.peak": str(peak), "memory.current": "10",
                   "memory.events": f"max {max_events}\noom 0\noom_kill 0",
                   "cpu.stat": f"usage_usec {usage}",
                   "io.stat": f"259:1 rbytes={reads} wbytes=0"})
        name = "owned-tikv"
        lives = [dict(start=dict(containers={name: state(100, 100, 0, 100)}),
                      end=dict(containers={name: state(400, 900, 4, 500)})),
                 dict(start=dict(containers={name: state(50, 20, 0, 80)}),
                      end=dict(containers={name: state(250, 120, 7, 300)}))]
        value = aggregate_container(lives, name)
        self.assertEqual(value["cpu_usage_seconds"], 0.0005)
        self.assertEqual(value["io_usage"]["rbytes"], 900)
        self.assertEqual(value["memory_peak_bytes"], 500)
        self.assertIn("max 11", value["memory_events"])


if __name__ == "__main__":
    unittest.main()
