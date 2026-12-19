import json
import time
import unittest
import zlib

import bench_256kb_pods as b


class Bench256kbPods(unittest.TestCase):
    def test_pod_respects_annotation_limit_and_carries_the_padding(self):
        pad = b.TARGET - 8192
        pod = b.build_pod("ns", "pod-00001", pad)
        ann = pod["metadata"]["annotations"]
        env = pod["spec"]["containers"][0]["env"]
        self.assertLess(sum(len(k) + len(v) for k, v in ann.items()), 256 * 1024)
        self.assertEqual(sum(map(len, ann.values())) + sum(len(e["value"]) for e in env), pad)
        raw = json.dumps(pod).encode()
        self.assertGreater(len(zlib.compress(raw)), 0.7 * len(raw))
        self.assertNotEqual(pod, b.build_pod("ns", "pod-00002", pad))

    def test_schedule_keeps_every_attempt_and_records_failures(self):
        def fn(i):
            if i == 3:
                raise TimeoutError("timed out")
            return 500 if i == 5 else 201

        attempts = b.run_schedule(10, 200, 4, fn)
        self.assertEqual([a["slot"] for a in attempts], list(range(10)))
        s = b.summarize(attempts, 200)
        self.assertEqual((s["slots"], s["ok"], s["errors"]), (10, 8, 2))
        self.assertIn("TimeoutError", attempts[3]["error"])
        self.assertGreaterEqual(attempts[9]["start_s"], 9 / 200)

    def test_slow_store_shows_as_missed_slots_and_arrival_latency(self):
        def fn(i):
            time.sleep(0.05)
            return 201

        s = b.summarize(b.run_schedule(6, 100, 1, fn), 100)
        self.assertGreaterEqual(s["missed_slots"], 4)
        # The last slot waited behind five 50 ms calls; service time alone would hide that.
        self.assertGreater(s["arrival_ms"]["max"], 200)

    def test_audit_separates_lost_from_ambiguous(self):
        attempts = [{"slot": 0, "code": 201}, {"slot": 1, "code": 201}, {"slot": 2, "code": 0}]
        a = b.audit(attempts, {"pod-00000", "pod-00002"})
        self.assertEqual(a["acknowledged_missing"], ["pod-00001"])
        self.assertEqual(a["unacknowledged_present"], ["pod-00002"])

    def test_nearest_rank(self):
        self.assertEqual(b.pct([4, 1, 3, 2], 0.5), 2)
        self.assertEqual(b.pct([4, 1, 3, 2], 0.99), 4)
        self.assertIsNone(b.pct([], 0.5))


if __name__ == "__main__":
    unittest.main()
