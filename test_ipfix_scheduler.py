#!/usr/bin/env python3
"""Tests for IPFIX batch scheduler packing + dest-port constraints."""

from collections import Counter
import unittest

import ipfix_live as live


def _sess(ip):
    return {"ip": ip, "client": None}


def _jobs_1to1(vm_count, protos=("tcp", "udp"), ports=(80,)):
    sessions = [_sess("10.0.0.%d" % i) for i in range(vm_count)]
    directions = live.build_directions(sessions, "1:1", 10)
    jobs = []
    for src, dst in directions:
        for proto in protos:
            for port in ports:
                jobs.append((src, dst, proto, port, 0))
    return jobs


def _jobs_1_to_n(vm_count, n, protos=("tcp",), ports=(80, 443, 53, 123, 5201)):
    sessions = [_sess("10.1.0.%d" % i) for i in range(vm_count)]
    directions = live.build_directions(sessions, "1:n", n)
    jobs = []
    for src, dst in directions:
        for proto in protos:
            for port in ports:
                jobs.append((src, dst, proto, port, 0))
    return jobs


class FanOutPackingTests(unittest.TestCase):
    def test_fan_out_1to1_no_longer_emits_one_flow_batches(self):
        jobs = _jobs_1to1(100)  # 50 pairs × 2 protos = 100 jobs
        width = 50
        before = live.build_waves_fan_out_legacy(jobs, width)
        after = live.build_waves("fan_out", jobs, width, max_flows_per_vm=8)
        before_hist = dict(Counter(len(w) for w in before))
        after_hist = dict(Counter(len(w) for w in after))
        print("\n[fan_out + 1:1] before batch_size_hist=%s batches=%s" % (
            before_hist, len(before)))
        print("[fan_out + 1:1] after  batch_size_hist=%s batches=%s" % (
            after_hist, len(after)))
        self.assertEqual(before_hist.get(1), 100)
        self.assertEqual(len(before), 100)
        # After: dense packing — far fewer batches, max size near width.
        self.assertLess(len(after), 10)
        self.assertGreaterEqual(max(len(w) for w in after), 40)
        self.assertNotIn(1, after_hist)  # no singleton batches for this shape

    def test_fan_out_preserves_one_src_one_dst_in_wave(self):
        """A source must not hit the same destination twice in one wave."""
        jobs = _jobs_1to1(20, protos=("tcp", "udp"), ports=(80, 443))
        waves = live.build_waves("fan_out", jobs, width=50, max_flows_per_vm=16)
        for wave in waves:
            seen_pairs = set()
            for job in wave:
                key = (job[0]["ip"], job[1]["ip"])
                self.assertNotIn(key, seen_pairs)
                seen_pairs.add(key)

    def test_fan_out_1_to_n_still_fans_destinations(self):
        """Classic fan_out: one source → many unique destinations in a wave."""
        jobs = _jobs_1_to_n(21, n=20, protos=("tcp",), ports=(80,))
        waves = live.build_waves("fan_out", jobs, width=10, max_flows_per_vm=16)
        self.assertTrue(waves)
        # First wave should include multiple destinations from the single source.
        wave0 = waves[0]
        self.assertEqual(len({job[0]["ip"] for job in wave0}), 1)
        self.assertGreater(len({job[1]["ip"] for job in wave0}), 1)
        self.assertLessEqual(len(wave0), 10)


class DestPortConstraintTests(unittest.TestCase):
    def test_no_wave_violates_dest_port_lock_key(self):
        jobs = _jobs_1to1(80, protos=("tcp", "udp"), ports=(80, 443))
        for mode in ("fan_out", "fan_in", "unique_vms", "spread", "first_to_all"):
            waves = live.build_waves(mode, jobs, width=50, max_flows_per_vm=8)
            for idx, wave in enumerate(waves):
                self.assertFalse(
                    live.wave_has_dest_port_conflict(wave),
                    "%s wave %s has dest-port conflict: %s" % (
                        mode, idx, [_dest_summary(j) for j in wave]))

    def test_conflicting_ports_are_deferred_not_packed(self):
        # Two sources → same dest IP + proto + port must not share a wave.
        a, b, d = _sess("10.2.0.1"), _sess("10.2.0.2"), _sess("10.2.0.3")
        jobs = [
            (a, d, "tcp", 80, 0),
            (b, d, "tcp", 80, 0),
            (a, d, "tcp", 443, 0),
        ]
        waves = live.build_waves("fan_out", jobs, width=50, max_flows_per_vm=8)
        metrics = live._LAST_SCHEDULER_METRICS.snapshot()
        self.assertGreaterEqual(metrics["port_conflict_deferrals"], 1)
        for wave in waves:
            self.assertFalse(live.wave_has_dest_port_conflict(wave))
        # Both tcp/80 jobs exist exactly once across waves.
        flat = [live._dest_port_key(j) for w in waves for j in w]
        self.assertEqual(flat.count(("dport", "10.2.0.3", "tcp", 80)), 2)
        # But never together.
        for wave in waves:
            keys = [live._dest_port_key(j) for j in wave]
            self.assertLessEqual(keys.count(("dport", "10.2.0.3", "tcp", 80)), 1)


class ParallelModePreservationTests(unittest.TestCase):
    def test_randomized_mesh_preserves_shuffle_and_avoids_port_conflicts(self):
        jobs = _jobs_1to1(40, protos=("tcp",), ports=(80,))
        width = 10
        original = list(jobs)

        def fake_shuffle(seq):
            seq[:] = list(reversed(seq))

        with unittest.mock.patch.object(live.random, "shuffle", side_effect=fake_shuffle):
            waves = live.build_waves("randomized_mesh", original, width)
        # All jobs present exactly once; no dest-port conflicts inside a wave.
        flat = [j for w in waves for j in w]
        self.assertEqual(len(flat), len(jobs))
        self.assertEqual({id(j) for j in flat}, {id(j) for j in jobs})
        for wave in waves:
            self.assertFalse(live.wave_has_dest_port_conflict(wave))
            self.assertLessEqual(len(wave), width)
        # First wave should follow reversed diversity order for non-conflicting jobs.
        self.assertEqual(waves[0][0], list(reversed(jobs))[0])

    def test_one_to_one_directions_preserved(self):
        sessions = [_sess("10.3.0.%d" % i) for i in range(10)]
        directions = live.build_directions(sessions, "1:1", 10)
        self.assertEqual(len(directions), 5)
        for src, dst in directions:
            self.assertNotEqual(src["ip"], dst["ip"])
        # Every session IP used at most once as src and once as dst.
        srcs = [s["ip"] for s, _ in directions]
        dsts = [d["ip"] for _, d in directions]
        self.assertEqual(len(srcs), len(set(srcs)))
        self.assertEqual(len(dsts), len(set(dsts)))
        self.assertEqual(set(srcs) & set(dsts), set())

    def test_scheduler_metrics_populated(self):
        jobs = _jobs_1to1(40)
        live.build_waves("fan_out", jobs, width=20, max_flows_per_vm=8)
        snap = live._LAST_SCHEDULER_METRICS.snapshot()
        self.assertEqual(snap["mode"], "fan_out")
        self.assertEqual(snap["requested_batch_size"], 20)
        self.assertGreater(snap["batch_count"], 0)
        self.assertEqual(len(snap["actual_batch_sizes"]), snap["batch_count"])
        self.assertEqual(len(snap["unique_sources_per_batch"]), snap["batch_count"])
        self.assertEqual(len(snap["unique_destinations_per_batch"]), snap["batch_count"])
        self.assertIn("deferred_flows", snap)
        self.assertIn("port_conflict_deferrals", snap)
        self.assertIn("scheduler_execution_sec", snap)
        self.assertGreaterEqual(snap["scheduler_execution_sec"], 0.0)

    def test_vm_capacity_respected(self):
        # One source to many dests; capacity 2 → wave size capped at 2.
        jobs = _jobs_1_to_n(11, n=10, protos=("tcp",), ports=(80,))
        waves = live.build_waves("fan_out", jobs, width=50, max_flows_per_vm=2)
        self.assertTrue(all(len(w) <= 2 for w in waves))
        snap = live._LAST_SCHEDULER_METRICS.snapshot()
        self.assertGreaterEqual(snap["vm_capacity_deferrals"], 1)


def _dest_summary(job):
    return "%s %s/%s" % (job[1]["ip"], job[2], job[3])


# Allow patch without importing mock at top if unavailable on very old Python.
import unittest.mock  # noqa: E402


class BeforeAfterDistributionTests(unittest.TestCase):
    def test_print_before_after_distribution_large_1to1(self):
        """Document batch-size distributions for fan_out + 1:1 (50 threads)."""
        # ~1390-style: 695 pairs ≈ 1390 VMs; use 200 VMs (100 pairs) × both protos.
        jobs = _jobs_1to1(200, protos=("tcp", "udp"), ports=(80,))
        width = 50
        before = live.build_waves_fan_out_legacy(jobs, width)
        after = live.build_waves("fan_out", jobs, width, max_flows_per_vm=8)
        before_hist = dict(sorted(Counter(len(w) for w in before).items()))
        after_hist = dict(sorted(Counter(len(w) for w in after).items()))
        print("\n=== Before/After batch-size distribution (fan_out + 1:1, width=50) ===")
        print("jobs=%s" % len(jobs))
        print("BEFORE: batches=%s hist=%s avg=%.2f" % (
            len(before), before_hist,
            sum(len(w) for w in before) / float(len(before))))
        print("AFTER:  batches=%s hist=%s avg=%.2f" % (
            len(after), after_hist,
            sum(len(w) for w in after) / float(len(after))))
        self.assertEqual(sum(before_hist.values()), len(before))
        self.assertTrue(all(size == 1 for size in before_hist))
        self.assertLess(len(after), len(before) / 10)
        for wave in after:
            self.assertFalse(live.wave_has_dest_port_conflict(wave))


if __name__ == "__main__":
    unittest.main(verbosity=2)
