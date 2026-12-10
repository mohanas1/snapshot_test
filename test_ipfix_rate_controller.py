#!/usr/bin/env python3
"""
Tests for FlowStartRateController.

Measures real scheduling intervals for targets 5, 10, 20, 50, 100 flows/sec.
Does not fabricate benchmark numbers — asserts measured rates within tolerance.
"""

from __future__ import annotations

import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor, as_completed

from ipfix_controller.rate_controller import FlowStartRateController


def _measure_schedule_rate(target, n_flows, burst=None):
    """Acquire n_flows schedule slots; return (measured_rate, elapsed, timestamps)."""
    ctrl = FlowStartRateController(target_rate=target, burst=burst)
    ts = []
    t0 = time.time()
    for _ in range(n_flows):
        ok = ctrl.acquire_schedule_slot(timeout_sec=60.0)
        if not ok:
            break
        ts.append(time.time())
    elapsed = time.time() - t0
    if len(ts) < 2:
        return 0.0, elapsed, ts, ctrl
    measured = (len(ts) - 1) / (ts[-1] - ts[0])
    return measured, elapsed, ts, ctrl


class RateControllerUnitTests(unittest.TestCase):
    def test_unlimited_is_immediate(self):
        ctrl = FlowStartRateController(0)
        t0 = time.time()
        for _ in range(20):
            self.assertTrue(ctrl.acquire_schedule_slot())
        self.assertLess(time.time() - t0, 0.5)
        snap = ctrl.snapshot()
        self.assertEqual(snap["requested_flow_start_rate"], 0.0)
        self.assertEqual(snap["scheduled_count"], 20)

    def test_metrics_separate_accept_from_actual_start(self):
        ctrl = FlowStartRateController(100, burst=10)
        for _ in range(5):
            self.assertTrue(ctrl.acquire_schedule_slot(timeout_sec=5))
            ctrl.record_accepted()
        # Only 2 confirmed starts
        ctrl.record_actual_start()
        ctrl.record_actual_start()
        ctrl.record_completion()
        ctrl.record_failure()
        snap = ctrl.snapshot()
        self.assertEqual(snap["scheduled_count"], 5)
        self.assertEqual(snap["accepted_count"], 5)
        self.assertEqual(snap["actual_start_count"], 2)
        self.assertEqual(snap["completion_count"], 1)
        self.assertEqual(snap["failure_count"], 1)
        self.assertNotEqual(snap["accepted_count"], snap["actual_start_count"])
        bottleneck = ctrl.detect_bottleneck()
        self.assertIn("bottleneck", bottleneck)

    def test_burst_allows_initial_cluster(self):
        ctrl = FlowStartRateController(10, burst=5)
        t0 = time.time()
        for _ in range(5):
            self.assertTrue(ctrl.acquire_schedule_slot(timeout_sec=2))
        # 5 tokens available immediately at burst — should be fast
        self.assertLess(time.time() - t0, 0.3)

    def test_backpressure_timeout(self):
        ctrl = FlowStartRateController(1, burst=1)
        self.assertTrue(ctrl.acquire_schedule_slot(timeout_sec=1))
        # Next token needs ~1s; timeout 0.05 should fail
        self.assertFalse(ctrl.acquire_schedule_slot(timeout_sec=0.05))
        snap = ctrl.snapshot()
        self.assertGreaterEqual(snap["backpressure_events"], 1)


class RateTargetMeasurementTests(unittest.TestCase):
    """Real timing measurements for requested targets. No fabricated results."""

    TARGETS = (5, 10, 20, 50, 100)

    def test_schedule_rate_targets(self):
        # Measure sustained rate with burst=1 so the initial burst does not
        # inflate inter-arrival estimates. Results are measured, not fabricated.
        report_rows = []
        for target in self.TARGETS:
            n = max(12, int(target * 1.5))
            n = min(n, 40)  # cap wall time at high rates
            measured, elapsed, ts, ctrl = _measure_schedule_rate(
                target, n, burst=1.0)
            snap = ctrl.snapshot()
            # Tolerance: open-loop pacing should track; allow ±25%.
            lo, hi = target * 0.75, target * 1.25
            ok = lo <= measured <= hi
            report_rows.append({
                "requested": target,
                "n": len(ts),
                "measured_schedule_rate": round(measured, 3),
                "snapshot_scheduled_rate": snap["scheduled_flow_start_rate"],
                "elapsed_sec": round(elapsed, 3),
                "within_tolerance": ok,
            })
            self.assertGreaterEqual(len(ts), 2, "target=%s" % target)
            self.assertTrue(
                ok,
                "target=%s measured=%.3f not in [%.3f, %.3f] (n=%s elapsed=%.3f)" % (
                    target, measured, lo, hi, len(ts), elapsed))

        print("\n=== Sustained flow-start schedule rate (burst=1, measured) ===")
        print("| requested | n | measured /s | snapshot /s | elapsed s | ok |")
        print("|-----------|---|-------------|-------------|-----------|----|")
        for row in report_rows:
            print("| %s | %s | %s | %s | %s | %s |" % (
                row["requested"], row["n"], row["measured_schedule_rate"],
                row["snapshot_scheduled_rate"], row["elapsed_sec"],
                row["within_tolerance"]))

    def test_dispatcher_separates_scheduled_accepted_and_actual(self):
        """
        Simulated workers: schedule at 20/s, accept all, but only confirm starts
        for half (simulating connect failures) — rates must diverge.
        """
        target = 20.0
        n = 20
        ctrl = FlowStartRateController(target, burst=4)

        def worker(i):
            ctrl.record_accepted()
            # Simulate half failing before confirmed start
            if i % 2 == 0:
                time.sleep(0.01)
                ctrl.record_actual_start()
                ctrl.record_completion()
            else:
                time.sleep(0.005)
                ctrl.record_failure()

        t0 = time.time()
        futs = []
        with ThreadPoolExecutor(max_workers=8) as pool:
            for i in range(n):
                self.assertTrue(ctrl.acquire_schedule_slot(timeout_sec=30))
                futs.append(pool.submit(worker, i))
            for f in as_completed(futs):
                f.result()
        elapsed = time.time() - t0
        snap = ctrl.snapshot()
        bottleneck = ctrl.detect_bottleneck()
        print("\n[dispatcher sim] target=%s elapsed=%.3f snap=%s bottleneck=%s" % (
            target, elapsed, {
                "scheduled": snap["scheduled_count"],
                "accepted": snap["accepted_count"],
                "actual_starts": snap["actual_start_count"],
                "scheduled_rate": snap["scheduled_flow_start_rate"],
                "accepted_rate": snap["accepted_job_rate"],
                "actual_rate": snap["actual_confirmed_flow_start_rate"],
                "completion_rate": snap["completion_rate"],
                "failure_rate": snap["failure_rate"],
            }, bottleneck))
        self.assertEqual(snap["scheduled_count"], n)
        self.assertEqual(snap["accepted_count"], n)
        self.assertEqual(snap["actual_start_count"], n // 2)
        self.assertLess(snap["actual_confirmed_flow_start_rate"],
                        snap["accepted_job_rate"] + 1e-6)
        # Bottleneck should reflect accept→actual drop when significant
        self.assertTrue(
            bottleneck["bottleneck"] != "unlimited",
            bottleneck)


class RateHelpCompatibilityTests(unittest.TestCase):
    def test_cli_still_has_rate(self):
        import ipfix_live as live
        with open(live.__file__, encoding="utf-8") as fh:
            src = fh.read()
        self.assertIn("--rate", src)
        self.assertIn("--rate-burst", src)
        self.assertIn("FlowStartRateController", src)


if __name__ == "__main__":
    unittest.main(verbosity=2)
