#!/usr/bin/env python3
"""Simulated-agent tests for the distributed IPFIX workload scheduler (~557 VMs)."""

from __future__ import annotations

import random
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor, as_completed
from collections import Counter

from ipfix_controller.distributed_scheduler import (
    DistributedScheduler,
    FlowLease,
    dest_port_key,
)
import ipfix_live as live


def _sess(ip):
    return {"ip": ip, "client": None}


def _make_1to1_jobs(vm_count, protos=("tcp", "udp"), ports=(80, 443)):
    sessions = [_sess("10.0.%d.%d" % (i // 250, i % 250 + 1)) for i in range(vm_count)]
    directions = live.build_directions(sessions, "1:1", 10)
    jobs = []
    for src, dst in directions:
        for proto in protos:
            for port in ports:
                jobs.append((src, dst, proto, port, 0))
    return sessions, jobs


class SimulatedAgentSchedulerTests(unittest.TestCase):
    def test_skips_unavailable_agents(self):
        sched = DistributedScheduler(global_concurrency=20, default_per_vm_concurrency=4)
        sessions, jobs = _make_1to1_jobs(20, protos=("tcp",), ports=(80,))
        sched.register_agents([s["ip"] for s in sessions], max_inflight=4)
        # Mark half the sources unavailable
        for s in sessions[::4]:
            sched.set_available(s["ip"], False, error="down")
        waves = sched.build_waves("fan_out", jobs, width=10)
        flat = [j for w in waves for j in w]
        for job in flat:
            src, dst = job[0]["ip"], job[1]["ip"]
            self.assertTrue(sched._agents[src].available)
            self.assertTrue(sched._agents[dst].available)
        self.assertGreater(sched.metrics.unavailable_deferrals, 0)

    def test_dest_port_conflicts_never_co_scheduled(self):
        sched = DistributedScheduler(global_concurrency=50, default_per_vm_concurrency=8)
        # Two sources → same dest+proto+port
        a, b, d = _sess("10.9.0.1"), _sess("10.9.0.2"), _sess("10.9.0.3")
        jobs = [
            (a, d, "tcp", 80, 0),
            (b, d, "tcp", 80, 0),
            (a, d, "tcp", 443, 0),
        ]
        sched.register_agents(["10.9.0.1", "10.9.0.2", "10.9.0.3"], max_inflight=8)
        waves = sched.build_waves("fan_out", jobs, width=10)
        for wave in waves:
            keys = [dest_port_key(j) for j in wave]
            self.assertEqual(len(keys), len(set(keys)))

    def test_per_vm_and_global_concurrency_leases(self):
        sched = DistributedScheduler(global_concurrency=3, default_per_vm_concurrency=1)
        ips = ["10.8.0.%d" % i for i in range(1, 7)]
        sched.register_agents(ips, max_inflight=1)
        jobs = []
        for i in range(0, 6, 2):
            jobs.append((_sess(ips[i]), _sess(ips[i + 1]), "tcp", 80 + i, 0))

        admitted = []
        for job in jobs:
            if sched.try_admit(job):
                admitted.append(job)
        self.assertLessEqual(len(admitted), 3)
        self.assertEqual(sched.snapshot()["global_inflight"], len(admitted))
        for job in admitted:
            sched.release(job)
        self.assertEqual(sched.snapshot()["global_inflight"], 0)

    def test_backpressure_blocks_until_release(self):
        sched = DistributedScheduler(
            global_concurrency=1, default_per_vm_concurrency=1, admit_timeout_sec=2.0)
        a, b, c, d = (_sess("10.7.0.%d" % i) for i in range(1, 5))
        sched.register_agents(["10.7.0.1", "10.7.0.2", "10.7.0.3", "10.7.0.4"], max_inflight=1)
        j1 = (a, b, "tcp", 80, 0)
        j2 = (c, d, "tcp", 81, 0)
        self.assertTrue(sched.admit(j1, timeout_sec=0.1))
        released = threading.Event()

        def releaser():
            time.sleep(0.2)
            sched.release(j1)
            released.set()

        threading.Thread(target=releaser, daemon=True).start()
        self.assertTrue(sched.admit(j2, timeout_sec=2.0))
        self.assertTrue(released.is_set())
        sched.release(j2)

    def test_fan_out_1to1_dense_packing_557_vms(self):
        vm_count = 556  # even → 278 pairs
        sched = DistributedScheduler(global_concurrency=50, default_per_vm_concurrency=4)
        sessions, jobs = _make_1to1_jobs(vm_count, protos=("tcp", "udp"), ports=(80,))
        sched.register_agents([s["ip"] for s in sessions], max_inflight=4)
        # Mark ~5% unavailable
        for s in sessions[::20]:
            sched.set_available(s["ip"], False)

        waves = sched.build_waves("fan_out", jobs, width=50)
        sizes = [len(w) for w in waves]
        hist = dict(Counter(sizes))
        flat = [j for w in waves for j in w]
        # Jobs touching unavailable agents should be deferred out of waves
        for wave in waves:
            for job in wave:
                self.assertFalse(live.wave_has_dest_port_conflict([job]))  # sanity
            self.assertFalse(live.wave_has_dest_port_conflict(wave))
            self.assertLessEqual(len(wave), 50)

        snap = sched.snapshot()
        print("\n[fan_out ~557] jobs=%s waves=%s hist=%s deferred=%s unavailable_deferrals=%s" % (
            len(jobs), len(waves), dict(sorted(hist.items())),
            snap["deferred_jobs"], snap["unavailable_deferrals"]))
        self.assertGreater(max(sizes), 1)
        self.assertLess(len(waves), len(jobs) / 5)
        self.assertEqual(snap["jobs_scheduled"], len(jobs))
        # scheduled count tracks input; accepted is runtime admit
        self.assertGreater(snap["unavailable_deferrals"], 0)

    def test_randomized_mesh_diversity_and_ports_557(self):
        vm_count = 556
        sched = DistributedScheduler(global_concurrency=50, default_per_vm_concurrency=4)
        sessions, jobs = _make_1to1_jobs(vm_count, protos=("tcp",), ports=(80, 443))
        sched.register_agents([s["ip"] for s in sessions], max_inflight=4)
        waves = sched.build_waves("randomized_mesh", jobs, width=50, shuffle=True)
        for wave in waves:
            self.assertFalse(live.wave_has_dest_port_conflict(wave))
            # Source diversity: mesh should usually involve many sources
            srcs = {j[0]["ip"] for j in wave}
            if len(wave) >= 10:
                self.assertGreaterEqual(len(srcs), 5)
        flat = [j for w in waves for j in w]
        self.assertEqual(len(flat), len(jobs))

    def test_flow_lease_metrics_distinguish_schedule_vs_start(self):
        sched = DistributedScheduler(global_concurrency=10, default_per_vm_concurrency=4)
        sched.register_agents(["10.6.0.1", "10.6.0.2"], max_inflight=4)
        job = (_sess("10.6.0.1"), _sess("10.6.0.2"), "udp", 53, 0)
        with FlowLease(sched, job, timeout_sec=1) as lease:
            lease.mark_started()
            time.sleep(0.01)
            lease.mark_finished(True)
        snap = sched.snapshot()
        self.assertEqual(snap["jobs_accepted"], 1)
        self.assertEqual(snap["actual_starts"], 1)
        self.assertEqual(snap["completions"], 1)
        self.assertEqual(snap["failures"], 0)
        self.assertEqual(snap["global_inflight"], 0)
        # Throughput recorded per agent
        self.assertEqual(snap["per_agent_throughput"]["10.6.0.1"]["completed"], 1)

    def test_concurrent_leases_respect_port_exclusivity(self):
        sched = DistributedScheduler(global_concurrency=20, default_per_vm_concurrency=8)
        sched.register_agents(["10.5.0.1", "10.5.0.2", "10.5.0.3"], max_inflight=8)
        # Same dest port from two sources — only one may hold the lease
        j1 = (_sess("10.5.0.1"), _sess("10.5.0.3"), "tcp", 8080, 0)
        j2 = (_sess("10.5.0.2"), _sess("10.5.0.3"), "tcp", 8080, 0)
        self.assertTrue(sched.try_admit(j1))
        self.assertFalse(sched.try_admit(j2))
        sched.release(j1)
        self.assertTrue(sched.try_admit(j2))
        sched.release(j2)

    def test_live_build_waves_uses_dist_scheduler_when_set(self):
        sessions, jobs = _make_1to1_jobs(40, protos=("tcp",), ports=(80,))
        sched = DistributedScheduler(global_concurrency=20, default_per_vm_concurrency=4)
        sched.register_agents([s["ip"] for s in sessions], max_inflight=4)
        live._DIST_SCHEDULER = sched
        try:
            waves = live.build_waves("fan_out", jobs, width=20, max_flows_per_vm=4)
            for wave in waves:
                self.assertFalse(live.wave_has_dest_port_conflict(wave))
            self.assertGreater(sched.snapshot()["jobs_scheduled"], 0)
        finally:
            live._DIST_SCHEDULER = None

    def test_simulated_runtime_wave_execution_scale(self):
        """Admit/release many flows concurrently like a batch executor."""
        vm_count = 200
        sched = DistributedScheduler(global_concurrency=40, default_per_vm_concurrency=2)
        sessions, jobs = _make_1to1_jobs(vm_count, protos=("tcp",), ports=(80,))
        sched.register_agents([s["ip"] for s in sessions], max_inflight=2)
        waves = sched.build_waves("fan_out", jobs, width=40)

        def run_one(job):
            with FlowLease(sched, job, timeout_sec=5) as lease:
                time.sleep(0.001)
                lease.mark_started()
                lease.mark_finished(True)
            return True

        ok = 0
        for wave in waves[:5]:  # first 5 waves enough for concurrency stress
            with ThreadPoolExecutor(max_workers=len(wave) or 1) as pool:
                futs = [pool.submit(run_one, j) for j in wave]
                for f in as_completed(futs):
                    if f.result():
                        ok += 1
        snap = sched.snapshot()
        self.assertEqual(ok, sum(len(w) for w in waves[:5]))
        self.assertEqual(snap["actual_starts"], ok)
        self.assertEqual(snap["completions"], ok)
        self.assertEqual(snap["global_inflight"], 0)


if __name__ == "__main__":
    unittest.main(verbosity=2)
