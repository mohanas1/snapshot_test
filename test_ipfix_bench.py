#!/usr/bin/env python3
"""
Tests for the IPFIX performance benchmarking framework.

Uses in-process agents + real loopback traffic. Does not fabricate measurements.
"""

from __future__ import annotations

import json
import os
import socket
import tempfile
import threading
import unittest

from ipfix_agent.config import AgentConfig
from ipfix_agent.job_manager import JobManager
from ipfix_agent.logging_setup import setup_logging
from ipfix_agent.server import create_server
from ipfix_bench.executor import AgentFlowExecutor
from ipfix_bench.flow_metrics import FlowMetricsAggregator, FlowOutcome
from ipfix_bench.host_metrics import HostSampler
from ipfix_bench.profiles import PROFILE_A, PROFILE_B, PROFILE_C, build_run_matrix, smoke_matrix
from ipfix_bench.report import build_summary, write_outputs
from ipfix_bench.runner import BenchmarkRunner, find_max_sustainable_rate


def _free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


def _start_agent(token, bind_port):
    cfg = AgentConfig(
        bind_host="127.0.0.1",
        bind_port=bind_port,
        auth_token=token,
        require_auth=True,
        max_workers=8,
        max_queue_size=128,
        default_job_timeout_sec=20,
        heartbeat_interval_sec=0.5,
        log_json=False,
        log_level="WARNING",
    )
    mgr = JobManager(cfg)
    mgr.start()
    httpd = create_server(cfg, manager=mgr)
    thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    thread.start()
    return cfg, mgr, httpd


def _stop_agent(mgr, httpd):
    httpd.shutdown()
    mgr.shutdown(wait_timeout=5)
    httpd.server_close()


class FlowMetricsUnitTests(unittest.TestCase):
    def test_submission_is_not_a_start(self):
        outcome = FlowOutcome.from_result({
            "proto": "tcp",
            "lifecycle": {
                "listen_submitted": True,
                "send_submitted": True,
                "send_accepted": True,
                "flow_started": False,
                "flow_completed": False,
                "flow_failed": True,
            },
            "error": "listen not ready",
            "finished": False,
        })
        self.assertTrue(outcome.submitted)
        self.assertTrue(outcome.accepted)
        self.assertFalse(outcome.started)
        self.assertTrue(outcome.failed)

    def test_start_requires_traffic_evidence(self):
        outcome = FlowOutcome.from_result({
            "proto": "udp",
            "lifecycle": {"flow_started": True, "flow_completed": True},
            "finished": True,
            "packets_sent": 3,
            "bytes_sent": 192,
            "packets_received": 3,
            "client_log": "",
            "server_log": "",
        })
        self.assertTrue(outcome.started)
        self.assertTrue(outcome.udp_send_ok)
        self.assertEqual(outcome.udp_dst_packets, 3)

        agg = FlowMetricsAggregator(requested_rate=10)
        agg.on_submit()
        agg.on_submit()
        agg.record({
            "proto": "TCP",
            "lifecycle": {
                "send_submitted": True,
                "flow_started": True,
                "flow_completed": True,
            },
            "finished": True,
            "bytes_sent": 64,
            "packets_sent": 1,
        })
        snap = agg.snapshot()
        self.assertEqual(snap["jobs_submitted"], 2)
        self.assertEqual(snap["actual_starts"], 1)
        self.assertNotEqual(snap["jobs_submitted"], snap["actual_starts"])
        self.assertIn("NOT actual_starts", snap["note"])


class HostMetricsUnitTests(unittest.TestCase):
    def test_sampler_returns_measured_or_null(self):
        import time as _time
        sampler = HostSampler()
        s1 = sampler.sample()
        _time.sleep(0.05)
        s2 = sampler.sample()
        self.assertIsInstance(s1.ts, float)
        # After a short gap, CPU should be measurable if /proc/stat exists
        if os.path.exists("/proc/stat"):
            self.assertTrue(
                s2.cpu_pct is not None or "cpu" in " ".join(s2.notes).lower(),
                "expected cpu_pct or an explanatory note, got notes=%s" % s2.notes)
        summary = sampler.summarize()
        self.assertGreaterEqual(summary["sample_count"], 2)
        # Never invent conntrack when absent
        if not os.path.exists("/proc/sys/net/netfilter/nf_conntrack_count"):
            self.assertIsNone(summary["conntrack_count_max"])


class ProfileMatrixTests(unittest.TestCase):
    def test_default_matrix_shape(self):
        configs = build_run_matrix(
            profiles=PROFILE_A + PROFILE_B + PROFILE_C,
            target_rates=(5, 10, 20, 50, 100),
            run_durations_sec=(600, 1800, 3600),
        )
        # 5 profiles × 5 rates × 3 walls
        self.assertEqual(len(configs), 5 * 5 * 3)
        ids = {c.profile.profile_id for c in configs}
        self.assertIn("A_tcp", ids)
        self.assertIn("A_udp", ids)
        self.assertIn("A_mixed", ids)
        self.assertIn("B_concurrent", ids)
        self.assertIn("C_volume", ids)

    def test_smoke_matrix_is_small(self):
        configs = smoke_matrix(wall_sec=2.0)
        self.assertEqual(len(configs), 4)
        for c in configs:
            self.assertEqual(c.target_rate, 5)
            self.assertEqual(c.run_duration_sec, 2.0)


class BenchIntegrationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        setup_logging("WARNING", json_logs=False)
        cls.token = "bench-fw-token"
        cls.port_a = _free_port()
        cls.port_b = _free_port()
        cls.cfg_a, cls.mgr_a, cls.httpd_a = _start_agent(cls.token, cls.port_a)
        cls.cfg_b, cls.mgr_b, cls.httpd_b = _start_agent(cls.token, cls.port_b)
        cls.vm_ips = ["127.0.0.1", "127.0.0.2"]
        cls.url_map = {
            "127.0.0.1": "http://127.0.0.1:%s" % cls.port_a,
            "127.0.0.2": "http://127.0.0.1:%s" % cls.port_b,
        }

    @classmethod
    def tearDownClass(cls):
        _stop_agent(cls.mgr_a, cls.httpd_a)
        _stop_agent(cls.mgr_b, cls.httpd_b)

    def test_smoke_run_produces_measured_outputs(self):
        executor = AgentFlowExecutor(
            token=self.token,
            url_map=self.url_map,
            timeout=10.0,
            agent_comm="threads",
        )
        try:
            total, healthy = executor.health_all(self.vm_ips)
            self.assertEqual(healthy, 2, "agents not healthy: %s/%s" % (healthy, total))
            # One short A_tcp cell only (keep test fast)
            configs = build_run_matrix(
                profiles=[PROFILE_A[0]],
                target_rates=(5,),
                run_durations_sec=(2.0,),
                concurrency=4,
                thread_count=4,
            )
            runner = BenchmarkRunner(
                executor=executor,
                vm_ips=self.vm_ips,
                sample_interval_sec=0.5,
                local_unique_ports=True,
            )
            reports = runner.run_many(configs)
            self.assertEqual(len(reports), 1)
            report = reports[0]
            fm = report["flow_metrics"]
            self.assertGreater(fm["actual_starts"], 0)
            self.assertGreaterEqual(fm["jobs_submitted"], fm["actual_starts"])
            # Submissions must not equal "success" definition
            self.assertIn("not", fm["note"].lower())
            # Submissions tracked separately from completions
            self.assertIn("jobs_submitted", fm)
            self.assertIn("actual_starts", fm)
            self.assertIn("host_metrics", report)
            self.assertIn("cpu_pct_avg", report["host_metrics"])

            with tempfile.TemporaryDirectory() as tmp:
                paths = write_outputs(reports, out_dir=tmp, prefix="unit_bench")
                self.assertTrue(os.path.isfile(paths["json"]))
                self.assertTrue(os.path.isfile(paths["csv"]))
                self.assertTrue(os.path.isfile(paths["summary_md"]))
                with open(paths["json"], encoding="utf-8") as fh:
                    payload = json.load(fh)
                self.assertEqual(payload["summary"]["run_count"], 1)
                self.assertIn("A_tcp", payload["summary"]["profiles"])
        finally:
            executor.close()

    def test_find_max_sustainable_no_fabrication(self):
        # Empty → null
        info = find_max_sustainable_rate([])
        self.assertIsNone(info["max_sustainable_rate"])
        # Unsustainable cells → null
        fake_reports = [{
            "config": {
                "profile": {"profile_id": "A_tcp"},
                "target_rate": 100,
                "run_duration_sec": 60,
            },
            "sustainable": False,
            "flow_metrics": {"actual_starts_per_sec": 10},
        }]
        info = find_max_sustainable_rate(fake_reports, profile_id="A_tcp")
        self.assertIsNone(info["max_sustainable_rate"])
        # Sustainable measured cell → that rate
        fake_reports.append({
            "config": {
                "profile": {"profile_id": "A_tcp"},
                "target_rate": 20,
                "run_duration_sec": 60,
            },
            "sustainable": True,
            "flow_metrics": {"actual_starts_per_sec": 19},
        })
        info = find_max_sustainable_rate(fake_reports, profile_id="A_tcp")
        self.assertEqual(info["max_sustainable_rate"], 20)

    def test_summary_compares_configurations(self):
        reports = [
            {
                "run_id": "A_tcp_rate5_wall60s",
                "config": {
                    "profile": {"profile_id": "A_tcp", "kind": "starts", "proto": "tcp"},
                    "target_rate": 5,
                    "run_duration_sec": 60,
                    "flow_duration_sec": 0,
                    "concurrency": 8,
                    "payload_bytes": 64,
                },
                "flow_metrics": {
                    "requested_starts_per_sec": 5,
                    "actual_starts_per_sec": 5.0,
                    "actual_starts": 50,
                    "completed_flows": 50,
                    "failed_flows": 0,
                    "peak_active_flows": 2,
                    "flow_packet_rate_per_sec": 5,
                    "flow_byte_rate_per_sec": 320,
                },
                "host_metrics": {},
                "sustainable": True,
                "sustainability": {
                    "ratio_actual_over_requested": 1.0,
                    "failure_fraction": 0.0,
                },
            },
            {
                "run_id": "A_tcp_rate100_wall60s",
                "config": {
                    "profile": {"profile_id": "A_tcp", "kind": "starts", "proto": "tcp"},
                    "target_rate": 100,
                    "run_duration_sec": 60,
                    "flow_duration_sec": 0,
                    "concurrency": 8,
                    "payload_bytes": 64,
                },
                "flow_metrics": {
                    "requested_starts_per_sec": 100,
                    "actual_starts_per_sec": 12.0,
                    "actual_starts": 40,
                    "completed_flows": 30,
                    "failed_flows": 20,
                    "peak_active_flows": 8,
                    "flow_packet_rate_per_sec": 12,
                    "flow_byte_rate_per_sec": 800,
                },
                "host_metrics": {},
                "sustainable": False,
                "sustainability": {
                    "ratio_actual_over_requested": 0.12,
                    "failure_fraction": 0.33,
                },
            },
        ]
        summary = build_summary(reports)
        self.assertEqual(
            summary["profiles"]["A_tcp"]["overall_max_sustainable_rate"], 5)


if __name__ == "__main__":
    unittest.main(verbosity=2)
