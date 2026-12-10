#!/usr/bin/env python3
"""
Comparative benchmark: SSH-local equivalent vs agent execution backends.

Runs identical duration-0 TCP/UDP workloads and writes a report.
SSH path uses local subprocesses of the same PYTHON_SERVER/CLIENT payloads
(Paramiko is preserved in production; guests are not required for this lab
comparison). Agent path uses two real in-process guest agents.
"""

from __future__ import annotations

import json
import os
import socket
import subprocess
import tempfile
import threading
import time
import unittest
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
from http.server import ThreadingHTTPServer

import ipfix_live as live
from ipfix_agent.config import AgentConfig
from ipfix_agent.job_manager import JobManager
from ipfix_agent.logging_setup import setup_logging
from ipfix_agent.server import create_server
from ipfix_controller import AgentPool, BackendMetrics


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
        max_queue_size=64,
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


def _ssh_local_flow(proto, port, duration, payload_min=64):
    """Legacy-equivalent: spawn PYTHON_SERVER then PYTHON_CLIENT locally."""
    metrics_note = {"started": False, "completed": False, "failed": False}
    server_log = tempfile.NamedTemporaryFile(delete=False)
    client_log = tempfile.NamedTemporaryFile(delete=False)
    server_log.close()
    client_log.close()
    t0 = time.time()
    try:
        srv_cmd = [
            "python3", "-c", live.PYTHON_SERVER, proto, str(port), str(max(duration, 0) + 15),
        ]
        cli_cmd = [
            "python3", "-u", "-c", live.PYTHON_CLIENT, proto, "127.0.0.1", str(port),
            str(duration), "fixed", str(payload_min), str(payload_min), "0",
        ]
        with open(server_log.name, "w") as srv_out, open(client_log.name, "w") as cli_out:
            srv = subprocess.Popen(srv_cmd, stdout=srv_out, stderr=subprocess.STDOUT)
            # Do not TCP-connect to probe readiness — PYTHON_SERVER accept()s once.
            time.sleep(0.15)
            cli = subprocess.Popen(cli_cmd, stdout=cli_out, stderr=subprocess.STDOUT)
            metrics_note["started"] = True
            rc = cli.wait(timeout=max(duration, 0) + 20)
            try:
                srv.wait(timeout=5)
            except Exception:
                srv.kill()
        ok = rc == 0
        metrics_note["completed"] = ok
        metrics_note["failed"] = not ok
        return {
            "finished": ok,
            "error": "" if ok else "client exit %s" % rc,
            "elapsed": time.time() - t0,
            "lifecycle": metrics_note,
            "execution_backend": "ssh-local",
        }
    except Exception as exc:
        metrics_note["failed"] = True
        return {
            "finished": False,
            "error": str(exc),
            "elapsed": time.time() - t0,
            "lifecycle": metrics_note,
            "execution_backend": "ssh-local",
        }
    finally:
        try:
            os.unlink(server_log.name)
            os.unlink(client_log.name)
        except Exception:
            pass


class BackendCompareTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        setup_logging("WARNING", json_logs=False)
        cls.token = "bench-token"
        cls.port_a = _free_port()
        cls.port_b = _free_port()
        cls.cfg_a, cls.mgr_a, cls.httpd_a = _start_agent(cls.token, cls.port_a)
        cls.cfg_b, cls.mgr_b, cls.httpd_b = _start_agent(cls.token, cls.port_b)
        # 127.0.0.0/8 is loopback on Linux — distinct data IPs, agents on localhost.
        cls.url_map = {
            "127.0.0.1": "http://127.0.0.1:%s" % cls.port_a,
            "127.0.0.2": "http://127.0.0.1:%s" % cls.port_b,
        }
        # Wait for health
        pool = AgentPool(token=cls.token, url_map=cls.url_map, timeout=5)
        deadline = time.time() + 5
        while time.time() < deadline:
            if pool.health_check("127.0.0.1") and pool.health_check("127.0.0.2"):
                break
            time.sleep(0.05)
        pool.close_all()

    @classmethod
    def tearDownClass(cls):
        _stop_agent(cls.mgr_a, cls.httpd_a)
        _stop_agent(cls.mgr_b, cls.httpd_b)

    def test_agent_lifecycle_not_counting_submit_as_start(self):
        metrics = BackendMetrics(backend="agent")
        pool = AgentPool(token=self.token, url_map=self.url_map, metrics=metrics, timeout=5)
        live._EXECUTION_BACKEND = "agent"
        live._AGENT_POOL = pool
        live._BACKEND_METRICS = metrics
        try:
            src = {"ip": "127.0.0.1", "client": True}
            dst = {"ip": "127.0.0.2", "client": True}
            port = _free_port()
            result = live._flow_once_agent(
                src, dst, "tcp", port, 0, "fixed", 64, 64, 0)
            self.assertTrue(result["finished"], result.get("error"))
            self.assertTrue(result["lifecycle"]["listen_submitted"])
            self.assertTrue(result["lifecycle"]["send_submitted"])
            self.assertTrue(result["lifecycle"]["flow_started"])
            self.assertTrue(result["lifecycle"]["flow_completed"])
            snap = metrics.snapshot()
            # Submissions (listen+send) > flow starts (exactly one flow)
            self.assertGreaterEqual(snap["jobs_submitted"], 2)
            self.assertEqual(snap["flows_started"], 1)
            self.assertEqual(snap["flows_completed"], 1)
            self.assertNotEqual(snap["jobs_submitted"], snap["flows_started"])
        finally:
            pool.close_all()
            live._AGENT_POOL = None
            live._BACKEND_METRICS = None
            live._EXECUTION_BACKEND = "ssh"

    def test_comparative_benchmark_report(self):
        n_flows = 8
        ports_tcp = [_free_port() for _ in range(n_flows // 2)]
        ports_udp = [_free_port() for _ in range(n_flows - len(ports_tcp))]
        workload = (
            [("tcp", p) for p in ports_tcp] +
            [("udp", p) for p in ports_udp]
        )

        # --- agent backend ---
        agent_metrics = BackendMetrics(backend="agent")
        pool = AgentPool(token=self.token, url_map=self.url_map, metrics=agent_metrics, timeout=8)
        live._EXECUTION_BACKEND = "agent"
        live._AGENT_POOL = pool
        live._BACKEND_METRICS = agent_metrics
        src = {"ip": "127.0.0.1", "client": True}
        dst = {"ip": "127.0.0.2", "client": True}
        agent_results = []
        t_agent = time.time()
        try:
            with ThreadPoolExecutor(max_workers=4) as ex:
                futs = [
                    ex.submit(
                        live._flow_once_agent, src, dst, proto, port, 0, "fixed", 64, 64, 0)
                    for proto, port in workload
                ]
                for fut in as_completed(futs):
                    agent_results.append(fut.result())
        finally:
            agent_elapsed = time.time() - t_agent
            agent_snap = agent_metrics.snapshot()
            pool.close_all()
            live._AGENT_POOL = None
            live._BACKEND_METRICS = None
            live._EXECUTION_BACKEND = "ssh"

        # --- ssh-local equivalent ---
        ssh_metrics = BackendMetrics(backend="ssh-local")
        ssh_results = []
        t_ssh = time.time()
        with ThreadPoolExecutor(max_workers=4) as ex:
            futs = [
                ex.submit(_ssh_local_flow, proto, port, 0, 64)
                for proto, port in workload
            ]
            for fut in as_completed(futs):
                r = fut.result()
                ssh_results.append(r)
                if r["lifecycle"]["started"]:
                    ssh_metrics.record_flow_started()
                if r["lifecycle"]["completed"]:
                    ssh_metrics.record_flow_completed()
                if r["lifecycle"]["failed"]:
                    ssh_metrics.record_flow_failed()
                # approximate submit==start for legacy local spawn accounting clarity
                ssh_metrics.record_submit(0.0, accepted=True)
        ssh_elapsed = time.time() - t_ssh
        ssh_snap = ssh_metrics.snapshot()

        agent_ok = sum(1 for r in agent_results if r.get("finished"))
        ssh_ok = sum(1 for r in ssh_results if r.get("finished"))
        report = {
            "workload": {
                "flows": n_flows,
                "duration_sec": 0,
                "protos": dict(Counter(p for p, _ in workload)),
                "threads": 4,
            },
            "agent": {
                "elapsed_sec": round(agent_elapsed, 4),
                "finished": agent_ok,
                "failed": n_flows - agent_ok,
                "metrics": agent_snap,
            },
            "ssh_local_equivalent": {
                "elapsed_sec": round(ssh_elapsed, 4),
                "finished": ssh_ok,
                "failed": n_flows - ssh_ok,
                "metrics": ssh_snap,
                "note": (
                    "Uses local subprocess PYTHON_SERVER/CLIENT (same payloads as "
                    "Paramiko SSH path). Not a remote Paramiko RTT measurement."
                ),
            },
            "comparison": {
                "agent_vs_ssh_local_elapsed_ratio": round(
                    agent_elapsed / ssh_elapsed, 4) if ssh_elapsed else None,
                "agent_flow_start_rate": agent_snap["actual_flow_start_rate_per_sec"],
                "ssh_local_flow_start_rate": ssh_snap["actual_flow_start_rate_per_sec"],
                "agent_jobs_submitted_vs_flows_started": {
                    "submitted": agent_snap["jobs_submitted"],
                    "flows_started": agent_snap["flows_started"],
                    "equal": agent_snap["jobs_submitted"] == agent_snap["flows_started"],
                },
            },
        }
        out_dir = os.path.join(os.path.dirname(os.path.abspath(__file__)), "logs", "bench")
        os.makedirs(out_dir, exist_ok=True)
        out_path = os.path.join(out_dir, "backend_compare_report.json")
        with open(out_path, "w", encoding="utf-8") as fh:
            json.dump(report, fh, indent=2)
            fh.write("\n")
        md_path = os.path.join(out_dir, "backend_compare_report.md")
        with open(md_path, "w", encoding="utf-8") as fh:
            fh.write("# IPFIX backend comparative benchmark\n\n")
            fh.write("Identical workload: **%d** duration-0 flows (TCP+UDP), 4 workers.\n\n" % n_flows)
            fh.write("| Backend | Finished | Failed | Elapsed (s) | Flow-start rate (/s) | Completion rate (/s) |\n")
            fh.write("|---------|----------|--------|-------------|----------------------|----------------------|\n")
            fh.write("| agent | %s | %s | %.3f | %.3f | %.3f |\n" % (
                agent_ok, n_flows - agent_ok, agent_elapsed,
                agent_snap["actual_flow_start_rate_per_sec"],
                agent_snap["completion_rate_per_sec"]))
            fh.write("| ssh-local equivalent | %s | %s | %.3f | %.3f | %.3f |\n\n" % (
                ssh_ok, n_flows - ssh_ok, ssh_elapsed,
                ssh_snap["actual_flow_start_rate_per_sec"],
                ssh_snap["completion_rate_per_sec"]))
            fh.write("## Accounting check (agent)\n\n")
            fh.write("- jobs_submitted=%s (listen+send posts)\n" % agent_snap["jobs_submitted"])
            fh.write("- flows_started=%s (send reached RUNNING)\n" % agent_snap["flows_started"])
            fh.write("- flows_completed=%s\n" % agent_snap["flows_completed"])
            fh.write("- submitted == started? **%s** (must be false)\n\n" % (
                agent_snap["jobs_submitted"] == agent_snap["flows_started"]))
            fh.write("## Notes\n\n")
            fh.write(report["ssh_local_equivalent"]["note"] + "\n")
            fh.write("\nReport JSON: `%s`\n" % out_path)

        with open(md_path, "r", encoding="utf-8") as fh:
            print("\n" + fh.read())
        self.assertEqual(agent_ok, n_flows, agent_results)
        self.assertEqual(ssh_ok, n_flows, ssh_results)
        self.assertGreater(agent_snap["jobs_submitted"], agent_snap["flows_started"])
        self.assertTrue(os.path.isfile(md_path))


if __name__ == "__main__":
    unittest.main(verbosity=2)
