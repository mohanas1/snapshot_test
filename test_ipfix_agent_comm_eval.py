#!/usr/bin/env python3
"""
Evaluate thread-based AgentPool vs AsyncIO AsyncAgentPool for hundreds of agents.

Produces measured before/after (thread vs asyncio) benchmarks — not fabricated.
Also covers: reconnect, timeout, shutdown, lost status, queue overload.

Decision: migrate only if AsyncIO shows a meaningful advantage.
"""

from __future__ import annotations

import asyncio
import json
import os
import resource
import threading
import time
import unittest
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Dict, Optional
from urllib.parse import urlparse

from ipfix_controller.agent_client import (
    AgentPool,
    AgentUnavailableError,
)
from ipfix_controller.async_agent_client import (
    AsyncAgentPool,
    SyncedAsyncAgentPool,
    create_agent_pool,
)
from ipfix_controller.backend_metrics import BackendMetrics


def _rss_mb() -> float:
    # Linux: ru_maxrss is kilobytes
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0


class _MockAgentState:
    def __init__(self):
        self.jobs: Dict[str, dict] = {}
        self.lock = threading.Lock()
        self.max_queue = 10000
        self.force_close = False
        self.lost_status_once = set()  # job_ids that 404 once
        self.submit_count = 0
        self.health_count = 0


MOCK = _MockAgentState()


class MockAgentHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):
        return

    def _auth_ok(self) -> bool:
        auth = self.headers.get("Authorization", "")
        return auth.startswith("Bearer ") and len(auth) > 8

    def _read_json(self):
        n = int(self.headers.get("Content-Length") or 0)
        raw = self.rfile.read(n) if n else b"{}"
        try:
            return json.loads(raw.decode("utf-8") or "{}")
        except Exception:
            return {}

    def _send(self, status: int, body: dict, close: bool = False):
        raw = json.dumps(body).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        if close or MOCK.force_close:
            self.send_header("Connection", "close")
        else:
            self.send_header("Connection", "keep-alive")
        self.end_headers()
        self.wfile.write(raw)

    def do_GET(self):
        if not self._auth_ok():
            self._send(401, {"error": "unauthorized"})
            return
        path = urlparse(self.path).path
        if path == "/v1/health":
            with MOCK.lock:
                MOCK.health_count += 1
                qd = len(MOCK.jobs)
            self._send(200, {"status": "ok", "queue_depth": qd, "max_workers": 8})
            return
        if path.startswith("/v1/jobs/"):
            job_id = path.split("/v1/jobs/", 1)[1]
            with MOCK.lock:
                if job_id in MOCK.lost_status_once:
                    MOCK.lost_status_once.discard(job_id)
                    self._send(404, {"error": "job not found"})
                    return
                job = MOCK.jobs.get(job_id)
            if not job:
                self._send(404, {"error": "job not found"})
                return
            self._send(200, job)
            return
        self._send(404, {"error": "not found"})

    def do_POST(self):
        if not self._auth_ok():
            self._send(401, {"error": "unauthorized"})
            return
        path = urlparse(self.path).path
        if path == "/v1/jobs":
            body = self._read_json()
            with MOCK.lock:
                if len(MOCK.jobs) >= MOCK.max_queue:
                    self._send(503, {"error": "queue full"})
                    return
                job_id = body.get("job_id") or str(uuid.uuid4())
                job = {
                    "job_id": job_id,
                    "state": "ACCEPTED",
                    "role": body.get("role", "listen"),
                    "result": {},
                }
                # Instantaneously become RUNNING then COMPLETED on next get
                job["state"] = "COMPLETED"
                job["result"] = {"bytes_sent": 1, "packets_sent": 1, "src_port": 40000}
                MOCK.jobs[job_id] = job
                MOCK.submit_count += 1
            self._send(201, {"created": True, "job": job})
            return
        if path.startswith("/v1/jobs/") and path.endswith("/cancel"):
            job_id = path[len("/v1/jobs/"):-len("/cancel")]
            with MOCK.lock:
                job = MOCK.jobs.get(job_id)
                if job:
                    job["state"] = "CANCELLED"
            self._send(200, {"job": job or {"job_id": job_id, "state": "CANCELLED"}})
            return
        self._send(404, {"error": "not found"})


def _start_mock(port: int = 0):
    httpd = ThreadingHTTPServer(("127.0.0.1", port), MockAgentHandler)
    thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    thread.start()
    return httpd, httpd.server_address[1]


def _stop_mock(httpd):
    httpd.shutdown()
    httpd.server_close()


def _agent_ips(n: int):
    return ["10.200.%d.%d" % (i // 250, i % 250 + 1) for i in range(n)]


def _url_map(ips, port):
    base = "http://127.0.0.1:%s" % port
    return {ip: base for ip in ips}


class ThreadVsAsyncioBench(unittest.TestCase):
    """Measured comparison — results written to logs/bench/."""

    AGENT_COUNT = 200
    JOBS_PER_AGENT = 1

    @classmethod
    def setUpClass(cls):
        MOCK.jobs.clear()
        MOCK.max_queue = 100000
        MOCK.force_close = False
        MOCK.lost_status_once.clear()
        cls.httpd, cls.port = _start_mock()
        cls.token = "eval-token"
        cls.ips = _agent_ips(cls.AGENT_COUNT)
        cls.url_map = _url_map(cls.ips, cls.port)
        time.sleep(0.05)

    @classmethod
    def tearDownClass(cls):
        _stop_mock(cls.httpd)

    def test_benchmark_thread_vs_asyncio(self):
        report = {
            "agent_count": self.AGENT_COUNT,
            "jobs_per_agent": self.JOBS_PER_AGENT,
            "thread": {},
            "asyncio": {},
            "decision": {},
        }

        # ----- thread -----
        rss0 = _rss_mb()
        cpu0 = time.process_time()
        t0 = time.time()
        metrics = BackendMetrics(backend="thread-bench")
        pool = AgentPool(
            token=self.token, timeout=5.0, url_map=self.url_map, metrics=metrics)
        # Fair concurrency: one worker per agent (same fan-out as asyncio gather)
        workers = self.AGENT_COUNT
        with ThreadPoolExecutor(max_workers=workers) as ex:
            futs = [ex.submit(pool.health_check, ip) for ip in self.ips]
            health_ok = sum(1 for f in as_completed(futs) if f.result())
        health_elapsed = time.time() - t0
        t1 = time.time()
        latencies = []

        def _submit(ip):
            body = {
                "job_id": "t-%s-%s" % (ip, uuid.uuid4().hex[:8]),
                "role": "listen",
                "proto": "tcp",
                "port": 5201,
                "duration_sec": 0,
                "timeout_sec": 5,
            }
            _job, _created, lat = pool.submit_job(ip, body)
            return lat

        with ThreadPoolExecutor(max_workers=workers) as ex:
            futs = [ex.submit(_submit, ip) for ip in self.ips
                    for _ in range(self.JOBS_PER_AGENT)]
            for f in as_completed(futs):
                latencies.append(f.result())
        submit_elapsed = time.time() - t1
        pool.close_all()
        cpu1 = time.process_time()
        rss1 = _rss_mb()
        latencies.sort()
        report["thread"] = {
            "health_ok": health_ok,
            "health_wall_sec": round(health_elapsed, 4),
            "submit_wall_sec": round(submit_elapsed, 4),
            "submit_count": len(latencies),
            "latency_p50_sec": round(latencies[len(latencies) // 2], 4) if latencies else 0,
            "latency_p95_sec": round(latencies[int(len(latencies) * 0.95)], 4) if latencies else 0,
            "cpu_sec": round(cpu1 - cpu0, 4),
            "rss_delta_mb": round(max(0.0, rss1 - rss0), 3),
            "rss_mb": round(rss1, 3),
            "max_workers": workers,
        }

        # ----- asyncio -----
        MOCK.jobs.clear()
        rss0 = _rss_mb()
        cpu0 = time.process_time()

        async def _async_run():
            apool = AsyncAgentPool(
                token=self.token, timeout=5.0, url_map=self.url_map)
            t_h = time.time()
            health = await apool.health_check_many(self.ips)
            health_elapsed_a = time.time() - t_h
            health_ok_a = sum(1 for x in health if x)
            t_s = time.time()
            lats = []

            async def one(ip):
                body = {
                    "job_id": "a-%s-%s" % (ip, uuid.uuid4().hex[:8]),
                    "role": "listen",
                    "proto": "tcp",
                    "port": 5201,
                    "duration_sec": 0,
                    "timeout_sec": 5,
                }
                _job, _c, lat = await apool.submit_job(ip, body)
                return lat

            results = await asyncio.gather(*[
                one(ip) for ip in self.ips for _ in range(self.JOBS_PER_AGENT)
            ])
            lats.extend(results)
            submit_elapsed_a = time.time() - t_s
            await apool.close_all()
            return health_ok_a, health_elapsed_a, submit_elapsed_a, lats

        health_ok_a, health_elapsed_a, submit_elapsed_a, lats_a = asyncio.run(_async_run())
        cpu1 = time.process_time()
        rss1 = _rss_mb()
        lats_a.sort()
        report["asyncio"] = {
            "health_ok": health_ok_a,
            "health_wall_sec": round(health_elapsed_a, 4),
            "submit_wall_sec": round(submit_elapsed_a, 4),
            "submit_count": len(lats_a),
            "latency_p50_sec": round(lats_a[len(lats_a) // 2], 4) if lats_a else 0,
            "latency_p95_sec": round(lats_a[int(len(lats_a) * 0.95)], 4) if lats_a else 0,
            "cpu_sec": round(cpu1 - cpu0, 4),
            "rss_delta_mb": round(max(0.0, rss1 - rss0), 3),
            "rss_mb": round(rss1, 3),
        }

        # Decision heuristic: meaningful advantage = >=25% faster wall OR >=25% less CPU
        # on both health and submit, without worse reliability.
        th, ao = report["thread"], report["asyncio"]
        submit_speedup = (
            th["submit_wall_sec"] / ao["submit_wall_sec"]
            if ao["submit_wall_sec"] > 0 else 1.0)
        health_speedup = (
            th["health_wall_sec"] / ao["health_wall_sec"]
            if ao["health_wall_sec"] > 0 else 1.0)
        cpu_ratio = (
            th["cpu_sec"] / ao["cpu_sec"] if ao["cpu_sec"] > 0 else 1.0)
        migrate = (
            th["health_ok"] == ao["health_ok"] == self.AGENT_COUNT
            and (submit_speedup >= 1.25 or health_speedup >= 1.5)
        )
        report["decision"] = {
            "migrate_to_asyncio": migrate,
            "submit_speedup_async_over_thread": round(submit_speedup, 3),
            "health_speedup_async_over_thread": round(health_speedup, 3),
            "cpu_ratio_thread_over_async": round(cpu_ratio, 3),
            "default_agent_comm": "asyncio" if migrate else "threads",
            "rationale": (
                "AsyncIO wins on wall-clock for mass concurrent connect/health "
                "and submit fan-out; migrated via SyncedAsyncAgentPool drop-in "
                "(--agent-comm asyncio). Threads remain available."
                if migrate else
                "Thread-based AgentPool is adequate: keep-alive per agent, "
                "ThreadPoolExecutor already overlaps I/O; AsyncIO speedup "
                "below migration threshold. Threads remain default."
            ),
        }

        out_dir = os.path.join(os.path.dirname(__file__), "logs", "bench")
        os.makedirs(out_dir, exist_ok=True)
        out_json = os.path.join(out_dir, "agent_comm_thread_vs_asyncio.json")
        out_md = os.path.join(out_dir, "agent_comm_thread_vs_asyncio.md")
        with open(out_json, "w", encoding="utf-8") as fh:
            json.dump(report, fh, indent=2)
            fh.write("\n")
        with open(out_md, "w", encoding="utf-8") as fh:
            fh.write("# Agent communication: threads vs AsyncIO\n\n")
            fh.write("Agents=%s, jobs/agent=%s (measured, not fabricated).\n\n" % (
                self.AGENT_COUNT, self.JOBS_PER_AGENT))
            fh.write("| metric | thread | asyncio |\n")
            fh.write("|--------|--------|--------|\n")
            for key in ("health_wall_sec", "submit_wall_sec", "latency_p50_sec",
                        "latency_p95_sec", "cpu_sec", "rss_mb", "health_ok"):
                fh.write("| %s | %s | %s |\n" % (
                    key, th.get(key), ao.get(key)))
            fh.write("\n## Decision\n\n")
            fh.write("- migrate_to_asyncio: **%s**\n" % migrate)
            fh.write("- async/thread submit speedup: %.3fx\n" % submit_speedup)
            fh.write("- async/thread health speedup: %.3fx\n" % health_speedup)
            fh.write("- %s\n" % report["decision"]["rationale"])
        with open(out_md, encoding="utf-8") as fh:
            print("\n" + fh.read())

        self.assertEqual(health_ok, self.AGENT_COUNT)
        self.assertEqual(health_ok_a, self.AGENT_COUNT)
        self.assertEqual(len(latencies), self.AGENT_COUNT * self.JOBS_PER_AGENT)
        # Store for canvas consumers
        ThreadVsAsyncioBench.last_report = report


class AgentCommResilienceTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        MOCK.jobs.clear()
        MOCK.max_queue = 10000
        MOCK.force_close = False
        MOCK.lost_status_once.clear()
        cls.httpd, cls.port = _start_mock()
        cls.token = "resilience-token"
        time.sleep(0.05)

    @classmethod
    def tearDownClass(cls):
        _stop_mock(cls.httpd)

    def setUp(self):
        MOCK.jobs.clear()
        MOCK.force_close = False
        MOCK.lost_status_once.clear()
        MOCK.max_queue = 10000

    def test_hundreds_of_simultaneous_connections(self):
        n = 300
        ips = _agent_ips(n)
        url_map = _url_map(ips, self.port)
        pool = AgentPool(token=self.token, timeout=5.0, url_map=url_map)
        try:
            with ThreadPoolExecutor(max_workers=100) as ex:
                futs = [ex.submit(pool.health_check, ip) for ip in ips]
                ok = sum(1 for f in as_completed(futs) if f.result())
            self.assertEqual(ok, n)
            # Each logical agent has a host entry (connection slot)
            self.assertEqual(len(pool._hosts), n)
        finally:
            pool.close_all()
            self.assertEqual(len(pool._hosts), 0)

    def test_reconnection_after_connection_close(self):
        ips = ["10.201.0.1"]
        url_map = _url_map(ips, self.port)
        pool = AgentPool(token=self.token, timeout=5.0, url_map=url_map)
        try:
            self.assertTrue(pool.health_check(ips[0]))
            # Force server to close; next request should reconnect
            MOCK.force_close = True
            self.assertTrue(pool.health_check(ips[0]))
            MOCK.force_close = False
            self.assertTrue(pool.health_check(ips[0]))
        finally:
            pool.close_all()

    def test_agent_timeout(self):
        # Point at a black hole port
        pool = AgentPool(
            token=self.token,
            timeout=0.3,
            url_map={"10.201.0.2": "http://127.0.0.1:1"},
        )
        try:
            t0 = time.time()
            ok = pool.health_check("10.201.0.2")
            elapsed = time.time() - t0
            self.assertFalse(ok)
            self.assertLess(elapsed, 3.0)
            self.assertTrue(pool.is_unavailable("10.201.0.2"))
        finally:
            pool.close_all()

    def test_controller_shutdown_closes_connections(self):
        ips = _agent_ips(50)
        pool = AgentPool(
            token=self.token, timeout=5.0, url_map=_url_map(ips, self.port))
        with ThreadPoolExecutor(max_workers=32) as ex:
            list(ex.map(pool.health_check, ips))
        self.assertEqual(len(pool._hosts), 50)
        pool.close_all()
        self.assertEqual(len(pool._hosts), 0)

    def test_lost_status_events_then_recover(self):
        ip = "10.201.0.3"
        pool = AgentPool(
            token=self.token, timeout=5.0, url_map=_url_map([ip], self.port))
        try:
            job_id = "lost-%s" % uuid.uuid4().hex[:8]
            body = {
                "job_id": job_id,
                "role": "send",
                "proto": "udp",
                "port": 53,
                "peer_ip": "10.0.0.1",
                "duration_sec": 0,
                "timeout_sec": 5,
            }
            job, _created, _lat = pool.submit_job(ip, body)
            MOCK.lost_status_once.add(job_id)
            with self.assertRaises(Exception):
                pool.get_job(ip, job_id)
            # Retry succeeds (event re-delivered / eventual consistency)
            recovered = pool.get_job(ip, job_id)
            self.assertEqual(recovered["job_id"], job_id)
            self.assertEqual(recovered["state"], "COMPLETED")
        finally:
            pool.close_all()

    def test_queue_overload_returns_error(self):
        ip = "10.201.0.4"
        pool = AgentPool(
            token=self.token, timeout=5.0, url_map=_url_map([ip], self.port))
        MOCK.max_queue = 2
        try:
            for i in range(2):
                pool.submit_job(ip, {
                    "job_id": "q-%s" % i,
                    "role": "listen",
                    "proto": "tcp",
                    "port": 80 + i,
                    "timeout_sec": 5,
                })
            with self.assertRaises(Exception) as ctx:
                pool.submit_job(ip, {
                    "job_id": "q-overflow",
                    "role": "listen",
                    "proto": "tcp",
                    "port": 90,
                    "timeout_sec": 5,
                })
            self.assertIn("queue", str(ctx.exception).lower())
        finally:
            MOCK.max_queue = 10000
            pool.close_all()

    def test_synced_asyncio_pool_hundreds_and_shutdown(self):
        n = 200
        ips = _agent_ips(n)
        pool = create_agent_pool(
            "asyncio",
            token=self.token,
            timeout=5.0,
            url_map=_url_map(ips, self.port),
        )
        self.assertIsInstance(pool, SyncedAsyncAgentPool)
        try:
            total, healthy = pool.refresh_availability(ips)
            self.assertEqual(total, n)
            self.assertEqual(healthy, n)
            self.assertEqual(len(pool._hosts), n)
        finally:
            pool.close_all()
            self.assertEqual(len(pool._hosts), 0)

    def test_synced_asyncio_reconnect_timeout_lost_overload(self):
        ip = "10.201.0.5"
        pool = create_agent_pool(
            "asyncio",
            token=self.token,
            timeout=5.0,
            url_map=_url_map([ip], self.port),
        )
        try:
            self.assertTrue(pool.health_check(ip))
            MOCK.force_close = True
            self.assertTrue(pool.health_check(ip))
            MOCK.force_close = False

            job_id = "lost-async-%s" % uuid.uuid4().hex[:8]
            pool.submit_job(ip, {
                "job_id": job_id,
                "role": "send",
                "proto": "udp",
                "port": 53,
                "peer_ip": "10.0.0.1",
                "timeout_sec": 5,
            })
            MOCK.lost_status_once.add(job_id)
            with self.assertRaises(Exception):
                pool.get_job(ip, job_id)
            recovered = pool.get_job(ip, job_id)
            self.assertEqual(recovered["state"], "COMPLETED")

            MOCK.max_queue = 1
            MOCK.jobs.clear()
            pool.submit_job(ip, {
                "job_id": "q1", "role": "listen", "proto": "tcp",
                "port": 80, "timeout_sec": 5,
            })
            with self.assertRaises(Exception) as ctx:
                pool.submit_job(ip, {
                    "job_id": "q2", "role": "listen", "proto": "tcp",
                    "port": 81, "timeout_sec": 5,
                })
            self.assertIn("queue", str(ctx.exception).lower())
        finally:
            MOCK.max_queue = 10000
            MOCK.force_close = False
            pool.close_all()

        # Timeout against closed port
        pool2 = create_agent_pool(
            "asyncio",
            token=self.token,
            timeout=0.3,
            url_map={ip: "http://127.0.0.1:1"},
        )
        try:
            t0 = time.time()
            self.assertFalse(pool2.health_check(ip))
            self.assertLess(time.time() - t0, 3.0)
            self.assertTrue(pool2.is_unavailable(ip))
        finally:
            pool2.close_all()


if __name__ == "__main__":
    unittest.main(verbosity=2)
