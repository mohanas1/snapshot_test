#!/usr/bin/env python3
"""Integration tests: agent HTTP API + real localhost TCP/UDP traffic."""

import json
import threading
import time
import unittest
import urllib.error
import urllib.request
from http.client import HTTPConnection

from ipfix_agent.config import AgentConfig
from ipfix_agent.job_manager import JobManager
from ipfix_agent.logging_setup import setup_logging
from ipfix_agent.models import JobState
from ipfix_agent.server import create_server


class AgentIntegrationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        setup_logging("WARNING", json_logs=False)
        cls.token = "test-token-integration"
        cls.cfg = AgentConfig(
            bind_host="127.0.0.1",
            bind_port=0,  # ephemeral — ThreadingHTTPServer assigns
            auth_token=cls.token,
            require_auth=True,
            max_queue_size=32,
            max_workers=4,
            default_job_timeout_sec=10,
            heartbeat_interval_sec=0.5,
            log_json=False,
        )
        cls.manager = JobManager(cls.cfg)
        cls.manager.start()
        cls.httpd = create_server(cls.cfg, manager=cls.manager)
        # Re-bind note: create_server already bound to port 0
        cls.port = cls.httpd.server_address[1]
        cls.thread = threading.Thread(target=cls.httpd.serve_forever, daemon=True)
        cls.thread.start()
        # wait until accepting
        deadline = time.time() + 5
        while time.time() < deadline:
            try:
                cls._request("GET", "/v1/health")
                break
            except Exception:
                time.sleep(0.05)

    @classmethod
    def tearDownClass(cls):
        cls.httpd.shutdown()
        cls.manager.shutdown(wait_timeout=5)
        cls.httpd.server_close()

    @classmethod
    def _request(cls, method, path, body=None, expect_status=None):
        data = None if body is None else json.dumps(body).encode("utf-8")
        headers = {
            "Authorization": "Bearer %s" % cls.token,
            "Content-Type": "application/json",
            "Connection": "close",
        }
        conn = HTTPConnection("127.0.0.1", cls.port, timeout=10)
        try:
            conn.request(method, path, body=data, headers=headers)
            resp = conn.getresponse()
            raw = resp.read()
            payload = json.loads(raw.decode("utf-8") or "{}")
            if expect_status is not None:
                assert resp.status == expect_status, (resp.status, payload)
            return resp.status, payload
        finally:
            conn.close()

    def _wait_job(self, job_id, timeout=10.0):
        deadline = time.time() + timeout
        last = None
        while time.time() < deadline:
            status, last = self._request("GET", "/v1/jobs/%s" % job_id)
            self.assertEqual(status, 200)
            if last["state"] in (
                    JobState.COMPLETED.value,
                    JobState.FAILED.value,
                    JobState.CANCELLED.value,
                    JobState.TIMED_OUT.value):
                return last
            time.sleep(0.05)
        self.fail("job %s did not finish: %s" % (job_id, last))

    def test_health_requires_auth(self):
        conn = HTTPConnection("127.0.0.1", self.port, timeout=5)
        try:
            conn.request("GET", "/v1/health")
            resp = conn.getresponse()
            self.assertEqual(resp.status, 401)
            resp.read()
        finally:
            conn.close()

    def test_health_ok(self):
        status, body = self._request("GET", "/v1/health", expect_status=200)
        self.assertEqual(body["status"], "ok")
        self.assertIn("active_workers", body)

    def test_tcp_listen_and_send_duration_zero(self):
        port = 21001
        listen_id = "tcp-listen-1"
        send_id = "tcp-send-1"
        self._request("POST", "/v1/jobs", {
            "job_id": listen_id,
            "role": "listen",
            "proto": "tcp",
            "port": port,
            "duration_sec": 5,
            "timeout_sec": 10,
            "bind_ip": "127.0.0.1",
        }, expect_status=201)
        # Wait until listening/running
        deadline = time.time() + 5
        while time.time() < deadline:
            _, st = self._request("GET", "/v1/jobs/%s" % listen_id)
            if st["state"] == JobState.RUNNING.value:
                break
            time.sleep(0.05)
        self._request("POST", "/v1/jobs", {
            "job_id": send_id,
            "role": "send",
            "proto": "tcp",
            "port": port,
            "peer_ip": "127.0.0.1",
            "duration_sec": 0,
            "payload_mode": "fixed",
            "payload_min": 100,
            "payload_max": 100,
            "timeout_sec": 10,
            "bind_ip": "127.0.0.1",
        }, expect_status=201)
        send_done = self._wait_job(send_id)
        listen_done = self._wait_job(listen_id)
        self.assertEqual(send_done["state"], JobState.COMPLETED.value)
        self.assertEqual(send_done["result"]["packets_sent"], 1)
        self.assertEqual(send_done["result"]["bytes_sent"], 100)
        self.assertEqual(listen_done["state"], JobState.COMPLETED.value)
        self.assertGreaterEqual(listen_done["result"]["bytes_received"], 100)

    def test_udp_listen_and_send_no_delivery_claim(self):
        port = 21002
        listen_id = "udp-listen-1"
        send_id = "udp-send-1"
        self._request("POST", "/v1/jobs", {
            "job_id": listen_id,
            "role": "listen",
            "proto": "udp",
            "port": port,
            "duration_sec": 5,
            "timeout_sec": 10,
            "bind_ip": "127.0.0.1",
        }, expect_status=201)
        deadline = time.time() + 5
        while time.time() < deadline:
            _, st = self._request("GET", "/v1/jobs/%s" % listen_id)
            if st["state"] == JobState.RUNNING.value:
                break
            time.sleep(0.05)
        self._request("POST", "/v1/jobs", {
            "job_id": send_id,
            "role": "send",
            "proto": "udp",
            "port": port,
            "peer_ip": "127.0.0.1",
            "duration_sec": 0,
            "payload_min": 40,
            "payload_max": 40,
            "timeout_sec": 10,
            "bind_ip": "127.0.0.1",
        }, expect_status=201)
        send_done = self._wait_job(send_id)
        listen_done = self._wait_job(listen_id)
        self.assertEqual(send_done["state"], JobState.COMPLETED.value)
        self.assertEqual(send_done["result"]["packets_sent"], 1)
        self.assertFalse(send_done["result"]["udp_delivery_confirmed"])
        self.assertEqual(listen_done["state"], JobState.COMPLETED.value)
        self.assertEqual(listen_done["result"]["packets_received"], 1)

    def test_idempotent_http_submit(self):
        body = {
            "job_id": "idem-http",
            "role": "listen",
            "proto": "udp",
            "port": 21003,
            "duration_sec": 1,
            "timeout_sec": 2,
            "bind_ip": "127.0.0.1",
        }
        s1, r1 = self._request("POST", "/v1/jobs", body)
        self.assertIn(s1, (200, 201))
        self.assertTrue(r1["created"])
        s2, r2 = self._request("POST", "/v1/jobs", body)
        self.assertEqual(s2, 200)
        self.assertFalse(r2["created"])
        self._wait_job("idem-http", timeout=5)

    def test_cancel_running_listen(self):
        port = 21004
        job_id = "cancel-listen"
        self._request("POST", "/v1/jobs", {
            "job_id": job_id,
            "role": "listen",
            "proto": "tcp",
            "port": port,
            "duration_sec": 30,
            "timeout_sec": 30,
            "bind_ip": "127.0.0.1",
        }, expect_status=201)
        deadline = time.time() + 5
        while time.time() < deadline:
            _, st = self._request("GET", "/v1/jobs/%s" % job_id)
            if st["state"] == JobState.RUNNING.value:
                break
            time.sleep(0.05)
        self._request("POST", "/v1/jobs/%s/cancel" % job_id, {}, expect_status=200)
        done = self._wait_job(job_id, timeout=5)
        self.assertEqual(done["state"], JobState.CANCELLED.value)


if __name__ == "__main__":
    unittest.main()
