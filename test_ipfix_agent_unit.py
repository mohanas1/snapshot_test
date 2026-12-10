#!/usr/bin/env python3
"""Unit tests for ipfix_agent (no network server required for most cases)."""

import threading
import time
import unittest

from ipfix_agent.auth import check_auth, extract_bearer_token
from ipfix_agent.config import AgentConfig
from ipfix_agent.job_manager import JobConflictError, JobManager, QueueFullError
from ipfix_agent.models import Job, JobSpec, JobState
from ipfix_agent.validate import ValidationError, validate_job_payload
from ipfix_agent.workers import execute_job, run_send_job


class ValidateTests(unittest.TestCase):
    def test_rejects_unknown_fields(self):
        with self.assertRaises(ValidationError) as ctx:
            validate_job_payload({
                "job_id": "j1",
                "role": "listen",
                "proto": "tcp",
                "port": 80,
                "cmd": "rm -rf /",
            })
        self.assertIn("unknown", str(ctx.exception))

    def test_send_requires_peer_ip(self):
        with self.assertRaises(ValidationError):
            validate_job_payload({
                "job_id": "j2",
                "role": "send",
                "proto": "udp",
                "port": 53,
            })

    def test_rejects_peer_0_0_0_0(self):
        with self.assertRaises(ValidationError):
            validate_job_payload({
                "job_id": "j3",
                "role": "send",
                "proto": "tcp",
                "port": 80,
                "peer_ip": "0.0.0.0",
            })

    def test_duration_zero_allowed(self):
        spec = validate_job_payload({
            "job_id": "j4",
            "role": "listen",
            "proto": "udp",
            "port": 9999,
            "duration_sec": 0,
        })
        self.assertEqual(spec.duration_sec, 0)

    def test_payload_bounds(self):
        with self.assertRaises(ValidationError):
            validate_job_payload({
                "job_id": "j5",
                "role": "listen",
                "proto": "tcp",
                "port": 80,
                "payload_min": 100,
                "payload_max": 50,
            })


class AuthTests(unittest.TestCase):
    def test_bearer_extract(self):
        self.assertEqual(extract_bearer_token("Bearer abc"), "abc")
        self.assertIsNone(extract_bearer_token("Basic abc"))

    def test_require_auth(self):
        ok, _ = check_auth("Bearer secret", "secret", True)
        self.assertTrue(ok)
        ok, err = check_auth("Bearer wrong", "secret", True)
        self.assertFalse(ok)
        self.assertIn("invalid", err)
        ok, _ = check_auth(None, "secret", False)
        self.assertTrue(ok)


class JobManagerTests(unittest.TestCase):
    def setUp(self):
        self.cfg = AgentConfig(
            require_auth=False,
            auth_token="",
            max_queue_size=2,
            max_workers=1,
            job_retention_sec=3600,
            heartbeat_interval_sec=0.2,
            default_job_timeout_sec=5,
        )
        self.mgr = JobManager(self.cfg)
        self.mgr.start()

    def tearDown(self):
        self.mgr.shutdown(wait_timeout=3)

    def _spec(self, job_id, **kwargs):
        base = {
            "job_id": job_id,
            "role": "listen",
            "proto": "udp",
            "port": 18000,
            "duration_sec": 0,
            "timeout_sec": 2,
        }
        base.update(kwargs)
        return validate_job_payload(base)

    def test_idempotent_submit(self):
        # Use a port that will time out quickly without traffic
        spec = self._spec("idem-1", port=18001, timeout_sec=1)
        job1, created1 = self.mgr.submit(spec)
        self.assertTrue(created1)
        job2, created2 = self.mgr.submit(spec)
        self.assertFalse(created2)
        self.assertIs(job1, job2)

    def test_conflict_different_payload(self):
        spec_a = self._spec("conflict-1", port=18002)
        self.mgr.submit(spec_a)
        spec_b = self._spec("conflict-1", port=18003)
        with self.assertRaises(JobConflictError):
            self.mgr.submit(spec_b)

    def test_queue_full(self):
        # Block the single worker with a long listen, then fill queue.
        long_spec = self._spec("block", port=18010, timeout_sec=30, duration_sec=30)
        self.mgr.submit(long_spec)
        time.sleep(0.2)
        self.mgr.submit(self._spec("q1", port=18011, timeout_sec=30, duration_sec=30))
        self.mgr.submit(self._spec("q2", port=18012, timeout_sec=30, duration_sec=30))
        with self.assertRaises(QueueFullError):
            self.mgr.submit(self._spec("q3", port=18013, timeout_sec=30, duration_sec=30))
        # cleanup
        for jid in ("block", "q1", "q2"):
            try:
                self.mgr.cancel(jid)
            except Exception:
                pass

    def test_cancel_before_run(self):
        # Saturate worker, queue another, cancel queued job.
        self.mgr.submit(self._spec("hold", port=18020, timeout_sec=20, duration_sec=20))
        time.sleep(0.15)
        queued, _ = self.mgr.submit(self._spec("to-cancel", port=18021, timeout_sec=20, duration_sec=20))
        self.mgr.cancel("to-cancel")
        deadline = time.time() + 5
        while time.time() < deadline and queued.state not in (
                JobState.CANCELLED, JobState.COMPLETED, JobState.FAILED, JobState.TIMED_OUT):
            time.sleep(0.05)
        self.assertEqual(queued.state, JobState.CANCELLED)
        self.mgr.cancel("hold")


class WorkerSemanticsTests(unittest.TestCase):
    def test_udp_send_does_not_claim_delivery(self):
        spec = JobSpec(
            job_id="udp-local",
            role="send",
            proto="udp",
            port=19099,
            peer_ip="127.0.0.1",
            duration_sec=0,
            payload_mode="fixed",
            payload_min=32,
            payload_max=32,
            timeout_sec=5,
        )
        job = Job(spec=spec, state=JobState.ACCEPTED)
        stop = threading.Event()
        result = run_send_job(job, stop, heartbeat=lambda: None, heartbeat_interval_sec=1)
        self.assertFalse(result.udp_delivery_confirmed)
        self.assertEqual(result.packets_sent, 1)
        self.assertIn("not confirmed", result.note.lower())

    def test_duration_zero_one_packet(self):
        spec = JobSpec(
            job_id="tcp-would-fail-connect",
            role="send",
            proto="udp",
            port=19100,
            peer_ip="127.0.0.1",
            duration_sec=0,
            payload_min=8,
            payload_max=8,
            timeout_sec=5,
        )
        job = Job(spec=spec)
        stop = threading.Event()
        execute_job(job, stop, heartbeat_interval_sec=1)
        self.assertEqual(job.state, JobState.COMPLETED)
        self.assertEqual(job.result.packets_sent, 1)


if __name__ == "__main__":
    unittest.main()
