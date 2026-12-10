"""
HTTP client pool for persistent guest VM traffic agents.

Uses stdlib http.client with per-host keep-alive connections.
Does not execute remote shells — only the agent job API.
"""

from __future__ import annotations

import json
import logging
import socket
import threading
import time
import uuid
from http.client import HTTPConnection, HTTPException, HTTPSConnection
from typing import Any, Dict, Iterable, Optional, Sequence, Set, Tuple
from urllib.parse import urlparse

from .backend_metrics import BackendMetrics

LOG = logging.getLogger("ipfix_controller.agent")

TERMINAL = frozenset({"COMPLETED", "FAILED", "CANCELLED", "TIMED_OUT"})
RUNNING_LIKE = frozenset({"RUNNING", "COMPLETED", "FAILED", "CANCELLED", "TIMED_OUT"})


class AgentClientError(Exception):
    pass


class AgentUnavailableError(AgentClientError):
    pass


class _HostConn:
    def __init__(self, base_url: str, timeout: float):
        parsed = urlparse(base_url if "://" in base_url else "http://%s" % base_url)
        if parsed.scheme not in ("http", "https"):
            raise AgentClientError("unsupported agent URL scheme: %s" % parsed.scheme)
        self.scheme = parsed.scheme
        self.host = parsed.hostname or "127.0.0.1"
        self.port = parsed.port or (443 if self.scheme == "https" else 80)
        self.timeout = float(timeout)
        self.lock = threading.Lock()
        self.conn = None  # type: ignore
        self.healthy = False
        self.last_error = ""
        self.base_url = "%s://%s:%s" % (self.scheme, self.host, self.port)

    def _new_conn(self):
        if self.scheme == "https":
            return HTTPSConnection(self.host, self.port, timeout=self.timeout)
        return HTTPConnection(self.host, self.port, timeout=self.timeout)

    def request(self, method: str, path: str, body: Optional[dict], headers: dict) -> Tuple[int, dict, float]:
        payload = None if body is None else json.dumps(body).encode("utf-8")
        hdrs = dict(headers)
        hdrs.setdefault("Connection", "keep-alive")
        if payload is not None:
            hdrs["Content-Type"] = "application/json"
            hdrs["Content-Length"] = str(len(payload))
        t0 = time.time()
        with self.lock:
            last_exc = None
            for attempt in range(2):
                try:
                    if self.conn is None:
                        self.conn = self._new_conn()
                    self.conn.request(method, path, body=payload, headers=hdrs)
                    resp = self.conn.getresponse()
                    raw = resp.read()
                    latency = time.time() - t0
                    try:
                        data = json.loads(raw.decode("utf-8") or "{}")
                    except Exception:
                        data = {"raw": raw.decode("utf-8", "replace")}
                    if not isinstance(data, dict):
                        data = {"value": data}
                    return resp.status, data, latency
                except (OSError, socket.error, HTTPException) as exc:
                    last_exc = exc
                    try:
                        if self.conn is not None:
                            self.conn.close()
                    except Exception:
                        pass
                    self.conn = None
                    if attempt == 0:
                        continue
            self.healthy = False
            self.last_error = str(last_exc)
            raise AgentUnavailableError(
                "agent %s unavailable: %s" % (self.base_url, last_exc)) from last_exc

    def close(self) -> None:
        with self.lock:
            if self.conn is not None:
                try:
                    self.conn.close()
                except Exception:
                    pass
                self.conn = None


class AgentPool:
    """Connection manager + job API for many guest agents."""

    def __init__(
        self,
        token: str,
        default_port: int = 8743,
        timeout: float = 10.0,
        url_map: Optional[Dict[str, str]] = None,
        metrics: Optional[BackendMetrics] = None,
        poll_interval_sec: float = 0.05,
    ):
        self.token = token or ""
        self.default_port = int(default_port)
        self.timeout = float(timeout)
        self.url_map = dict(url_map or {})
        self.metrics = metrics or BackendMetrics(backend="agent")
        self.poll_interval_sec = float(poll_interval_sec)
        self._hosts: Dict[str, _HostConn] = {}
        self._hosts_lock = threading.Lock()
        self._unavailable: Set[str] = set()

    def _headers(self) -> dict:
        hdrs = {"Accept": "application/json"}
        if self.token:
            hdrs["Authorization"] = "Bearer %s" % self.token
        return hdrs

    def base_url_for(self, vm_ip: str) -> str:
        if vm_ip in self.url_map:
            return self.url_map[vm_ip]
        return "http://%s:%s" % (vm_ip, self.default_port)

    def _host(self, vm_ip: str) -> _HostConn:
        with self._hosts_lock:
            conn = self._hosts.get(vm_ip)
            if conn is None:
                conn = _HostConn(self.base_url_for(vm_ip), self.timeout)
                self._hosts[vm_ip] = conn
            return conn

    def close_all(self) -> None:
        with self._hosts_lock:
            hosts = list(self._hosts.values())
            self._hosts.clear()
        for h in hosts:
            h.close()

    def mark_unavailable(self, vm_ip: str, reason: str = "") -> None:
        self._unavailable.add(vm_ip)
        host = self._hosts.get(vm_ip)
        if host is not None:
            host.healthy = False
            host.last_error = reason or host.last_error
        LOG.warning("agent marked unavailable ip=%s reason=%s", vm_ip, reason)

    def is_unavailable(self, vm_ip: str) -> bool:
        return vm_ip in self._unavailable

    def health_check(self, vm_ip: str) -> bool:
        host = self._host(vm_ip)
        try:
            status, body, latency = host.request("GET", "/v1/health", None, self._headers())
            self.metrics.record_response(latency)
            ok = status == 200 and body.get("status") == "ok"
            host.healthy = ok
            if ok:
                self._unavailable.discard(vm_ip)
                qd = body.get("queue_depth")
                if qd is not None:
                    self.metrics.record_queue_depth(int(qd))
            else:
                host.last_error = "health status=%s body=%s" % (status, body)
                self._unavailable.add(vm_ip)
            return ok
        except AgentUnavailableError as exc:
            host.healthy = False
            host.last_error = str(exc)
            self._unavailable.add(vm_ip)
            return False

    def refresh_availability(self, vm_ips: Iterable[str]) -> Tuple[int, int]:
        """Parallel health probes (ThreadPoolExecutor) for hundreds of agents."""
        from concurrent.futures import ThreadPoolExecutor, as_completed

        ips = list(vm_ips)
        if not ips:
            self.metrics.set_agent_availability(0, 0)
            return 0, 0
        workers = min(64, max(8, len(ips)))
        healthy = 0
        with ThreadPoolExecutor(max_workers=workers) as ex:
            futs = {ex.submit(self.health_check, ip): ip for ip in ips}
            for fut in as_completed(futs):
                try:
                    if fut.result():
                        healthy += 1
                except Exception:
                    pass
        self.metrics.set_agent_availability(len(ips), healthy)
        return len(ips), healthy

    def get_metrics(self, vm_ip: str) -> dict:
        host = self._host(vm_ip)
        status, body, latency = host.request("GET", "/v1/metrics", None, self._headers())
        self.metrics.record_response(latency)
        if status != 200:
            raise AgentClientError("metrics failed status=%s %s" % (status, body))
        if "queue_depth" in body:
            self.metrics.record_queue_depth(int(body["queue_depth"]))
        return body

    def submit_job(self, vm_ip: str, body: dict) -> Tuple[dict, bool, float]:
        """
        Submit a job. Returns (job_dict, created, submit_latency_sec).
        Counts as submission — not a flow start.
        """
        if self.is_unavailable(vm_ip):
            # One recovery probe before failing hard.
            if not self.health_check(vm_ip):
                raise AgentUnavailableError("agent unavailable for %s" % vm_ip)
        host = self._host(vm_ip)
        try:
            status, data, latency = host.request("POST", "/v1/jobs", body, self._headers())
        except AgentUnavailableError:
            self.mark_unavailable(vm_ip, "submit connection failed")
            raise
        self.metrics.record_response(latency)
        if status in (200, 201):
            job = data.get("job") or data
            created = bool(data.get("created", status == 201))
            accepted = str(job.get("state", "")).upper() in (
                "CREATED", "ACCEPTED", "RUNNING", "COMPLETED")
            self.metrics.record_submit(latency, accepted=accepted)
            return job, created, latency
        if status == 409:
            job = (data.get("job") or data)
            self.metrics.record_submit(latency, accepted=True)
            return job, False, latency
        if status in (401, 403):
            self.mark_unavailable(vm_ip, "auth failed")
            raise AgentClientError("agent auth failed for %s: %s" % (vm_ip, data))
        if status == 503:
            raise AgentClientError("agent queue full on %s: %s" % (vm_ip, data))
        raise AgentClientError("submit failed on %s status=%s %s" % (vm_ip, status, data))

    def get_job(self, vm_ip: str, job_id: str) -> dict:
        host = self._host(vm_ip)
        try:
            status, data, latency = host.request(
                "GET", "/v1/jobs/%s" % job_id, None, self._headers())
        except AgentUnavailableError:
            self.mark_unavailable(vm_ip, "get_job connection failed")
            raise
        self.metrics.record_response(latency)
        if status == 404:
            raise AgentClientError("job not found %s on %s" % (job_id, vm_ip))
        if status != 200:
            raise AgentClientError("get_job failed status=%s %s" % (status, data))
        return data

    def cancel_job(self, vm_ip: str, job_id: str) -> dict:
        host = self._host(vm_ip)
        try:
            status, data, latency = host.request(
                "POST", "/v1/jobs/%s/cancel" % job_id, {}, self._headers())
        except AgentUnavailableError:
            self.mark_unavailable(vm_ip, "cancel connection failed")
            raise
        self.metrics.record_response(latency)
        if status == 404:
            raise AgentClientError("job not found %s on %s" % (job_id, vm_ip))
        if status != 200:
            raise AgentClientError("cancel failed status=%s %s" % (status, data))
        return data.get("job") or data

    def wait_job(
        self,
        vm_ip: str,
        job_id: str,
        want_states: Sequence[str],
        timeout_sec: float,
    ) -> dict:
        want = {s.upper() for s in want_states}
        deadline = time.time() + max(0.1, float(timeout_sec))
        last = None
        while time.time() < deadline:
            last = self.get_job(vm_ip, job_id)
            state = str(last.get("state", "")).upper()
            if state in want:
                return last
            if state in TERMINAL and state not in want:
                return last
            time.sleep(self.poll_interval_sec)
        raise AgentClientError(
            "timeout waiting for job %s on %s (last=%s)" % (job_id, vm_ip, last))

    @staticmethod
    def new_job_id(prefix: str = "flow") -> str:
        return "%s-%s" % (prefix, uuid.uuid4())
