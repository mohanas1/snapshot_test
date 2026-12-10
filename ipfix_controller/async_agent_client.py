"""
AsyncIO agent HTTP client + sync bridge for incremental migration.

Uses stdlib asyncio + open_connection only (no aiohttp dependency).
SyncedAsyncAgentPool exposes the same sync surface as AgentPool so
ipfix_live / CLI / rate controller / accounting stay unchanged.
"""

from __future__ import annotations

import asyncio
import json
import logging
import threading
import time
import uuid
from typing import Any, Dict, Iterable, Optional, Sequence, Set, Tuple
from urllib.parse import urlparse

from .agent_client import (
    AgentClientError,
    AgentUnavailableError,
    TERMINAL,
)
from .backend_metrics import BackendMetrics

LOG = logging.getLogger("ipfix_controller.agent.async")


class AsyncAgentClientError(AgentClientError):
    pass


class AsyncAgentUnavailableError(AgentUnavailableError):
    pass


class _AsyncHostConn:
    def __init__(self, base_url: str, timeout: float):
        parsed = urlparse(base_url if "://" in base_url else "http://%s" % base_url)
        self.host = parsed.hostname or "127.0.0.1"
        self.port = parsed.port or 80
        self.timeout = float(timeout)
        self.base_url = "http://%s:%s" % (self.host, self.port)
        self._reader = None
        self._writer = None
        self._lock = asyncio.Lock()
        self.healthy = False
        self.last_error = ""

    async def _ensure(self) -> None:
        if self._writer is not None and not self._writer.is_closing():
            return
        self._reader, self._writer = await asyncio.wait_for(
            asyncio.open_connection(self.host, self.port),
            timeout=self.timeout,
        )

    async def _close_unlocked(self) -> None:
        if self._writer is not None:
            try:
                self._writer.close()
                await self._writer.wait_closed()
            except Exception:
                pass
        self._reader = None
        self._writer = None

    async def close(self) -> None:
        async with self._lock:
            await self._close_unlocked()

    async def request(
        self, method: str, path: str, body: Optional[dict], headers: dict
    ) -> Tuple[int, dict, float]:
        payload = b"" if body is None else json.dumps(body).encode("utf-8")
        hdrs = dict(headers)
        hdrs.setdefault("Host", "%s:%s" % (self.host, self.port))
        hdrs.setdefault("Connection", "keep-alive")
        if body is not None:
            hdrs["Content-Type"] = "application/json"
            hdrs["Content-Length"] = str(len(payload))
        req = "%s %s HTTP/1.1\r\n" % (method, path)
        for k, v in hdrs.items():
            req += "%s: %s\r\n" % (k, v)
        req += "\r\n"
        raw_req = req.encode("utf-8") + payload

        t0 = time.time()
        async with self._lock:
            last_exc = None
            for attempt in range(2):
                try:
                    await self._ensure()
                    self._writer.write(raw_req)
                    await self._writer.drain()
                    status_line = await asyncio.wait_for(
                        self._reader.readline(), timeout=self.timeout)
                    if not status_line:
                        raise AsyncAgentUnavailableError("empty response")
                    parts = status_line.decode("utf-8", "replace").split()
                    status = int(parts[1]) if len(parts) >= 2 else 0
                    content_length = 0
                    connection_close = False
                    while True:
                        line = await asyncio.wait_for(
                            self._reader.readline(), timeout=self.timeout)
                        if line in (b"\r\n", b"\n", b""):
                            break
                        low = line.decode("utf-8", "replace").lower()
                        if low.startswith("content-length:"):
                            content_length = int(low.split(":", 1)[1].strip())
                        if low.startswith("connection:") and "close" in low:
                            connection_close = True
                    raw = b""
                    if content_length:
                        raw = await asyncio.wait_for(
                            self._reader.readexactly(content_length),
                            timeout=self.timeout)
                    latency = time.time() - t0
                    try:
                        data = json.loads(raw.decode("utf-8") or "{}")
                    except Exception:
                        data = {"raw": raw.decode("utf-8", "replace")}
                    if not isinstance(data, dict):
                        data = {"value": data}
                    if connection_close:
                        await self._close_unlocked()
                    return status, data, latency
                except Exception as exc:
                    last_exc = exc
                    await self._close_unlocked()
                    if attempt == 0:
                        continue
            self.healthy = False
            self.last_error = str(last_exc)
            raise AsyncAgentUnavailableError(
                "agent %s unavailable: %s" % (self.base_url, last_exc)) from last_exc


class AsyncAgentPool:
    """Async counterpart to AgentPool (used under SyncedAsyncAgentPool)."""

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
        self.metrics = metrics or BackendMetrics(backend="agent-async")
        self.poll_interval_sec = float(poll_interval_sec)
        self._hosts: Dict[str, _AsyncHostConn] = {}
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

    def _host(self, vm_ip: str) -> _AsyncHostConn:
        if vm_ip not in self._hosts:
            self._hosts[vm_ip] = _AsyncHostConn(self.base_url_for(vm_ip), self.timeout)
        return self._hosts[vm_ip]

    def mark_unavailable(self, vm_ip: str, reason: str = "") -> None:
        self._unavailable.add(vm_ip)
        host = self._hosts.get(vm_ip)
        if host is not None:
            host.healthy = False
            host.last_error = reason or host.last_error
        LOG.warning("agent marked unavailable ip=%s reason=%s", vm_ip, reason)

    def is_unavailable(self, vm_ip: str) -> bool:
        return vm_ip in self._unavailable

    async def health_check(self, vm_ip: str) -> bool:
        host = self._host(vm_ip)
        try:
            status, body, latency = await host.request(
                "GET", "/v1/health", None, self._headers())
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
        except AsyncAgentUnavailableError as exc:
            host.healthy = False
            host.last_error = str(exc)
            self._unavailable.add(vm_ip)
            return False

    async def health_check_many(self, ips):
        return await asyncio.gather(*[self.health_check(ip) for ip in ips])

    async def refresh_availability(self, vm_ips: Iterable[str]) -> Tuple[int, int]:
        ips = list(vm_ips)
        results = await self.health_check_many(ips)
        healthy = sum(1 for x in results if x)
        self.metrics.set_agent_availability(len(ips), healthy)
        return len(ips), healthy

    async def get_metrics(self, vm_ip: str) -> dict:
        host = self._host(vm_ip)
        status, body, latency = await host.request(
            "GET", "/v1/metrics", None, self._headers())
        self.metrics.record_response(latency)
        if status != 200:
            raise AsyncAgentClientError("metrics failed status=%s %s" % (status, body))
        if "queue_depth" in body:
            self.metrics.record_queue_depth(int(body["queue_depth"]))
        return body

    async def submit_job(self, vm_ip: str, body: dict) -> Tuple[dict, bool, float]:
        if self.is_unavailable(vm_ip):
            if not await self.health_check(vm_ip):
                raise AsyncAgentUnavailableError("agent unavailable for %s" % vm_ip)
        host = self._host(vm_ip)
        try:
            status, data, latency = await host.request(
                "POST", "/v1/jobs", body, self._headers())
        except AsyncAgentUnavailableError:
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
            raise AsyncAgentClientError("agent auth failed for %s: %s" % (vm_ip, data))
        if status == 503:
            raise AsyncAgentClientError("agent queue full on %s: %s" % (vm_ip, data))
        raise AsyncAgentClientError(
            "submit failed on %s status=%s %s" % (vm_ip, status, data))

    async def get_job(self, vm_ip: str, job_id: str) -> dict:
        host = self._host(vm_ip)
        try:
            status, data, latency = await host.request(
                "GET", "/v1/jobs/%s" % job_id, None, self._headers())
        except AsyncAgentUnavailableError:
            self.mark_unavailable(vm_ip, "get_job connection failed")
            raise
        self.metrics.record_response(latency)
        if status == 404:
            raise AsyncAgentClientError("job not found %s on %s" % (job_id, vm_ip))
        if status != 200:
            raise AsyncAgentClientError("get_job failed status=%s %s" % (status, data))
        return data

    async def cancel_job(self, vm_ip: str, job_id: str) -> dict:
        host = self._host(vm_ip)
        try:
            status, data, latency = await host.request(
                "POST", "/v1/jobs/%s/cancel" % job_id, {}, self._headers())
        except AsyncAgentUnavailableError:
            self.mark_unavailable(vm_ip, "cancel connection failed")
            raise
        self.metrics.record_response(latency)
        if status == 404:
            raise AsyncAgentClientError("job not found %s on %s" % (job_id, vm_ip))
        if status != 200:
            raise AsyncAgentClientError("cancel failed status=%s %s" % (status, data))
        return data.get("job") or data

    async def wait_job(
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
            last = await self.get_job(vm_ip, job_id)
            state = str(last.get("state", "")).upper()
            if state in want:
                return last
            if state in TERMINAL and state not in want:
                return last
            await asyncio.sleep(self.poll_interval_sec)
        raise AsyncAgentClientError(
            "timeout waiting for job %s on %s (last=%s)" % (job_id, vm_ip, last))

    async def close_all(self) -> None:
        for host in list(self._hosts.values()):
            await host.close()
        self._hosts.clear()

    @staticmethod
    def new_job_id(prefix: str = "flow") -> str:
        return "%s-%s" % (prefix, uuid.uuid4())


class SyncedAsyncAgentPool:
    """
    Drop-in sync facade over AsyncAgentPool.

    Runs a dedicated asyncio loop in a daemon thread so existing thread-pool
    scheduling in ipfix_live can call the same methods as AgentPool.
    """

    def __init__(
        self,
        token: str,
        default_port: int = 8743,
        timeout: float = 10.0,
        url_map: Optional[Dict[str, str]] = None,
        metrics: Optional[BackendMetrics] = None,
        poll_interval_sec: float = 0.05,
    ):
        self._pool = AsyncAgentPool(
            token=token,
            default_port=default_port,
            timeout=timeout,
            url_map=url_map,
            metrics=metrics,
            poll_interval_sec=poll_interval_sec,
        )
        self.token = self._pool.token
        self.default_port = self._pool.default_port
        self.timeout = self._pool.timeout
        self.url_map = self._pool.url_map
        self.metrics = self._pool.metrics
        self.poll_interval_sec = self._pool.poll_interval_sec
        self._loop = asyncio.new_event_loop()
        self._ready = threading.Event()
        self._thread = threading.Thread(
            target=self._run_loop, name="agent-async-loop", daemon=True)
        self._thread.start()
        if not self._ready.wait(timeout=5.0):
            raise AgentClientError("asyncio agent loop failed to start")

    def _run_loop(self) -> None:
        asyncio.set_event_loop(self._loop)
        self._ready.set()
        self._loop.run_forever()

    def _call(self, coro, timeout: Optional[float] = None):
        if not self._thread.is_alive():
            raise AgentClientError("asyncio agent loop is not running")
        fut = asyncio.run_coroutine_threadsafe(coro, self._loop)
        wait = self.timeout * 4 if timeout is None else timeout
        try:
            return fut.result(timeout=wait)
        except AgentClientError:
            raise
        except Exception as exc:
            # Unwrap concurrent.futures wrapper around agent errors
            cause = getattr(exc, "__cause__", None) or getattr(exc, "__context__", None)
            if isinstance(exc, AgentClientError):
                raise
            if isinstance(cause, AgentClientError):
                raise cause
            raise

    def base_url_for(self, vm_ip: str) -> str:
        return self._pool.base_url_for(vm_ip)

    def mark_unavailable(self, vm_ip: str, reason: str = "") -> None:
        self._pool.mark_unavailable(vm_ip, reason)

    def is_unavailable(self, vm_ip: str) -> bool:
        return self._pool.is_unavailable(vm_ip)

    def health_check(self, vm_ip: str) -> bool:
        return self._call(self._pool.health_check(vm_ip))

    def refresh_availability(self, vm_ips: Iterable[str]) -> Tuple[int, int]:
        ips = list(vm_ips)
        return self._call(
            self._pool.refresh_availability(ips),
            timeout=max(30.0, self.timeout * 2 + len(ips) * 0.05),
        )

    def get_metrics(self, vm_ip: str) -> dict:
        return self._call(self._pool.get_metrics(vm_ip))

    def submit_job(self, vm_ip: str, body: dict) -> Tuple[dict, bool, float]:
        return self._call(self._pool.submit_job(vm_ip, body))

    def get_job(self, vm_ip: str, job_id: str) -> dict:
        return self._call(self._pool.get_job(vm_ip, job_id))

    def cancel_job(self, vm_ip: str, job_id: str) -> dict:
        return self._call(self._pool.cancel_job(vm_ip, job_id))

    def wait_job(
        self,
        vm_ip: str,
        job_id: str,
        want_states: Sequence[str],
        timeout_sec: float,
    ) -> dict:
        return self._call(
            self._pool.wait_job(vm_ip, job_id, want_states, timeout_sec),
            timeout=float(timeout_sec) + self.timeout + 5.0,
        )

    def close_all(self) -> None:
        try:
            self._call(self._pool.close_all(), timeout=self.timeout + 5.0)
        finally:
            if self._loop.is_running():
                self._loop.call_soon_threadsafe(self._loop.stop)
            self._thread.join(timeout=5.0)
            if not self._loop.is_closed():
                self._loop.close()

    @property
    def _hosts(self):
        # Tests inspect connection slot count.
        return self._pool._hosts

    @staticmethod
    def new_job_id(prefix: str = "flow") -> str:
        return AsyncAgentPool.new_job_id(prefix)


def create_agent_pool(
    comm: str,
    token: str,
    default_port: int = 8743,
    timeout: float = 10.0,
    url_map: Optional[Dict[str, str]] = None,
    metrics: Optional[BackendMetrics] = None,
    poll_interval_sec: float = 0.05,
):
    """Factory: threads -> AgentPool, asyncio -> SyncedAsyncAgentPool."""
    from .agent_client import AgentPool

    mode = (comm or "asyncio").strip().lower()
    if mode in ("asyncio", "async", "aio"):
        return SyncedAsyncAgentPool(
            token=token,
            default_port=default_port,
            timeout=timeout,
            url_map=url_map,
            metrics=metrics,
            poll_interval_sec=poll_interval_sec,
        )
    if mode in ("threads", "thread", "sync"):
        return AgentPool(
            token=token,
            default_port=default_port,
            timeout=timeout,
            url_map=url_map,
            metrics=metrics,
            poll_interval_sec=poll_interval_sec,
        )
    raise ValueError("unknown agent-comm mode: %s (use threads|asyncio)" % comm)
