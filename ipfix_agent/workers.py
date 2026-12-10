"""Local TCP/UDP listen and send workers (guest-to-guest traffic)."""

from __future__ import annotations

import logging
import random
import socket
import threading
import time
from typing import Callable, Optional

from .models import Job, JobResult, JobState

LOG = logging.getLogger("ipfix_agent.workers")


def _payload_label(mode: str, lo: int, hi: int) -> str:
    if mode == "fixed":
        return str(lo)
    return "random %s-%s" % (lo, hi)


def _next_payload(mode: str, lo: int, hi: int, buffer: bytes) -> bytes:
    if mode == "fixed":
        size = lo
    else:
        size = random.randint(lo, hi)
    return buffer[:size]


def _set_reuse(sock: socket.socket) -> None:
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    try:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEPORT, 1)
    except (AttributeError, OSError):
        pass


class CancelledError(Exception):
    pass


class TimedOutError(Exception):
    pass


def _check_cancel(job: Job) -> None:
    if job.cancel_requested:
        raise CancelledError("cancel requested")


def run_listen_job(
    job: Job,
    stop_event: threading.Event,
    heartbeat: Callable[[], None],
    heartbeat_interval_sec: float = 2.0,
) -> JobResult:
    """
    Bind and receive traffic. For TCP: accept one connection and read until EOF/timeout.
    For UDP: receive datagrams until idle-after-first or deadline.
    """
    spec = job.spec
    result = JobResult(
        note="listen worker; UDP receipt is local socket evidence only",
    )
    deadline = time.time() + max(0.1, float(spec.timeout_sec))
    # For listen, duration_sec bounds how long we accept traffic after ready.
    # Align with PYTHON_SERVER: timeout arg was ready_timeout for accept window.
    accept_window = max(1.0, float(spec.duration_sec) if spec.duration_sec > 0 else float(spec.timeout_sec))

    if spec.proto == "udp":
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        _set_reuse(sock)
        sock.bind((spec.bind_ip, spec.port))
        sock.settimeout(0.5)
        job.set_state(JobState.RUNNING)
        heartbeat()
        total = 0
        packets = 0
        end = time.time() + accept_window
        last_hb = time.time()
        try:
            while time.time() < end and time.time() < deadline:
                _check_cancel(job)
                if stop_event.is_set():
                    raise CancelledError("agent shutting down")
                if time.time() - last_hb >= heartbeat_interval_sec:
                    heartbeat()
                    last_hb = time.time()
                try:
                    data, _addr = sock.recvfrom(65535)
                except socket.timeout:
                    if packets:
                        break
                    continue
                total += len(data)
                packets += 1
            if time.time() >= deadline and packets == 0:
                raise TimedOutError("listen timed out with no datagrams")
        finally:
            sock.close()
        result.bytes_received = total
        result.packets_received = packets
        return result

    # TCP
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    _set_reuse(sock)
    sock.bind((spec.bind_ip, spec.port))
    sock.listen(1)
    sock.settimeout(0.5)
    job.set_state(JobState.RUNNING)
    heartbeat()
    conn = None
    total = 0
    packets = 0
    accept_deadline = time.time() + accept_window
    last_hb = time.time()
    try:
        while conn is None:
            _check_cancel(job)
            if stop_event.is_set():
                raise CancelledError("agent shutting down")
            if time.time() >= accept_deadline or time.time() >= deadline:
                raise TimedOutError("timeout waiting for TCP connection")
            if time.time() - last_hb >= heartbeat_interval_sec:
                heartbeat()
                last_hb = time.time()
            try:
                conn, _addr = sock.accept()
            except socket.timeout:
                continue
        conn.settimeout(0.5)
        read_deadline = time.time() + max(accept_window, float(spec.timeout_sec))
        while time.time() < read_deadline and time.time() < deadline:
            _check_cancel(job)
            if stop_event.is_set():
                raise CancelledError("agent shutting down")
            if time.time() - last_hb >= heartbeat_interval_sec:
                heartbeat()
                last_hb = time.time()
            try:
                data = conn.recv(65536)
            except socket.timeout:
                if packets:
                    break
                continue
            if not data:
                break
            total += len(data)
            packets += 1
    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass
        sock.close()
    result.bytes_received = total
    result.packets_received = packets
    return result


def run_send_job(
    job: Job,
    stop_event: threading.Event,
    heartbeat: Callable[[], None],
    heartbeat_interval_sec: float = 2.0,
) -> JobResult:
    """
    Send traffic to peer_ip:port.

    duration_sec == 0 => one write/datagram then close (matches ipfix_live PYTHON_CLIENT).
    UDP: a successful sendto() only proves local send — never delivery.
    """
    spec = job.spec
    if not spec.peer_ip:
        raise ValueError("peer_ip required for send")

    buffer = b"x" * spec.payload_max
    label = _payload_label(spec.payload_mode, spec.payload_min, spec.payload_max)
    result = JobResult(
        note="udp_delivery_confirmed=false; send success is not receive proof",
        udp_delivery_confirmed=False,
    )
    deadline = time.time() + max(0.1, float(spec.timeout_sec))
    duration = int(spec.duration_sec)

    if spec.proto == "udp":
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        _set_reuse(sock)
        sock.bind((spec.bind_ip if spec.bind_ip != "0.0.0.0" else "", spec.sport))
        src_port = sock.getsockname()[1]
        result.src_port = src_port
        job.set_state(JobState.RUNNING)
        heartbeat()
        end = time.time() + duration
        sent = 0
        packets = 0
        last_hb = time.time()
        try:
            while True:
                _check_cancel(job)
                if stop_event.is_set():
                    raise CancelledError("agent shutting down")
                if time.time() >= deadline:
                    raise TimedOutError("send timed out")
                if time.time() - last_hb >= heartbeat_interval_sec:
                    heartbeat()
                    last_hb = time.time()
                payload = _next_payload(spec.payload_mode, spec.payload_min, spec.payload_max, buffer)
                # Local success only — do not treat as destination receipt.
                sock.sendto(payload, (spec.peer_ip, spec.port))
                sent += len(payload)
                packets += 1
                if duration <= 0 or time.time() >= end:
                    break
                time.sleep(0.01)
        finally:
            sock.close()
        result.bytes_sent = sent
        result.packets_sent = packets
        result.note = (
            "udp sent locally proto=udp src_port=%s dst_port=%s payload=%s; "
            "delivery not confirmed" % (src_port, spec.port, label)
        )
        return result

    # TCP
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    _set_reuse(sock)
    sock.bind((spec.bind_ip if spec.bind_ip != "0.0.0.0" else "", spec.sport))
    sock.settimeout(min(15.0, max(1.0, float(spec.timeout_sec))))
    job.set_state(JobState.RUNNING)
    heartbeat()
    try:
        _check_cancel(job)
        sock.connect((spec.peer_ip, spec.port))
        sock.settimeout(0.5)
        src_port = sock.getsockname()[1]
        result.src_port = src_port
        end = time.time() + duration
        sent = 0
        packets = 0
        last_hb = time.time()
        while True:
            _check_cancel(job)
            if stop_event.is_set():
                raise CancelledError("agent shutting down")
            if time.time() >= deadline:
                raise TimedOutError("send timed out")
            if time.time() - last_hb >= heartbeat_interval_sec:
                heartbeat()
                last_hb = time.time()
            payload = _next_payload(spec.payload_mode, spec.payload_min, spec.payload_max, buffer)
            n = sock.send(payload)
            sent += n
            packets += 1
            if duration <= 0 or time.time() >= end:
                break
    finally:
        sock.close()
    result.bytes_sent = sent
    result.packets_sent = packets
    result.note = "tcp send proto=tcp src_port=%s dst_port=%s payload=%s" % (
        result.src_port, spec.port, label)
    return result


def execute_job(
    job: Job,
    stop_event: threading.Event,
    heartbeat_interval_sec: float = 2.0,
) -> None:
    """Run one job to a terminal state. Caller owns concurrency limits."""

    def heartbeat() -> None:
        job.heartbeat()

    try:
        if job.spec.role == "listen":
            result = run_listen_job(job, stop_event, heartbeat, heartbeat_interval_sec)
        else:
            result = run_send_job(job, stop_event, heartbeat, heartbeat_interval_sec)
        with job._lock:
            if job.cancel_requested:
                job.result = result
                job.set_state(JobState.CANCELLED, error="cancelled")
                return
            job.result = result
            job.set_state(JobState.COMPLETED)
    except CancelledError as exc:
        job.set_state(JobState.CANCELLED, error=str(exc))
    except TimedOutError as exc:
        job.set_state(JobState.TIMED_OUT, error=str(exc))
    except Exception as exc:
        LOG.exception("job failed job_id=%s", job.spec.job_id)
        job.set_state(JobState.FAILED, error=str(exc))
