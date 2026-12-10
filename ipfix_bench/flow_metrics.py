"""
Aggregate real flow outcomes.

Explicit rule: job submission / acceptance is NEVER counted as a successful
network flow. Actual starts require lifecycle.flow_started or equivalent
traffic evidence (src_port, bytes/packets sent/received).
"""

from __future__ import annotations

import threading
import time
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional


@dataclass
class FlowOutcome:
    """Normalized per-flow accounting from a real executor result."""

    proto: str
    submitted: bool = False
    accepted: bool = False
    started: bool = False  # actual traffic start
    completed: bool = False
    failed: bool = False
    tcp_connect_ok: Optional[bool] = None
    tcp_write_ok: Optional[bool] = None
    udp_send_ok: Optional[bool] = None
    udp_dst_packets: Optional[int] = None
    bytes_sent: Optional[int] = None
    packets_sent: Optional[int] = None
    bytes_received: Optional[int] = None
    packets_received: Optional[int] = None
    error: str = ""
    started_at: Optional[float] = None
    finished_at: Optional[float] = None

    @classmethod
    def from_result(cls, result: dict) -> "FlowOutcome":
        life = result.get("lifecycle") or {}
        proto = str(result.get("proto", "")).lower()
        started = bool(life.get("flow_started"))
        # Evidence fallback (still not submission): src_port or bytes/packets
        if not started:
            if result.get("src_port") is not None:
                started = True
            elif result.get("bytes_sent") or result.get("packets_sent"):
                started = True
            elif result.get("bytes_received") or result.get("packets_received"):
                started = True

        completed = bool(life.get("flow_completed")) or (
            bool(result.get("finished")) and not result.get("error"))
        failed = bool(life.get("flow_failed")) or bool(result.get("error")) or (
            not completed and not started)

        bytes_sent = result.get("bytes_sent")
        packets_sent = result.get("packets_sent")
        bytes_recv = result.get("bytes_received")
        packets_recv = result.get("packets_received")

        # Parse agent log lines if structured fields missing
        client_log = str(result.get("client_log") or "")
        server_log = str(result.get("server_log") or "")
        if packets_sent is None and "packets_sent=" in client_log:
            try:
                packets_sent = int(client_log.split("packets_sent=")[1].split()[0])
            except (IndexError, ValueError):
                pass
        if bytes_sent is None and "bytes_sent=" in client_log:
            try:
                bytes_sent = int(client_log.split("bytes_sent=")[1].split()[0])
            except (IndexError, ValueError):
                pass
        if packets_recv is None and "packets_received=" in server_log:
            try:
                packets_recv = int(server_log.split("packets_received=")[1].split()[0])
            except (IndexError, ValueError):
                pass
        if bytes_recv is None and "bytes_received=" in server_log:
            try:
                bytes_recv = int(server_log.split("bytes_received=")[1].split()[0])
            except (IndexError, ValueError):
                pass

        tcp_connect = tcp_write = udp_send = None
        if proto == "tcp":
            tcp_connect = bool(started and not (
                "connect" in str(result.get("error", "")).lower()))
            if completed and (bytes_sent or 0) > 0:
                tcp_write = True
            elif started and failed:
                tcp_write = False
            elif started and completed:
                tcp_write = True if (bytes_sent is None or bytes_sent > 0) else False
        elif proto == "udp":
            udp_send = bool(started and (packets_sent is None or packets_sent > 0))

        return cls(
            proto=proto,
            submitted=bool(life.get("send_submitted") or life.get("listen_submitted")),
            accepted=bool(life.get("send_accepted") or life.get("listen_accepted")),
            started=started,
            completed=completed,
            failed=failed and not completed,
            tcp_connect_ok=tcp_connect,
            tcp_write_ok=tcp_write,
            udp_send_ok=udp_send,
            udp_dst_packets=packets_recv if proto == "udp" else None,
            bytes_sent=bytes_sent,
            packets_sent=packets_sent,
            bytes_received=bytes_recv,
            packets_received=packets_recv,
            error=str(result.get("error") or ""),
            started_at=result.get("_bench_started_at"),
            finished_at=result.get("_bench_finished_at"),
        )


@dataclass
class FlowMetricsAggregator:
    """Thread-safe counters for a benchmark run."""

    requested_rate: float = 0.0
    started_at: float = field(default_factory=time.time)
    _lock: threading.Lock = field(default_factory=threading.Lock, repr=False)

    jobs_submitted: int = 0
    jobs_accepted: int = 0
    actual_starts: int = 0
    completed_flows: int = 0
    failed_flows: int = 0

    tcp_connect_ok: int = 0
    tcp_connect_fail: int = 0
    tcp_write_ok: int = 0
    tcp_write_fail: int = 0
    udp_send_ok: int = 0
    udp_send_fail: int = 0
    udp_dst_packets_total: int = 0
    udp_dst_observe_samples: int = 0

    bytes_sent_total: int = 0
    packets_sent_total: int = 0
    bytes_received_total: int = 0
    packets_received_total: int = 0

    active_flows: int = 0
    peak_active_flows: int = 0

    first_start_at: Optional[float] = None
    last_start_at: Optional[float] = None
    start_timestamps: List[float] = field(default_factory=list)

    outcomes: List[FlowOutcome] = field(default_factory=list)
    max_outcomes_kept: int = 5000

    def on_submit(self) -> None:
        with self._lock:
            self.jobs_submitted += 1

    def on_accept(self) -> None:
        with self._lock:
            self.jobs_accepted += 1

    def begin_active(self) -> None:
        with self._lock:
            self.active_flows += 1
            if self.active_flows > self.peak_active_flows:
                self.peak_active_flows = self.active_flows

    def end_active(self) -> None:
        with self._lock:
            self.active_flows = max(0, self.active_flows - 1)

    def record(self, result: dict) -> FlowOutcome:
        outcome = FlowOutcome.from_result(result)
        now = time.time()
        with self._lock:
            if outcome.submitted:
                # submissions already counted by on_submit when available;
                # ensure at least consistent if executor only returns result
                pass
            if outcome.accepted:
                pass
            if outcome.started:
                self.actual_starts += 1
                ts = outcome.started_at or now
                if self.first_start_at is None:
                    self.first_start_at = ts
                self.last_start_at = ts
                if len(self.start_timestamps) < 20000:
                    self.start_timestamps.append(ts)
            if outcome.completed:
                self.completed_flows += 1
            if outcome.failed:
                self.failed_flows += 1

            if outcome.proto == "tcp":
                if outcome.tcp_connect_ok is True:
                    self.tcp_connect_ok += 1
                elif outcome.tcp_connect_ok is False:
                    self.tcp_connect_fail += 1
                if outcome.tcp_write_ok is True:
                    self.tcp_write_ok += 1
                elif outcome.tcp_write_ok is False:
                    self.tcp_write_fail += 1
            elif outcome.proto == "udp":
                if outcome.udp_send_ok is True:
                    self.udp_send_ok += 1
                elif outcome.udp_send_ok is False:
                    self.udp_send_fail += 1
                if outcome.udp_dst_packets is not None:
                    self.udp_dst_packets_total += int(outcome.udp_dst_packets)
                    self.udp_dst_observe_samples += 1

            if outcome.bytes_sent is not None:
                self.bytes_sent_total += int(outcome.bytes_sent)
            if outcome.packets_sent is not None:
                self.packets_sent_total += int(outcome.packets_sent)
            if outcome.bytes_received is not None:
                self.bytes_received_total += int(outcome.bytes_received)
            if outcome.packets_received is not None:
                self.packets_received_total += int(outcome.packets_received)

            if len(self.outcomes) < self.max_outcomes_kept:
                self.outcomes.append(outcome)
        return outcome

    def snapshot(self, wall_end: Optional[float] = None) -> Dict[str, Any]:
        with self._lock:
            now = wall_end if wall_end is not None else time.time()
            elapsed = max(1e-6, now - self.started_at)
            start_span = None
            actual_rate = None
            if self.first_start_at is not None and self.last_start_at is not None:
                start_span = max(1e-6, self.last_start_at - self.first_start_at)
                if self.actual_starts >= 2:
                    actual_rate = (self.actual_starts - 1) / start_span
                elif self.actual_starts == 1:
                    actual_rate = 1.0 / elapsed
            wall_start_rate = self.actual_starts / elapsed

            return {
                "requested_starts_per_sec": self.requested_rate,
                "actual_starts_per_sec": (
                    round(actual_rate, 4) if actual_rate is not None
                    else round(wall_start_rate, 4)),
                "actual_starts_per_sec_wall": round(wall_start_rate, 4),
                "jobs_submitted": self.jobs_submitted,
                "jobs_accepted": self.jobs_accepted,
                "actual_starts": self.actual_starts,
                "completed_flows": self.completed_flows,
                "failed_flows": self.failed_flows,
                "successful_tcp_connections": self.tcp_connect_ok,
                "failed_tcp_connections": self.tcp_connect_fail,
                "successful_tcp_writes": self.tcp_write_ok,
                "failed_tcp_writes": self.tcp_write_fail,
                "udp_sends_ok": self.udp_send_ok,
                "udp_sends_fail": self.udp_send_fail,
                "destination_observed_udp_packets": self.udp_dst_packets_total,
                "destination_udp_observe_samples": self.udp_dst_observe_samples,
                "bytes_sent_total": self.bytes_sent_total,
                "packets_sent_total": self.packets_sent_total,
                "bytes_received_total": self.bytes_received_total,
                "packets_received_total": self.packets_received_total,
                "flow_packet_rate_per_sec": round(self.packets_sent_total / elapsed, 4),
                "flow_byte_rate_per_sec": round(self.bytes_sent_total / elapsed, 4),
                "peak_active_flows": self.peak_active_flows,
                "active_flows": self.active_flows,
                "elapsed_sec": round(elapsed, 4),
                "start_span_sec": None if start_span is None else round(start_span, 4),
                "sustainability_ratio": (
                    round((actual_rate or wall_start_rate) / self.requested_rate, 4)
                    if self.requested_rate > 0 else None),
                "note": (
                    "jobs_submitted/accepted are NOT actual_starts; "
                    "actual_starts require traffic evidence"
                ),
            }
