"""Controller metrics for SSH vs agent execution backends."""

from __future__ import annotations

import threading
import time
from dataclasses import dataclass, field
from typing import Dict, Optional


@dataclass
class BackendMetrics:
    """
    Distinguishes submission vs actual flow starts.

    - jobs_submitted: POST accepted by transport (not a flow start)
    - jobs_accepted: agent ACCEPTED (or SSH exec started for legacy)
    - flows_started: traffic actually began (send RUNNING / client process up)
    - flows_completed / flows_failed: terminal accounting
    """

    backend: str = "ssh"
    started_at: float = field(default_factory=time.time)
    _lock: threading.Lock = field(default_factory=threading.Lock, repr=False)

    agents_total: int = 0
    agents_healthy: int = 0
    agents_unhealthy: int = 0

    jobs_submitted: int = 0
    jobs_accepted: int = 0
    flows_started: int = 0
    flows_completed: int = 0
    flows_failed: int = 0

    submit_latency_sum: float = 0.0
    submit_latency_count: int = 0
    response_latency_sum: float = 0.0
    response_latency_count: int = 0

    queue_depth_samples: int = 0
    queue_depth_sum: int = 0
    last_queue_depth: int = 0

    def record_submit(self, latency_sec: float, accepted: bool = True) -> None:
        with self._lock:
            self.jobs_submitted += 1
            self.submit_latency_sum += float(latency_sec)
            self.submit_latency_count += 1
            if accepted:
                self.jobs_accepted += 1

    def record_response(self, latency_sec: float) -> None:
        with self._lock:
            self.response_latency_sum += float(latency_sec)
            self.response_latency_count += 1

    def record_flow_started(self) -> None:
        with self._lock:
            self.flows_started += 1

    def record_flow_completed(self) -> None:
        with self._lock:
            self.flows_completed += 1

    def record_flow_failed(self) -> None:
        with self._lock:
            self.flows_failed += 1

    def set_agent_availability(self, total: int, healthy: int) -> None:
        with self._lock:
            self.agents_total = int(total)
            self.agents_healthy = int(healthy)
            self.agents_unhealthy = max(0, int(total) - int(healthy))

    def record_queue_depth(self, depth: int) -> None:
        with self._lock:
            self.last_queue_depth = int(depth)
            self.queue_depth_sum += int(depth)
            self.queue_depth_samples += 1

    def _avg(self, total: float, count: int) -> float:
        if count <= 0:
            return 0.0
        return total / float(count)

    def snapshot(self) -> Dict:
        with self._lock:
            elapsed = max(1e-6, time.time() - self.started_at)
            return {
                "backend": self.backend,
                "elapsed_sec": round(elapsed, 4),
                "agent_availability": {
                    "total": self.agents_total,
                    "healthy": self.agents_healthy,
                    "unhealthy": self.agents_unhealthy,
                    "ratio": round(
                        (self.agents_healthy / float(self.agents_total))
                        if self.agents_total else 0.0, 4),
                },
                "jobs_submitted": self.jobs_submitted,
                "jobs_accepted": self.jobs_accepted,
                "flows_started": self.flows_started,
                "flows_completed": self.flows_completed,
                "flows_failed": self.flows_failed,
                "avg_job_submission_latency_sec": round(
                    self._avg(self.submit_latency_sum, self.submit_latency_count), 4),
                "avg_agent_response_latency_sec": round(
                    self._avg(self.response_latency_sum, self.response_latency_count), 4),
                "actual_flow_start_rate_per_sec": round(self.flows_started / elapsed, 4),
                "completion_rate_per_sec": round(self.flows_completed / elapsed, 4),
                "queue_depth": {
                    "last": self.last_queue_depth,
                    "avg": round(
                        self._avg(float(self.queue_depth_sum), self.queue_depth_samples), 4)
                    if self.queue_depth_samples else 0.0,
                },
                # Explicit: submissions are not flow starts
                "note": "jobs_submitted is not flows_started",
            }
