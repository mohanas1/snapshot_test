"""
Flow-start rate controller.

Paces *scheduled* flow starts independently of batch completion. Tracks
requested / scheduled / accepted / actual-start / completion / failure rates
separately so acceptance is never treated as connection establishment.
"""

from __future__ import annotations

import math
import threading
import time
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional


@dataclass
class RateControllerMetrics:
    requested_rate: float = 0.0
    burst: float = 0.0

    scheduled: int = 0
    accepted: int = 0
    actual_starts: int = 0
    completions: int = 0
    failures: int = 0

    backpressure_events: int = 0
    overload_events: int = 0
    schedule_wait_sec_sum: float = 0.0

    # Wall-clock samples for rate computation
    first_schedule_at: Optional[float] = None
    last_schedule_at: Optional[float] = None
    first_accept_at: Optional[float] = None
    last_accept_at: Optional[float] = None
    first_start_at: Optional[float] = None
    last_start_at: Optional[float] = None
    first_complete_at: Optional[float] = None
    last_complete_at: Optional[float] = None
    first_fail_at: Optional[float] = None
    last_fail_at: Optional[float] = None

    start_timestamps: List[float] = field(default_factory=list)
    max_start_samples: int = 10000

    bottleneck: str = ""
    bottleneck_detail: str = ""


class FlowStartRateController:
    """
    Token-bucket pacing of flow *starts* (not post-batch sleeps).

    - acquire_schedule_slot(): blocks until a start may be *scheduled*
    - record_accepted / record_actual_start / record_completion / record_failure
      are feedback channels; acceptance ≠ confirmed start
    """

    def __init__(
        self,
        target_rate: float,
        burst: Optional[float] = None,
        started_at: Optional[float] = None,
    ):
        self.target_rate = max(0.0, float(target_rate))
        if self.target_rate > 0:
            default_burst = max(1.0, float(self.target_rate))
            self.burst = float(burst) if burst is not None else default_burst
            self.burst = max(1.0, self.burst)
        else:
            self.burst = float("inf")
        self._tokens = float(self.burst) if self.target_rate > 0 else float("inf")
        self._last_refill = time.time()
        self._lock = threading.Lock()
        self._cond = threading.Condition(self._lock)
        self.started_at = started_at if started_at is not None else time.time()
        self.metrics = RateControllerMetrics(
            requested_rate=self.target_rate, burst=self.burst if self.target_rate > 0 else 0.0)

        # Overload: when actual start rate lags scheduled by a wide margin
        self._overload_ratio = 0.5  # actual < 50% of scheduled sustained
        self._min_samples_for_overload = 10

    @property
    def enabled(self) -> bool:
        return self.target_rate > 0

    def _refill_unlocked(self, now: float) -> None:
        if self.target_rate <= 0:
            self._tokens = float("inf")
            return
        elapsed = max(0.0, now - self._last_refill)
        self._tokens = min(self.burst, self._tokens + elapsed * self.target_rate)
        self._last_refill = now

    def acquire_schedule_slot(self, timeout_sec: Optional[float] = None) -> bool:
        """
        Wait until the next flow start may be scheduled.
        Returns False on timeout (caller should treat as backpressure/defer).
        When rate is 0 (unlimited), returns immediately.
        """
        if not self.enabled:
            with self._lock:
                self._mark_scheduled_unlocked(time.time())
            return True

        deadline = None if timeout_sec is None else (time.time() + max(0.0, float(timeout_sec)))
        wait_started = time.time()
        with self._cond:
            while True:
                now = time.time()
                self._refill_unlocked(now)
                if self._tokens >= 1.0:
                    self._tokens -= 1.0
                    self.metrics.schedule_wait_sec_sum += max(0.0, now - wait_started)
                    self._mark_scheduled_unlocked(now)
                    return True
                # Sleep until one token is expected
                need = 1.0 - self._tokens
                sleep_for = need / self.target_rate
                if deadline is not None:
                    remaining = deadline - now
                    if remaining <= 0:
                        self.metrics.backpressure_events += 1
                        return False
                    sleep_for = min(sleep_for, remaining)
                self._cond.wait(timeout=max(0.0005, sleep_for))

    def _mark_scheduled_unlocked(self, now: float) -> None:
        self.metrics.scheduled += 1
        if self.metrics.first_schedule_at is None:
            self.metrics.first_schedule_at = now
        self.metrics.last_schedule_at = now

    def record_accepted(self) -> None:
        now = time.time()
        with self._lock:
            self.metrics.accepted += 1
            if self.metrics.first_accept_at is None:
                self.metrics.first_accept_at = now
            self.metrics.last_accept_at = now

    def record_actual_start(self) -> None:
        """Confirmed flow start (connection/send actually began) — not mere accept."""
        now = time.time()
        with self._lock:
            self.metrics.actual_starts += 1
            if self.metrics.first_start_at is None:
                self.metrics.first_start_at = now
            self.metrics.last_start_at = now
            if len(self.metrics.start_timestamps) < self.metrics.max_start_samples:
                self.metrics.start_timestamps.append(now)
            self._maybe_detect_overload_unlocked()

    def record_completion(self) -> None:
        now = time.time()
        with self._lock:
            self.metrics.completions += 1
            if self.metrics.first_complete_at is None:
                self.metrics.first_complete_at = now
            self.metrics.last_complete_at = now

    def record_failure(self) -> None:
        now = time.time()
        with self._lock:
            self.metrics.failures += 1
            if self.metrics.first_fail_at is None:
                self.metrics.first_fail_at = now
            self.metrics.last_fail_at = now

    def record_backpressure(self, reason: str = "") -> None:
        with self._lock:
            self.metrics.backpressure_events += 1
            if reason and not self.metrics.bottleneck:
                self.metrics.bottleneck = "backpressure"
                self.metrics.bottleneck_detail = reason

    def _maybe_detect_overload_unlocked(self) -> None:
        if self.metrics.scheduled < self._min_samples_for_overload:
            return
        sched_rate = self._rate_between(
            self.metrics.scheduled,
            self.metrics.first_schedule_at,
            self.metrics.last_schedule_at,
        )
        start_rate = self._rate_between(
            self.metrics.actual_starts,
            self.metrics.first_start_at,
            self.metrics.last_start_at,
        )
        if sched_rate > 0 and start_rate < sched_rate * self._overload_ratio:
            self.metrics.overload_events += 1
            self.metrics.bottleneck = "execution_overload"
            self.metrics.bottleneck_detail = (
                "actual_start_rate %.3f/s is below 50%% of scheduled_rate %.3f/s"
                % (start_rate, sched_rate)
            )

    @staticmethod
    def _rate_between(count: int, t0: Optional[float], t1: Optional[float]) -> float:
        if count <= 0 or t0 is None or t1 is None:
            return 0.0
        elapsed = t1 - t0
        if count == 1:
            # Single event: undefined interval rate; use 0 for interval, caller may use wall
            return 0.0
        if elapsed <= 0:
            return float(count)  # simultaneous
        return (count - 1) / float(elapsed)

    def _wall_rate(self, count: int, t_first: Optional[float], now: float) -> float:
        if count <= 0 or t_first is None:
            return 0.0
        elapsed = max(1e-9, now - self.started_at)
        return count / elapsed

    def achieved_start_rate_from_timestamps(self) -> float:
        """Inter-arrival estimate from recorded actual-start timestamps."""
        with self._lock:
            ts = list(self.metrics.start_timestamps)
        if len(ts) < 2:
            return 0.0
        return (len(ts) - 1) / (ts[-1] - ts[0])

    def detect_bottleneck(self) -> Dict[str, str]:
        """
        Compare pipeline stages and name the tightest constraint.
        Does not invent rates — uses measured counters only.
        """
        snap = self.snapshot()
        req = snap["requested_flow_start_rate"]
        scheduled = snap["scheduled_flow_start_rate"]
        accepted = snap["accepted_job_rate"]
        actual = snap["actual_confirmed_flow_start_rate"]
        stages = [
            ("requested", req),
            ("scheduled", scheduled),
            ("accepted", accepted),
            ("actual_start", actual),
        ]
        # Find largest drop between consecutive stages
        bottleneck = "none"
        detail = "pipeline keeping up with request"
        if req <= 0:
            return {"bottleneck": "unlimited", "detail": "--rate is 0 (unlimited)"}

        drops = []
        for i in range(1, len(stages)):
            name_prev, prev = stages[i - 1]
            name_cur, cur = stages[i]
            if prev > 0:
                drops.append((prev - cur, name_prev, name_cur, prev, cur))
        if drops:
            drops.sort(reverse=True)
            delta, name_prev, name_cur, prev, cur = drops[0]
            if delta > max(0.05 * req, 0.5):  # meaningful gap
                bottleneck = "%s_to_%s" % (name_prev, name_cur)
                detail = (
                    "%s=%.3f/s dropped to %s=%.3f/s (Δ=%.3f/s); requested=%.3f/s"
                    % (name_prev, prev, name_cur, cur, delta, req)
                )
        if snap["backpressure_events"] > 0 and bottleneck == "none":
            bottleneck = "backpressure"
            detail = "backpressure_events=%s" % snap["backpressure_events"]
        if self.metrics.bottleneck:
            bottleneck = self.metrics.bottleneck
            detail = self.metrics.bottleneck_detail or detail
        return {"bottleneck": bottleneck, "detail": detail}

    def snapshot(self) -> Dict[str, Any]:
        now = time.time()
        with self._lock:
            m = self.metrics
            wall_elapsed = max(1e-9, now - self.started_at)
            scheduled_rate = self._wall_rate(m.scheduled, m.first_schedule_at, now)
            # Prefer inter-arrival for scheduled when multiple samples exist
            sched_ia = self._rate_between(m.scheduled, m.first_schedule_at, m.last_schedule_at)
            if m.scheduled >= 2 and sched_ia > 0:
                scheduled_rate = sched_ia
            accepted_rate = self._rate_between(m.accepted, m.first_accept_at, m.last_accept_at)
            if m.accepted >= 2 and accepted_rate <= 0:
                accepted_rate = self._wall_rate(m.accepted, m.first_accept_at, now)
            elif m.accepted < 2:
                accepted_rate = self._wall_rate(m.accepted, m.first_accept_at, now)

            actual_ia = self._rate_between(m.actual_starts, m.first_start_at, m.last_start_at)
            actual_rate = actual_ia if m.actual_starts >= 2 and actual_ia > 0 else self._wall_rate(
                m.actual_starts, m.first_start_at, now)

            complete_ia = self._rate_between(m.completions, m.first_complete_at, m.last_complete_at)
            complete_rate = complete_ia if m.completions >= 2 and complete_ia > 0 else self._wall_rate(
                m.completions, m.first_complete_at, now)

            fail_ia = self._rate_between(m.failures, m.first_fail_at, m.last_fail_at)
            fail_rate = fail_ia if m.failures >= 2 and fail_ia > 0 else self._wall_rate(
                m.failures, m.first_fail_at, now)

            return {
                "requested_flow_start_rate": m.requested_rate,
                "burst": m.burst if m.requested_rate > 0 else 0.0,
                "scheduled_count": m.scheduled,
                "accepted_count": m.accepted,
                "actual_start_count": m.actual_starts,
                "completion_count": m.completions,
                "failure_count": m.failures,
                "scheduled_flow_start_rate": round(scheduled_rate, 4),
                "accepted_job_rate": round(accepted_rate, 4),
                "actual_confirmed_flow_start_rate": round(actual_rate, 4),
                "completion_rate": round(complete_rate, 4),
                "failure_rate": round(fail_rate, 4),
                "backpressure_events": m.backpressure_events,
                "overload_events": m.overload_events,
                "avg_schedule_wait_sec": round(
                    m.schedule_wait_sec_sum / float(m.scheduled), 4) if m.scheduled else 0.0,
                "elapsed_sec": round(wall_elapsed, 4),
                "note": "accepted_job_rate is not actual_confirmed_flow_start_rate",
            }
