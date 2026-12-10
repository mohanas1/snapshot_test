"""
Central distributed workload scheduler for IPFIX agent fleets.

Tracks agent availability and capacity, enforces global/per-VM concurrency,
destination port exclusivity, and mode-specific packing (fan_out, randomized_mesh)
without overly broad VM locks.
"""

from __future__ import annotations

import random
import threading
import time
from collections import defaultdict, deque
from dataclasses import dataclass, field
from typing import Any, Callable, Deque, Dict, Iterable, List, Optional, Sequence, Set, Tuple

# Job tuple: (src_session, dst_session, proto, port[, sport])
Job = Tuple[Any, ...]


def _job_ips(job: Job) -> Tuple[str, str]:
    return job[0]["ip"], job[1]["ip"]


def _job_proto_port(job: Job) -> Tuple[str, int]:
    return str(job[2]).lower(), int(job[3])


def dest_port_key(job: Job) -> Tuple[str, str, int]:
    """Narrow conflict key: one listener per (dst_ip, proto, port)."""
    _src, dst = _job_ips(job)
    proto, port = _job_proto_port(job)
    return (dst, proto, port)


@dataclass
class AgentState:
    ip: str
    available: bool = True
    max_inflight: int = 4
    inflight: int = 0
    queued_hint: int = 0  # last known agent-side queue depth
    completed: int = 0
    failed: int = 0
    started: int = 0
    last_error: str = ""
    last_health_at: float = 0.0

    @property
    def free_slots(self) -> int:
        if not self.available:
            return 0
        return max(0, self.max_inflight - self.inflight)

    def throughput(self, elapsed_sec: float) -> float:
        if elapsed_sec <= 0:
            return 0.0
        return self.completed / float(elapsed_sec)


@dataclass
class DistributedSchedulerMetrics:
    jobs_scheduled: int = 0
    jobs_accepted: int = 0
    actual_starts: int = 0
    completions: int = 0
    failures: int = 0
    deferred_jobs: int = 0
    port_conflict_deferrals: int = 0
    capacity_deferrals: int = 0
    unavailable_deferrals: int = 0
    backpressure_waits: int = 0
    queue_depth_peak: int = 0
    queue_depth_sum: int = 0
    queue_depth_samples: int = 0
    pack_seconds: float = 0.0
    _lock: threading.Lock = field(default_factory=threading.Lock, repr=False)

    def snapshot(self, agents: Dict[str, AgentState], started_at: float) -> Dict[str, Any]:
        with self._lock:
            elapsed = max(1e-6, time.time() - started_at)
            per_agent = {
                ip: {
                    "available": a.available,
                    "inflight": a.inflight,
                    "max_inflight": a.max_inflight,
                    "completed": a.completed,
                    "failed": a.failed,
                    "started": a.started,
                    "throughput_per_sec": round(a.throughput(elapsed), 4),
                }
                for ip, a in agents.items()
            }
            avg_q = (
                self.queue_depth_sum / float(self.queue_depth_samples)
                if self.queue_depth_samples else 0.0
            )
            return {
                "jobs_scheduled": self.jobs_scheduled,
                "jobs_accepted": self.jobs_accepted,
                "actual_starts": self.actual_starts,
                "completions": self.completions,
                "failures": self.failures,
                "deferred_jobs": self.deferred_jobs,
                "port_conflict_deferrals": self.port_conflict_deferrals,
                "capacity_deferrals": self.capacity_deferrals,
                "unavailable_deferrals": self.unavailable_deferrals,
                "backpressure_waits": self.backpressure_waits,
                "queue_depth": {
                    "peak": self.queue_depth_peak,
                    "avg": round(avg_q, 3),
                    "samples": self.queue_depth_samples,
                },
                "pack_seconds": round(self.pack_seconds, 4),
                "per_agent_throughput": per_agent,
                "note": "jobs_scheduled/accepted are not actual_starts",
            }


class DistributedScheduler:
    """
    Central scheduler for hundreds of guest agents.

    - Availability + per-agent capacity
    - Global concurrency cap
    - Destination port conflict leases (narrow, not whole-VM locks)
    - Mode-aware batch packing (fan_out, randomized_mesh)
    - Bounded pending queue + backpressure on admit
    """

    def __init__(
        self,
        global_concurrency: int = 50,
        default_per_vm_concurrency: int = 4,
        max_pending: int = 10000,
        admit_timeout_sec: float = 30.0,
    ):
        self.global_concurrency = max(1, int(global_concurrency))
        self.default_per_vm_concurrency = max(1, int(default_per_vm_concurrency))
        self.max_pending = max(1, int(max_pending))
        self.admit_timeout_sec = float(admit_timeout_sec)

        self._agents: Dict[str, AgentState] = {}
        self._lock = threading.RLock()
        self._cond = threading.Condition(self._lock)
        self._global_inflight = 0
        self._port_leases: Set[Tuple[str, str, int]] = set()
        self._pending: Deque[Job] = deque()
        self.metrics = DistributedSchedulerMetrics()
        self.started_at = time.time()

    # ----- inventory -----

    def register_agent(self, ip: str, max_inflight: Optional[int] = None,
                       available: bool = True) -> None:
        with self._lock:
            cap = self.default_per_vm_concurrency if max_inflight is None else max(1, int(max_inflight))
            existing = self._agents.get(ip)
            if existing:
                existing.max_inflight = cap
                existing.available = available
            else:
                self._agents[ip] = AgentState(ip=ip, available=available, max_inflight=cap)

    def register_agents(self, ips: Iterable[str], max_inflight: Optional[int] = None) -> None:
        for ip in ips:
            self.register_agent(ip, max_inflight=max_inflight)

    def set_available(self, ip: str, available: bool, error: str = "") -> None:
        with self._lock:
            agent = self._agents.get(ip)
            if agent is None:
                self.register_agent(ip, available=available)
                agent = self._agents[ip]
            agent.available = bool(available)
            agent.last_error = error
            agent.last_health_at = time.time()
            self._cond.notify_all()

    def update_queue_hint(self, ip: str, queue_depth: int) -> None:
        with self._lock:
            agent = self._agents.get(ip)
            if agent is not None:
                agent.queued_hint = max(0, int(queue_depth))

    def sync_from_agent_pool(self, agent_pool, ips: Sequence[str]) -> Tuple[int, int]:
        """Refresh availability via AgentPool.health_check; return (total, healthy)."""
        healthy = 0
        for ip in ips:
            self.register_agent(ip)
            try:
                ok = agent_pool.health_check(ip)
            except Exception as exc:
                self.set_available(ip, False, error=str(exc))
                continue
            self.set_available(ip, ok, error="" if ok else "unhealthy")
            if ok:
                healthy += 1
                try:
                    m = agent_pool.get_metrics(ip)
                    if "queue_depth" in m:
                        self.update_queue_hint(ip, int(m["queue_depth"]))
                    # Prefer agent-reported worker budget when present
                    if "max_workers" in m and m["max_workers"]:
                        with self._lock:
                            self._agents[ip].max_inflight = max(
                                1, int(m["max_workers"]))
                except Exception:
                    pass
        return len(list(ips)), healthy

    # ----- packing (static waves) -----

    def build_waves(
        self,
        mode: str,
        jobs: Sequence[Job],
        width: int,
        shuffle: bool = True,
    ) -> List[List[Job]]:
        """
        Pack jobs into waves respecting mode semantics + availability/capacity/ports.

        randomized_mesh: shuffle for diversity, then capacity/port-aware pack.
        fan_out: interleave pairs, unique src→dst per wave, capacity/port-aware.
        Other modes: capacity/port-aware pack (generic).
        """
        t0 = time.time()
        width = max(1, int(width))
        pending = list(jobs)

        if mode == "randomized_mesh" and shuffle:
            random.shuffle(pending)
        elif mode == "fan_out":
            pending = self._interleave(pending, keyfn=lambda j: (_job_ips(j)[0], _job_ips(j)[1]))

        waves: List[List[Job]] = []
        while pending:
            wave, deferred = self._pack_one_wave(pending, width, mode=mode)
            if not wave:
                # Never force-schedule unavailable agents. For port/capacity
                # contention, emit one job so packing makes progress.
                still: List[Job] = []
                forced = None
                with self._lock:
                    for job in deferred:
                        src, dst = _job_ips(job)
                        unavailable = False
                        for ip in (src, dst):
                            agent = self._agents.get(ip)
                            if agent is not None and not agent.available:
                                unavailable = True
                                break
                        if unavailable:
                            continue
                        if forced is None:
                            forced = job
                        else:
                            still.append(job)
                if forced is None:
                    break
                wave = [forced]
                deferred = still
                self.metrics.deferred_jobs = max(0, self.metrics.deferred_jobs - 1)
            if wave:
                waves.append(wave)
            pending = deferred
        with self.metrics._lock:
            self.metrics.pack_seconds += time.time() - t0
            self.metrics.jobs_scheduled += len(jobs)
        return waves

    def _interleave(self, jobs: List[Job], keyfn: Callable[[Job], Any]) -> List[Job]:
        buckets: Dict[Any, Deque[Job]] = {}
        order: List[Any] = []
        for job in jobs:
            key = keyfn(job)
            if key not in buckets:
                buckets[key] = deque()
                order.append(key)
            buckets[key].append(job)
        mixed: List[Job] = []
        while True:
            progressed = False
            for key in order:
                if buckets[key]:
                    mixed.append(buckets[key].popleft())
                    progressed = True
            if not progressed:
                break
        return mixed

    def _pack_one_wave(
        self, jobs: Sequence[Job], width: int, mode: str
    ) -> Tuple[List[Job], List[Job]]:
        wave: List[Job] = []
        deferred: List[Job] = []
        used_ports: Set[Tuple[str, str, int]] = set()
        vm_load: Dict[str, int] = defaultdict(int)
        fan_pairs: Set[Tuple[str, str]] = set()

        with self._lock:
            for job in jobs:
                if len(wave) >= width:
                    deferred.append(job)
                    self.metrics.deferred_jobs += 1
                    continue
                reason = self._wave_reject_reason(
                    job, mode, used_ports, vm_load, fan_pairs, width_remaining=width - len(wave))
                if reason:
                    deferred.append(job)
                    self.metrics.deferred_jobs += 1
                    if reason == "port":
                        self.metrics.port_conflict_deferrals += 1
                    elif reason == "capacity":
                        self.metrics.capacity_deferrals += 1
                    elif reason == "unavailable":
                        self.metrics.unavailable_deferrals += 1
                    continue
                src, dst = _job_ips(job)
                port_key = dest_port_key(job)
                used_ports.add(port_key)
                vm_load[src] += 1
                vm_load[dst] += 1
                if mode == "fan_out":
                    fan_pairs.add((src, dst))
                wave.append(job)
        return wave, deferred

    def _wave_reject_reason(
        self,
        job: Job,
        mode: str,
        used_ports: Set[Tuple[str, str, int]],
        vm_load: Dict[str, int],
        fan_pairs: Set[Tuple[str, str]],
        width_remaining: int,
    ) -> Optional[str]:
        src, dst = _job_ips(job)
        port_key = dest_port_key(job)

        # Availability
        for ip in (src, dst):
            agent = self._agents.get(ip)
            if agent is not None and not agent.available:
                return "unavailable"

        # Narrow dest-port conflict within the wave
        if port_key in used_ports:
            return "port"

        # fan_out: one flow per (src,dst) in a wave
        if mode == "fan_out" and (src, dst) in fan_pairs:
            return "fan_pair"

        # Per-VM capacity (static pack uses max_inflight as budget)
        for ip in (src,) if src == dst else (src, dst):
            agent = self._agents.get(ip)
            cap = agent.max_inflight if agent else self.default_per_vm_concurrency
            if vm_load[ip] >= cap:
                return "capacity"

        # Soft global width already handled by caller; nothing else
        return None

    # ----- runtime leases (backpressure) -----

    def try_admit(self, job: Job) -> bool:
        """Non-blocking admit. Returns False if deferred by capacity/port/availability."""
        with self._cond:
            return self._admit_unlocked(job)

    def admit(self, job: Job, timeout_sec: Optional[float] = None) -> bool:
        """
        Block until the job can run or timeout.
        On timeout, counts as deferred (backpressure).
        """
        timeout = self.admit_timeout_sec if timeout_sec is None else float(timeout_sec)
        deadline = time.time() + max(0.0, timeout)
        with self._cond:
            while True:
                if self._admit_unlocked(job):
                    return True
                remaining = deadline - time.time()
                if remaining <= 0:
                    self.metrics.deferred_jobs += 1
                    self.metrics.backpressure_waits += 1
                    return False
                self.metrics.backpressure_waits += 1
                self._cond.wait(timeout=min(0.05, remaining))

    def _admit_unlocked(self, job: Job) -> bool:
        src, dst = _job_ips(job)
        port_key = dest_port_key(job)

        for ip in (src, dst):
            agent = self._agents.get(ip)
            if agent is None:
                # Unknown agent: register with default capacity (SSH/lab)
                self.register_agent(ip)
                agent = self._agents[ip]
            if not agent.available:
                self.metrics.unavailable_deferrals += 1
                return False
            if agent.free_slots <= 0:
                self.metrics.capacity_deferrals += 1
                return False

        if self._global_inflight >= self.global_concurrency:
            self.metrics.capacity_deferrals += 1
            return False

        if port_key in self._port_leases:
            self.metrics.port_conflict_deferrals += 1
            return False

        # Reserve
        self._port_leases.add(port_key)
        self._global_inflight += 1
        for ip in (src,) if src == dst else (src, dst):
            self._agents[ip].inflight += 1
        self.metrics.jobs_accepted += 1
        self._sample_queue_unlocked()
        return True

    def release(self, job: Job) -> None:
        """Free capacity and dest-port lease only (metrics via note_start/note_completion)."""
        src, dst = _job_ips(job)
        port_key = dest_port_key(job)
        with self._cond:
            self._port_leases.discard(port_key)
            self._global_inflight = max(0, self._global_inflight - 1)
            for ip in (src,) if src == dst else (src, dst):
                agent = self._agents.get(ip)
                if agent is not None:
                    agent.inflight = max(0, agent.inflight - 1)
            self._sample_queue_unlocked()
            self._cond.notify_all()

    def note_start(self, job: Job) -> None:
        """Record actual flow start without releasing the lease."""
        src, dst = _job_ips(job)
        with self._lock:
            self.metrics.actual_starts += 1
            for ip in (src,) if src == dst else (src, dst):
                agent = self._agents.get(ip)
                if agent is not None:
                    agent.started += 1

    def note_completion(self, job: Job, ok: bool) -> None:
        src, dst = _job_ips(job)
        with self._lock:
            if ok:
                self.metrics.completions += 1
            else:
                self.metrics.failures += 1
            for ip in (src,) if src == dst else (src, dst):
                agent = self._agents.get(ip)
                if agent is not None:
                    if ok:
                        agent.completed += 1
                    else:
                        agent.failed += 1

    def enqueue_pending(self, jobs: Iterable[Job]) -> int:
        """Push jobs into the bounded pending queue; return how many accepted."""
        accepted = 0
        with self._lock:
            for job in jobs:
                if len(self._pending) >= self.max_pending:
                    self.metrics.deferred_jobs += 1
                    break
                self._pending.append(job)
                accepted += 1
            self._sample_queue_unlocked()
        return accepted

    def pending_depth(self) -> int:
        with self._lock:
            return len(self._pending)

    def _sample_queue_unlocked(self) -> None:
        depth = len(self._pending) + self._global_inflight
        self.metrics.queue_depth_peak = max(self.metrics.queue_depth_peak, depth)
        self.metrics.queue_depth_sum += depth
        self.metrics.queue_depth_samples += 1

    def snapshot(self) -> Dict[str, Any]:
        with self._lock:
            agents = dict(self._agents)
            snap = self.metrics.snapshot(agents, self.started_at)
            snap["global_inflight"] = self._global_inflight
            snap["global_concurrency"] = self.global_concurrency
            snap["pending_depth"] = len(self._pending)
            snap["port_leases"] = len(self._port_leases)
            snap["agents_available"] = sum(1 for a in agents.values() if a.available)
            snap["agents_total"] = len(agents)
            return snap


class FlowLease:
    """Context manager: admit → run → release. Avoids holding broad VM locks."""

    def __init__(self, scheduler: DistributedScheduler, job: Job,
                 timeout_sec: Optional[float] = None):
        self.scheduler = scheduler
        self.job = job
        self.timeout_sec = timeout_sec
        self.admitted = False
        self.started = False
        self.completed = False
        self.failed = False

    def __enter__(self) -> "FlowLease":
        self.admitted = self.scheduler.admit(self.job, timeout_sec=self.timeout_sec)
        if not self.admitted:
            raise RuntimeError("scheduler backpressure: could not admit job")
        return self

    def mark_started(self) -> None:
        if not self.started:
            self.started = True
            self.scheduler.note_start(self.job)

    def mark_finished(self, ok: bool) -> None:
        self.completed = bool(ok)
        self.failed = not ok
        self.scheduler.note_completion(self.job, ok)

    def __exit__(self, exc_type, exc, tb) -> None:
        if self.admitted:
            if exc_type is not None and not self.failed and not self.completed:
                self.scheduler.note_completion(self.job, False)
                self.failed = True
            self.scheduler.release(self.job)
        return False
