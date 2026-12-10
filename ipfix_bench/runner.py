"""
Sustained-rate benchmark runner.

Schedules real guest-to-guest flows for a wall-clock duration at a target
flow-start rate. Host metrics are sampled in parallel. Submissions are not
treated as successful flows.
"""

from __future__ import annotations

import itertools
import logging
import socket
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Dict, List, Optional, Sequence

from ipfix_controller.rate_controller import FlowStartRateController

from .executor import AgentFlowExecutor, FlowExecutor
from .flow_metrics import FlowMetricsAggregator
from .host_metrics import HostSampler
from .profiles import RunConfig

LOG = logging.getLogger("ipfix_bench.runner")


def _free_port() -> int:
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


class PortAllocator:
    """Allocate destination ports. local_unique finds free ports (same-host agents)."""

    def __init__(self, bases: Sequence[int], local_unique: bool = False):
        self.bases = list(bases) or [5201]
        self.local_unique = bool(local_unique)
        self._i = 0
        self._lock = threading.Lock()

    def next(self) -> int:
        with self._lock:
            if self.local_unique:
                return _free_port()
            base = self.bases[self._i % len(self.bases)]
            offset = (self._i // len(self.bases)) % 500
            self._i += 1
            port = int(base) + offset
            return port if port < 65000 else int(base)


def _pair_cycle(ips: Sequence[str]):
    """Round-robin distinct src/dst pairs (1:1 style)."""
    if len(ips) < 2:
        raise ValueError("need at least 2 agent IPs for guest-to-guest flows")
    n = len(ips)
    i = 0
    while True:
        src = ips[i % n]
        dst = ips[(i + 1) % n]
        if src == dst:
            dst = ips[(i + 2) % n]
        yield src, dst
        i += 1


def _proto_cycle(proto: str):
    if proto == "tcp":
        return itertools.cycle(["tcp"])
    if proto == "udp":
        return itertools.cycle(["udp"])
    return itertools.cycle(["tcp", "udp"])


class BenchmarkRunner:
    """Run one or many RunConfig cells against a FlowExecutor."""

    def __init__(
        self,
        executor: FlowExecutor,
        vm_ips: Sequence[str],
        sample_interval_sec: float = 1.0,
        local_unique_ports: bool = False,
    ):
        self.executor = executor
        self.vm_ips = list(vm_ips)
        self.sample_interval_sec = float(sample_interval_sec)
        self.local_unique_ports = bool(local_unique_ports)
        self.results: List[dict] = []

    def run_one(self, config: RunConfig) -> dict:
        """Execute a single profile × rate × wall-duration cell."""
        LOG.info(
            "starting run_id=%s profile=%s rate=%s wall=%ss",
            config.run_id, config.profile.profile_id,
            config.target_rate, config.run_duration_sec)

        host = HostSampler()
        flows = FlowMetricsAggregator(
            requested_rate=float(config.target_rate),
            started_at=time.time(),
        )
        stop = threading.Event()

        def _sample_loop():
            # Warmup sample for CPU delta
            host.sample()
            while not stop.wait(self.sample_interval_sec):
                host.sample()
            host.sample()

        sampler_thread = threading.Thread(
            target=_sample_loop, name="bench-host-sample", daemon=True)
        sampler_thread.start()

        rate_ctrl = FlowStartRateController(
            target_rate=config.target_rate,
            burst=config.rate_burst if config.rate_burst is not None else 1.0,
        )

        ports = list(config.ports) or [5201]
        port_alloc = PortAllocator(ports, local_unique=self.local_unique_ports)
        pairs = _pair_cycle(self.vm_ips)
        protos = _proto_cycle(config.profile.proto)
        flow_duration = config.resolved_flow_duration()
        payload = config.resolved_payload()
        payload_mode = config.profile.payload_mode
        concurrency = config.resolved_concurrency()
        global_slots = config.global_concurrency or concurrency
        slots = max(1, min(concurrency, global_slots))

        deadline = time.time() + float(config.run_duration_sec)
        raw_results: List[dict] = []
        results_lock = threading.Lock()
        in_flight = set()
        in_flight_lock = threading.Lock()
        scheduled = 0

        def _run_job(src: str, dst: str, proto: str, port: int) -> dict:
            flows.begin_active()
            flows.on_submit()
            try:
                result = self.executor.run_flow(
                    src_ip=src,
                    dst_ip=dst,
                    proto=proto,
                    port=port,
                    duration_sec=flow_duration,
                    payload_mode=payload_mode,
                    payload_min=payload,
                    payload_max=payload,
                )
                life = result.get("lifecycle") or {}
                if life.get("send_accepted") or life.get("listen_accepted"):
                    flows.on_accept()
                outcome = flows.record(result)
                if outcome.started:
                    rate_ctrl.record_actual_start()
                if outcome.completed:
                    rate_ctrl.record_completion()
                elif outcome.failed:
                    rate_ctrl.record_failure()
                return result
            except Exception as exc:
                fail = {
                    "src": src, "dst": dst, "proto": proto.upper(), "port": port,
                    "finished": False, "error": str(exc),
                    "lifecycle": {"flow_failed": True, "flow_started": False},
                }
                flows.record(fail)
                rate_ctrl.record_failure()
                return fail
            finally:
                flows.end_active()

        try:
            with ThreadPoolExecutor(max_workers=slots) as pool:
                futures = []
                while time.time() < deadline:
                    # Bound in-flight
                    while True:
                        with in_flight_lock:
                            n = len(in_flight)
                        if n < slots:
                            break
                        if time.time() >= deadline:
                            break
                        rate_ctrl.record_backpressure("concurrency")
                        time.sleep(0.005)
                    if time.time() >= deadline:
                        break

                    if not rate_ctrl.acquire_schedule_slot(timeout_sec=2.0):
                        rate_ctrl.record_backpressure("schedule_slot_timeout")
                        # Still within wall window — continue trying
                        if time.time() >= deadline:
                            break
                        continue

                    rate_ctrl.record_accepted()
                    src, dst = next(pairs)
                    proto = next(protos)
                    port = port_alloc.next()
                    scheduled += 1

                    fut = pool.submit(_run_job, src, dst, proto, port)
                    with in_flight_lock:
                        in_flight.add(fut)

                    def _done(f, _inflight=in_flight, _lock=in_flight_lock,
                              _raw=raw_results, _rlock=results_lock):
                        with _lock:
                            _inflight.discard(f)
                        try:
                            res = f.result()
                        except Exception as exc:
                            res = {
                                "finished": False, "error": str(exc),
                                "lifecycle": {"flow_failed": True},
                                "proto": "?",
                            }
                        with _rlock:
                            _raw.append(res)

                    fut.add_done_callback(_done)
                    futures.append(fut)

                # Drain
                for fut in as_completed(list(futures)):
                    pass
        finally:
            stop.set()
            sampler_thread.join(timeout=self.sample_interval_sec + 2.0)

        wall_end = time.time()
        flow_snap = flows.snapshot(wall_end=wall_end)
        host_snap = host.summarize()
        rate_snap = rate_ctrl.snapshot()
        backend_snap = None
        if isinstance(self.executor, AgentFlowExecutor):
            try:
                backend_snap = self.executor.metrics.snapshot()
            except Exception:
                backend_snap = None

        # Sustainability: actual start rate vs requested, with failure bound
        ratio = flow_snap.get("sustainability_ratio")
        fail_rate = (
            flow_snap["failed_flows"] / float(max(1, flow_snap["actual_starts"] + flow_snap["failed_flows"]))
        )
        sustainable = bool(
            ratio is not None
            and ratio >= 0.90
            and fail_rate <= 0.05
            and flow_snap["actual_starts"] > 0
        )

        report = {
            "run_id": config.run_id,
            "config": config.to_dict(),
            "flow_metrics": flow_snap,
            "host_metrics": host_snap,
            "rate_controller": rate_snap,
            "backend_metrics": backend_snap,
            "scheduled_attempts": scheduled,
            "raw_result_count": len(raw_results),
            "sustainable": sustainable,
            "sustainability": {
                "ratio_actual_over_requested": ratio,
                "failure_fraction": round(fail_rate, 4),
                "criteria": "actual_start_rate >= 90% of requested AND failure_fraction <= 5%",
            },
            "note": (
                "jobs_submitted is not a successful network flow; "
                "actual_starts require traffic evidence"
            ),
        }
        self.results.append(report)
        LOG.info(
            "finished run_id=%s actual_starts=%s actual_rate=%s sustainable=%s",
            config.run_id, flow_snap["actual_starts"],
            flow_snap["actual_starts_per_sec"], sustainable)
        return report

    def run_many(self, configs: Sequence[RunConfig]) -> List[dict]:
        out = []
        for cfg in configs:
            out.append(self.run_one(cfg))
        return out


def find_max_sustainable_rate(
    reports: Sequence[dict],
    profile_id: Optional[str] = None,
    wall_sec: Optional[float] = None,
) -> Dict[str, Optional[float]]:
    """
    From measured reports, pick the highest requested rate marked sustainable.
    Returns nulls when no measured sustainable cell exists (never invents a rate).
    """
    eligible = []
    for r in reports:
        cfg = r.get("config") or {}
        prof = (cfg.get("profile") or {}).get("profile_id")
        if profile_id is not None and prof != profile_id:
            continue
        if wall_sec is not None and abs(float(cfg.get("run_duration_sec", 0)) - wall_sec) > 0.5:
            continue
        if r.get("sustainable"):
            eligible.append(float(cfg.get("target_rate") or 0))
    if not eligible:
        return {
            "max_sustainable_rate": None,
            "note": "no measured cell met sustainability criteria",
        }
    return {
        "max_sustainable_rate": max(eligible),
        "note": "highest requested rate among measured sustainable cells",
    }
