"""Benchmark profiles A (starts), B (concurrency), C (volume)."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from typing import Dict, List, Optional, Sequence


DEFAULT_TARGET_RATES = (5, 10, 20, 50, 100)
DEFAULT_RUN_DURATIONS_SEC = (10 * 60, 30 * 60, 60 * 60)  # 10 / 30 / 60 minutes


@dataclass(frozen=True)
class BenchProfile:
    """One named workload shape."""

    profile_id: str
    name: str
    description: str
    # A: flow starts; B: concurrent capacity; C: traffic volume
    kind: str
    duration_sec: int = 0
    proto: str = "both"  # tcp | udp | both
    concurrency: Optional[int] = None
    payload_mode: str = "fixed"
    payload_bytes: int = 64
    # Profile C optional targets (None = measure only, do not fabricate)
    target_packet_rate: Optional[float] = None
    target_byte_rate: Optional[float] = None

    def to_dict(self) -> dict:
        return asdict(self)


PROFILE_A = [
    BenchProfile(
        profile_id="A_tcp",
        name="Flow starts TCP",
        description="Duration-0 TCP flow starts at target rate",
        kind="starts",
        duration_sec=0,
        proto="tcp",
    ),
    BenchProfile(
        profile_id="A_udp",
        name="Flow starts UDP",
        description="Duration-0 UDP flow starts at target rate",
        kind="starts",
        duration_sec=0,
        proto="udp",
    ),
    BenchProfile(
        profile_id="A_mixed",
        name="Flow starts mixed TCP/UDP",
        description="Duration-0 alternating TCP and UDP starts at target rate",
        kind="starts",
        duration_sec=0,
        proto="both",
    ),
]

PROFILE_B = [
    BenchProfile(
        profile_id="B_concurrent",
        name="Concurrent flows",
        description="Configurable duration + concurrency; measure active-flow capacity",
        kind="concurrent",
        duration_sec=5,
        proto="both",
        concurrency=32,
    ),
]

PROFILE_C = [
    BenchProfile(
        profile_id="C_volume",
        name="Traffic volume",
        description="Configurable payload; measure packet and byte rates from real traffic",
        kind="volume",
        duration_sec=1,
        proto="both",
        payload_mode="fixed",
        payload_bytes=1024,
    ),
]


@dataclass
class RunConfig:
    """One concrete benchmark cell: profile × rate × wall duration."""

    run_id: str
    profile: BenchProfile
    target_rate: float
    run_duration_sec: float
    # Profile B overrides
    concurrency: Optional[int] = None
    flow_duration_sec: Optional[int] = None
    # Profile C overrides
    payload_bytes: Optional[int] = None
    ports: Sequence[int] = field(default_factory=lambda: (5201, 5202, 8080, 8443, 9000))
    pattern: str = "1:1"
    thread_count: int = 64
    global_concurrency: Optional[int] = None
    per_vm_concurrency: int = 4
    rate_burst: Optional[float] = None

    def resolved_concurrency(self) -> int:
        if self.concurrency is not None:
            return int(self.concurrency)
        if self.profile.concurrency is not None:
            return int(self.profile.concurrency)
        return max(1, int(self.thread_count))

    def resolved_flow_duration(self) -> int:
        if self.flow_duration_sec is not None:
            return int(self.flow_duration_sec)
        return int(self.profile.duration_sec)

    def resolved_payload(self) -> int:
        if self.payload_bytes is not None:
            return int(self.payload_bytes)
        return int(self.profile.payload_bytes)

    def to_dict(self) -> dict:
        d = {
            "run_id": self.run_id,
            "profile": self.profile.to_dict(),
            "target_rate": self.target_rate,
            "run_duration_sec": self.run_duration_sec,
            "concurrency": self.resolved_concurrency(),
            "flow_duration_sec": self.resolved_flow_duration(),
            "payload_bytes": self.resolved_payload(),
            "ports": list(self.ports),
            "pattern": self.pattern,
            "thread_count": self.thread_count,
            "global_concurrency": self.global_concurrency,
            "per_vm_concurrency": self.per_vm_concurrency,
            "rate_burst": self.rate_burst,
        }
        return d


def build_run_matrix(
    profiles: Optional[Sequence[BenchProfile]] = None,
    target_rates: Sequence[float] = DEFAULT_TARGET_RATES,
    run_durations_sec: Sequence[float] = DEFAULT_RUN_DURATIONS_SEC,
    concurrency: Optional[int] = None,
    flow_duration_sec: Optional[int] = None,
    payload_bytes: Optional[int] = None,
    thread_count: int = 64,
    per_vm_concurrency: int = 4,
) -> List[RunConfig]:
    """Expand profiles × rates × wall durations into runnable configs."""
    if profiles is None:
        profiles = list(PROFILE_A) + list(PROFILE_B) + list(PROFILE_C)
    configs: List[RunConfig] = []
    for profile in profiles:
        for rate in target_rates:
            for wall in run_durations_sec:
                run_id = "%s_rate%s_wall%ss" % (
                    profile.profile_id, int(rate) if float(rate).is_integer() else rate, int(wall))
                configs.append(RunConfig(
                    run_id=run_id,
                    profile=profile,
                    target_rate=float(rate),
                    run_duration_sec=float(wall),
                    concurrency=concurrency,
                    flow_duration_sec=flow_duration_sec,
                    payload_bytes=payload_bytes,
                    thread_count=thread_count,
                    per_vm_concurrency=per_vm_concurrency,
                ))
    return configs


def smoke_matrix(wall_sec: float = 3.0) -> List[RunConfig]:
    """Tiny matrix for CI / dry validation (still measures real local traffic)."""
    # Keep each profile's own flow duration (A=0, B/C as defined).
    profiles = [
        PROFILE_A[0],  # A_tcp duration 0
        PROFILE_A[1],  # A_udp duration 0
        PROFILE_B[0],
        PROFILE_C[0],
    ]
    return build_run_matrix(
        profiles=profiles,
        target_rates=(5,),
        run_durations_sec=(wall_sec,),
        concurrency=4,
        flow_duration_sec=None,
        payload_bytes=64,
        thread_count=8,
        per_vm_concurrency=2,
    )
