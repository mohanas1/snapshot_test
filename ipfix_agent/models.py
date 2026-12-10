"""Job models and state machine for the IPFIX guest agent."""

from __future__ import annotations

import enum
import threading
import time
import uuid
from dataclasses import asdict, dataclass, field
from typing import Any, Dict, Optional


class JobState(str, enum.Enum):
    CREATED = "CREATED"
    ACCEPTED = "ACCEPTED"
    RUNNING = "RUNNING"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    CANCELLED = "CANCELLED"
    TIMED_OUT = "TIMED_OUT"

    @property
    def terminal(self) -> bool:
        return self in {
            JobState.COMPLETED,
            JobState.FAILED,
            JobState.CANCELLED,
            JobState.TIMED_OUT,
        }


TERMINAL_STATES = {s for s in JobState if s.terminal}


@dataclass
class JobSpec:
    """Validated traffic job parameters (listen or send)."""

    job_id: str
    role: str  # listen | send
    proto: str  # tcp | udp
    port: int
    duration_sec: int = 0
    payload_mode: str = "fixed"
    payload_min: int = 64
    payload_max: int = 64
    peer_ip: Optional[str] = None  # required for send
    bind_ip: str = "0.0.0.0"
    sport: int = 0
    timeout_sec: float = 120.0

    def fingerprint(self) -> Dict[str, Any]:
        """Canonical fields used for idempotency comparison."""
        return {
            "job_id": self.job_id,
            "role": self.role,
            "proto": self.proto,
            "port": self.port,
            "duration_sec": self.duration_sec,
            "payload_mode": self.payload_mode,
            "payload_min": self.payload_min,
            "payload_max": self.payload_max,
            "peer_ip": self.peer_ip,
            "bind_ip": self.bind_ip,
            "sport": self.sport,
            "timeout_sec": float(self.timeout_sec),
        }


@dataclass
class JobResult:
    bytes_sent: int = 0
    bytes_received: int = 0
    packets_sent: int = 0
    packets_received: int = 0
    src_port: Optional[int] = None
    # UDP send success is local only — never claim delivery.
    udp_delivery_confirmed: bool = False
    note: str = ""

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


@dataclass
class Job:
    spec: JobSpec
    state: JobState = JobState.CREATED
    error: str = ""
    result: JobResult = field(default_factory=JobResult)
    created_at: float = field(default_factory=time.time)
    updated_at: float = field(default_factory=time.time)
    started_at: Optional[float] = None
    finished_at: Optional[float] = None
    last_heartbeat_at: Optional[float] = None
    cancel_requested: bool = False
    _lock: threading.RLock = field(default_factory=threading.RLock, repr=False)

    def touch(self) -> None:
        self.updated_at = time.time()

    def heartbeat(self) -> None:
        now = time.time()
        self.last_heartbeat_at = now
        self.updated_at = now

    def set_state(self, state: JobState, error: str = "") -> None:
        with self._lock:
            if self.state.terminal:
                return
            self.state = state
            if error:
                self.error = error
            self.touch()
            if state == JobState.RUNNING and self.started_at is None:
                self.started_at = time.time()
            if state.terminal:
                self.finished_at = time.time()

    def to_dict(self) -> Dict[str, Any]:
        with self._lock:
            return {
                "job_id": self.spec.job_id,
                "state": self.state.value,
                "role": self.spec.role,
                "proto": self.spec.proto,
                "port": self.spec.port,
                "peer_ip": self.spec.peer_ip,
                "bind_ip": self.spec.bind_ip,
                "sport": self.spec.sport,
                "duration_sec": self.spec.duration_sec,
                "payload_mode": self.spec.payload_mode,
                "payload_min": self.spec.payload_min,
                "payload_max": self.spec.payload_max,
                "timeout_sec": self.spec.timeout_sec,
                "error": self.error,
                "result": self.result.to_dict(),
                "created_at": self.created_at,
                "updated_at": self.updated_at,
                "started_at": self.started_at,
                "finished_at": self.finished_at,
                "last_heartbeat_at": self.last_heartbeat_at,
                "cancel_requested": self.cancel_requested,
            }


def new_job_id() -> str:
    return str(uuid.uuid4())
