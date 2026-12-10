"""Health and resource utilization helpers."""

from __future__ import annotations

import os
import time
from typing import Any, Dict, Optional


def _read_proc_self_status() -> Dict[str, Any]:
    out: Dict[str, Any] = {}
    try:
        with open("/proc/self/status", "r", encoding="utf-8") as fh:
            for line in fh:
                if line.startswith("VmRSS:"):
                    parts = line.split()
                    out["vm_rss_kb"] = int(parts[1])
                elif line.startswith("Threads:"):
                    out["threads"] = int(line.split()[1])
                elif line.startswith("FDSize:"):
                    out["fd_size"] = int(line.split()[1])
    except OSError:
        pass
    return out


def _loadavg() -> Optional[list]:
    try:
        return list(os.getloadavg())
    except (AttributeError, OSError):
        return None


def collect_health(
    *,
    version: str,
    started_at: float,
    active_workers: int,
    queue_depth: int,
    max_workers: int,
    max_queue_size: int,
    jobs_known: int,
    last_heartbeat_at: Optional[float],
) -> Dict[str, Any]:
    now = time.time()
    status = _read_proc_self_status()
    return {
        "status": "ok",
        "version": version,
        "uptime_sec": round(now - started_at, 3),
        "pid": os.getpid(),
        "active_workers": active_workers,
        "queue_depth": queue_depth,
        "max_workers": max_workers,
        "max_queue_size": max_queue_size,
        "jobs_known": jobs_known,
        "agent_heartbeat_at": last_heartbeat_at,
        "loadavg": _loadavg(),
        "resources": status,
        "ts": now,
    }
