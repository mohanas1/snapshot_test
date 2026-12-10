"""
Host resource sampling via /proc (stdlib only).

Missing sources yield null fields — never fabricated.
"""

from __future__ import annotations

import os
import time
from dataclasses import asdict, dataclass, field
from typing import Dict, List, Optional, Tuple


@dataclass
class HostSample:
    ts: float
    cpu_pct: Optional[float] = None
    mem_rss_bytes: Optional[int] = None
    mem_available_bytes: Optional[int] = None
    net_rx_packets: Optional[int] = None
    net_tx_packets: Optional[int] = None
    net_rx_bytes: Optional[int] = None
    net_tx_bytes: Optional[int] = None
    conntrack_count: Optional[int] = None
    conntrack_max: Optional[int] = None
    notes: List[str] = field(default_factory=list)

    def to_dict(self) -> dict:
        return asdict(self)


def _read_proc_stat() -> Optional[Tuple[int, int]]:
    """Return (idle+iowait, total) jiffies or None."""
    try:
        with open("/proc/stat", "r", encoding="utf-8") as fh:
            line = fh.readline()
        if not line.startswith("cpu "):
            return None
        parts = [int(x) for x in line.split()[1:]]
        if len(parts) < 4:
            return None
        idle = parts[3] + (parts[4] if len(parts) > 4 else 0)
        total = sum(parts)
        return idle, total
    except (OSError, ValueError):
        return None


def _read_meminfo() -> Tuple[Optional[int], Optional[int]]:
    avail = None
    total = None
    try:
        with open("/proc/meminfo", "r", encoding="utf-8") as fh:
            for line in fh:
                if line.startswith("MemAvailable:"):
                    avail = int(line.split()[1]) * 1024
                elif line.startswith("MemTotal:"):
                    total = int(line.split()[1]) * 1024
        return avail, total
    except (OSError, ValueError):
        return None, None


def _read_self_rss() -> Optional[int]:
    try:
        with open("/proc/self/status", "r", encoding="utf-8") as fh:
            for line in fh:
                if line.startswith("VmRSS:"):
                    return int(line.split()[1]) * 1024
    except (OSError, ValueError):
        return None
    return None


def _read_netdev() -> Optional[Tuple[int, int, int, int]]:
    """Sum all non-loopback interfaces: rx_bytes, rx_packets, tx_bytes, tx_packets."""
    path = "/proc/net/dev"
    if not os.path.exists(path):
        return None
    try:
        rx_b = rx_p = tx_b = tx_p = 0
        with open(path, "r", encoding="utf-8") as fh:
            lines = fh.readlines()[2:]
        for line in lines:
            if ":" not in line:
                continue
            name, rest = line.split(":", 1)
            iface = name.strip()
            if iface == "lo":
                continue
            cols = rest.split()
            if len(cols) < 16:
                continue
            rx_b += int(cols[0])
            rx_p += int(cols[1])
            tx_b += int(cols[8])
            tx_p += int(cols[9])
        return rx_b, rx_p, tx_b, tx_p
    except (OSError, ValueError):
        return None


def _read_conntrack() -> Tuple[Optional[int], Optional[int], List[str]]:
    notes: List[str] = []
    count = maxv = None
    count_path = "/proc/sys/net/netfilter/nf_conntrack_count"
    max_path = "/proc/sys/net/netfilter/nf_conntrack_max"
    try:
        if os.path.exists(count_path):
            with open(count_path, "r", encoding="utf-8") as fh:
                count = int(fh.read().strip())
        else:
            notes.append("nf_conntrack_count unavailable")
        if os.path.exists(max_path):
            with open(max_path, "r", encoding="utf-8") as fh:
                maxv = int(fh.read().strip())
        else:
            notes.append("nf_conntrack_max unavailable")
    except (OSError, ValueError) as exc:
        notes.append("conntrack read error: %s" % exc)
    return count, maxv, notes


class HostSampler:
    """Periodic host samples with CPU% derived from consecutive /proc/stat deltas."""

    def __init__(self):
        self._prev_idle_total: Optional[Tuple[int, int]] = None
        self.samples: List[HostSample] = []

    def sample(self) -> HostSample:
        notes: List[str] = []
        cpu_pct = None
        cur = _read_proc_stat()
        if cur is None:
            notes.append("cpu unavailable")
        elif self._prev_idle_total is None:
            self._prev_idle_total = cur
            notes.append("cpu warmup (first sample)")
        else:
            prev_idle, prev_total = self._prev_idle_total
            idle, total = cur
            di = idle - prev_idle
            dt = total - prev_total
            if dt > 0:
                cpu_pct = max(0.0, min(100.0, 100.0 * (1.0 - (di / float(dt)))))
                self._prev_idle_total = cur
            else:
                notes.append("cpu delta too small (same jiffy)")
                # Keep previous counters so a later sample can compute.

        mem_avail, _mem_total = _read_meminfo()
        rss = _read_self_rss()
        net = _read_netdev()
        ct_count, ct_max, ct_notes = _read_conntrack()
        notes.extend(ct_notes)

        sample = HostSample(
            ts=time.time(),
            cpu_pct=None if cpu_pct is None else round(cpu_pct, 3),
            mem_rss_bytes=rss,
            mem_available_bytes=mem_avail,
            net_rx_bytes=None if net is None else net[0],
            net_rx_packets=None if net is None else net[1],
            net_tx_bytes=None if net is None else net[2],
            net_tx_packets=None if net is None else net[3],
            conntrack_count=ct_count,
            conntrack_max=ct_max,
            notes=notes,
        )
        self.samples.append(sample)
        return sample

    def summarize(self) -> Dict:
        """Aggregate samples. Rates from first→last counters when both present."""
        if not self.samples:
            return {
                "sample_count": 0,
                "cpu_pct_avg": None,
                "cpu_pct_max": None,
                "mem_rss_bytes_max": None,
                "network_rx_packets_per_sec": None,
                "network_tx_packets_per_sec": None,
                "network_rx_bytes_per_sec": None,
                "network_tx_bytes_per_sec": None,
                "conntrack_count_max": None,
                "conntrack_count_avg": None,
                "note": "no host samples collected",
            }

        cpus = [s.cpu_pct for s in self.samples if s.cpu_pct is not None]
        rss = [s.mem_rss_bytes for s in self.samples if s.mem_rss_bytes is not None]
        cts = [s.conntrack_count for s in self.samples if s.conntrack_count is not None]

        first, last = self.samples[0], self.samples[-1]
        wall = max(1e-6, last.ts - first.ts)

        def _rate(a: Optional[int], b: Optional[int]) -> Optional[float]:
            if a is None or b is None:
                return None
            return round((b - a) / wall, 4)

        return {
            "sample_count": len(self.samples),
            "wall_sec": round(wall, 4),
            "cpu_pct_avg": round(sum(cpus) / len(cpus), 3) if cpus else None,
            "cpu_pct_max": round(max(cpus), 3) if cpus else None,
            "mem_rss_bytes_max": max(rss) if rss else None,
            "mem_available_bytes_min": min(
                (s.mem_available_bytes for s in self.samples
                 if s.mem_available_bytes is not None), default=None),
            "network_rx_packets_per_sec": _rate(first.net_rx_packets, last.net_rx_packets),
            "network_tx_packets_per_sec": _rate(first.net_tx_packets, last.net_tx_packets),
            "network_rx_bytes_per_sec": _rate(first.net_rx_bytes, last.net_rx_bytes),
            "network_tx_bytes_per_sec": _rate(first.net_tx_bytes, last.net_tx_bytes),
            "conntrack_count_max": max(cts) if cts else None,
            "conntrack_count_avg": round(sum(cts) / float(len(cts)), 3) if cts else None,
            "conntrack_max": last.conntrack_max,
            "note": "rates derived from /proc counter deltas; null means source unavailable",
        }
