#!/usr/bin/env python3
"""Build a detailed network-log receiver report from a fluentd-aggregated log.

Supports fetching the log directly from Prism Central via SSH + kubectl cp.

Reads FlowBatch receive lines and JetStream publish lines, then writes:

  network_receiver_analysis.json   full structured dataset
  network_receiver_hourly.csv      one row per hour
  network_receiver_batches.csv     one row per received batch, joined to its publish
  network_receiver_analysis.md     readable report

If netwrk_los.txt sits next to the receiver log, the script also reconciles
published batches with ncm-data-processor "Message Terminated" events.
"""

from __future__ import annotations

import argparse
import csv
import json
import logging
import math
import multiprocessing as mp
import os
import re
import shutil
import statistics
import subprocess
import sys
import threading
import time
from collections import Counter, defaultdict
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path

# ─────────────────────────────────────────────────────────────────────────────
#  ★  CONFIG — edit these two blocks and run
# ─────────────────────────────────────────────────────────────────────────────

# Prism Central connection
PC_IP: str = "10.120.10.9"
PC_SSH_USER: str = "nutanix"
PC_SSH_PASS: str = "nutanix/4u"

# If True  → fetch a fresh kubeconfig + log from the PC before analysing.
# If False → use whatever files are already on disk (error if missing).
FETCH_FRESH: bool = True

# Local paths
KUBECONFIG_FILE: Path = Path("pc_kube.txt")   # kubeconfig saved / reused
RECEIVER_LOG_FILE: Path = Path("file.log")    # fetched log (receiver input)
PROCESSOR_LOG_FILE: Path = Path("netwrk_los.txt")  # optional processor log

# Fluentd pod details (used when FETCH_FRESH=True)
FLUENTD_NAMESPACE: str = "ntnx-system"
FLUENTD_POD: str = "fluentd-aggregator-0"
FLUENTD_LOG_BASE: str = "/fluentd/data/logs"
LOG_RECEIVER_KEYWORD: str = "ncm-network-log-receiver"
# Additional pod keyword names to fetch when FETCH_FRESH=True.
# Logs for each keyword are saved as <keyword>.log in the output directory.
EXTRA_POD_KEYWORDS: list[str] = [
    "ncm-network-log-data-processor",
    "diis",
    "nats",
]
LOG_RECEIVER_FILENAME: str = "file.log.log"
# Fluentd rotates to file.log.log.<YYYYMMDDHHMMSS> then compresses to .gz
LOG_RECEIVER_GLOB: str = "file.log.log*"
_ROTATED_LOG_RE = re.compile(r"^file\.log\.log\.(\d{14})(\.gz)?$")

# MSP kubeconfig cluster name
MSP_CLUSTER_NAME: str = "nc"

# ─────────────────────────────────────────────────────────────────────────────

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-7s  %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger(__name__)

ANSI = re.compile(r"\x1b\[[0-9;]*m")
TS_FMT = "%Y-%m-%dT%H:%M:%S.%fZ"


# ─────────────────────────────────────────────────────────────────────────────
#  Fetch helpers
# ─────────────────────────────────────────────────────────────────────────────

def _run(cmd: list[str], *, check: bool = True, capture: bool = False, timeout: int = 60) -> subprocess.CompletedProcess:
    """Run a command, streaming output unless capture=True."""
    log.info("$ %s", " ".join(str(c) for c in cmd))
    return subprocess.run(
        cmd,
        check=check,
        capture_output=capture,
        text=True,
        timeout=timeout,
    )


def fetch_kubeconfig(pc_ip: str, ssh_user: str, ssh_pass: str,
                     kubeconfig: Path, cluster: str = MSP_CLUSTER_NAME) -> None:
    """
    Fetch a fresh kubeconfig from Prism Central via SSH and save it locally.

    Equivalent to:
      sshpass -p '<pass>' ssh <user>@<ip> -- /usr/local/nutanix/cluster/bin/mspctl cls kubeconfig <cluster> > kubeconfig
    """
    if not shutil.which("sshpass"):
        raise RuntimeError(
            "sshpass is not installed — cannot fetch kubeconfig automatically. "
            "Manually copy the kubeconfig to %s, then re-run with FETCH_FRESH=False." % kubeconfig
        )
    cmd = [
        "sshpass", "-p", ssh_pass,
        "ssh",
        "-o", "StrictHostKeyChecking=no",
        "-o", "UserKnownHostsFile=/dev/null",
        "-o", "LogLevel=ERROR",
        "-o", "ConnectTimeout=10",
        f"{ssh_user}@{pc_ip}",
        "--",
        "/usr/local/nutanix/cluster/bin/mspctl", "cls", "kubeconfig", cluster,
    ]
    
    # Retry up to 2 times with increasing timeout
    for attempt in range(1, 3):
        timeout = 30 * attempt  # 30s, 60s
        try:
            log.info("Fetching kubeconfig (attempt %d/%d, timeout=%ds)...", attempt, 2, timeout)
            result = _run(cmd, capture=True, timeout=timeout)
            # Strip the "Prism Central VM" banner line that sshd injects
            lines = [l for l in result.stdout.splitlines() if not l.strip().startswith("Prism Central")]
            kubeconfig.write_text("\n".join(lines) + "\n")
            log.info("Kubeconfig saved → %s (%d bytes)", kubeconfig, kubeconfig.stat().st_size)
            return
        except subprocess.TimeoutExpired:
            if attempt == 2:
                log.error("Kubeconfig fetch timed out after %ds (2 attempts). PC may be slow/overloaded.", timeout)
                raise RuntimeError(
                    f"Failed to fetch kubeconfig from PC {pc_ip} after 2 attempts. "
                    f"The mspctl command timed out - PC may be slow or overloaded. "
                    f"Try again later or manually copy the kubeconfig."
                )
            log.warning("Timeout after %ds, retrying with longer timeout...", timeout)


def discover_log_path(kubeconfig: Path, namespace: str, pod: str,
                      base: str, keyword: str, filename: str) -> str:
    """
    Find the remote path of the receiver log inside the fluentd pod.

    Runs: kubectl exec <pod> -- find <base> -name <filename> -path '*<keyword>*'
    Returns the first match.
    """
    paths = discover_all_log_paths(kubeconfig, namespace, pod, base, keyword, filename)
    if not paths:
        raise RuntimeError(
            f"Could not find '{filename}' under '{base}' matching '{keyword}' "
            f"in pod {pod}. Check FLUENTD_LOG_BASE / LOG_RECEIVER_KEYWORD."
        )
    chosen = paths[-1]
    if len(paths) > 1:
        log.warning(
            "Multiple log paths found for '%s' — only first replica used by this caller.\n"
            "  Use discover_all_log_paths() to fetch all %d replicas:\n  %s",
            keyword, len(paths), "\n  ".join(paths),
        )
    log.info("Discovered log path: %s", chosen)
    return chosen


def _rotation_closed_ts(basename: str) -> "str | None":
    """Return YYYYMMDDHHMMSS closed/rotation stamp from a fluentd log basename, else None."""
    m = _ROTATED_LOG_RE.match(basename)
    return m.group(1) if m else None


def _dt_to_compact_ts(dt: "datetime | None") -> "str | None":
    if not dt:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc).strftime("%Y%m%d%H%M%S")


def select_remote_paths_for_window(
    paths: list[str],
    since: "datetime | None" = None,
    until: "datetime | None" = None,
) -> list[str]:
    """Keep active + rotated fluentd files whose closed time overlaps [since, until].

    Rotated names are ``file.log.log.<YYYYMMDDHHMMSS>[.gz]`` — the stamp is close/rotate
    time. Selection mirrors Fluentd Log Fetcher:

    - Per replica directory, sort rotated files by closed stamp.
    - Start including at the first file with closed_ts >= since.
    - Keep including through (and including) the first file with closed_ts >= until.
    - If the window reaches past the last rotated file, also keep ``file.log.log``.
    - With no window, keep every discovered ``file.log.log*`` path.
    """
    if not paths:
        return []
    if not since and not until:
        return list(paths)

    from_ts = _dt_to_compact_ts(since) or "00000000000000"
    to_ts = _dt_to_compact_ts(until) or "99999999999999"

    by_dir: dict[str, list[str]] = defaultdict(list)
    for p in paths:
        by_dir[str(Path(p).parent)].append(p)

    selected: list[str] = []
    for _dir, dir_paths in sorted(by_dir.items()):
        rotated: list[tuple[str, str]] = []  # (ts, path)
        active: list[str] = []
        for p in dir_paths:
            base = Path(p).name
            ts = _rotation_closed_ts(base)
            if ts:
                rotated.append((ts, p))
            elif base == LOG_RECEIVER_FILENAME or base.startswith(LOG_RECEIVER_FILENAME + "."):
                # Active current file, or unexpected suffix — treat basename==file.log.log as active
                if base == LOG_RECEIVER_FILENAME:
                    active.append(p)
                else:
                    # Unknown variant; keep when no better signal
                    active.append(p)
        rotated.sort(key=lambda t: t[0])

        started = False
        done = False
        last_ts = ""
        for ts, path in rotated:
            last_ts = ts
            if not started:
                if ts >= from_ts:
                    started = True
                    selected.append(path)
                    if ts >= to_ts:
                        done = True
                        break
            else:
                selected.append(path)
                if ts >= to_ts:
                    done = True
                    break

        if started:
            if not done and active:
                selected.extend(active)
        elif active:
            # No rotated boundary inside the window — keep active when the window
            # is newer than the last rotation, or when there were no rotations.
            if not last_ts or from_ts > last_ts:
                selected.extend(active)
            else:
                # Window may still overlap active content; keep active as fallback.
                selected.extend(active)

    log.info(
        "Time-window file select: kept %d/%d remote path(s) for %s..%s",
        len(selected), len(paths), from_ts, to_ts,
    )
    return selected


def discover_all_log_paths(kubeconfig: Path, namespace: str, pod: str,
                           base: str, keyword: str, filename: str,
                           *,
                           since: "datetime | None" = None,
                           until: "datetime | None" = None,
                           include_rotated: bool = True) -> list[str]:
    """
    Return remote log paths inside the fluentd pod that match the keyword.

    Handles multiple replicas and, when *include_rotated* is True, also rotated
    / gzipped siblings (``file.log.log.<YYYYMMDDHHMMSS>[.gz]``). When *since* /
    *until* are set, rotated files are filtered by closed/creation stamp.
    """
    # Rotated/gz siblings are only useful when a time window can prune them;
    # without since/until, stick to the active file.log.log (previous behavior).
    want_rotated = bool(include_rotated and (since or until))
    name_pat = LOG_RECEIVER_GLOB if want_rotated else filename
    cmd = [
        "kubectl", "--kubeconfig", str(kubeconfig),
        "exec", "-n", namespace, pod,
        "--", "find", base, "-name", name_pat, "-path", f"*{keyword}*",
    ]
    result = _run(cmd, capture=True, timeout=60)
    paths = [p.strip() for p in result.stdout.splitlines() if p.strip()]
    # Prefer stable order: directory then basename
    paths.sort()
    log.info("Found %d log path(s) for keyword '%s' (pattern %s)", len(paths), keyword, name_pat)
    if want_rotated:
        paths = select_remote_paths_for_window(paths, since, until)
    return paths


def fetch_log_from_pc(kubeconfig: Path, namespace: str, pod: str,
                      remote_path: str, local_path: Path) -> None:
    """
    Copy the log file out of the fluentd pod.

    Equivalent to:
      kubectl --kubeconfig=<kc> cp -n <ns> <pod>:<remote> <local>
    """
    cmd = [
        "kubectl", "--kubeconfig", str(kubeconfig),
        "cp", "-n", namespace,
        f"{pod}:{remote_path}",
        str(local_path),
    ]
    _run(cmd, timeout=600)
    size = local_path.stat().st_size
    log.info("Log fetched → %s (%.1f KB)", local_path, size / 1024)


def _pod_name_from_path(remote_path: str) -> str:
    """Extract the pod name from a fluentd log remote path.

    Fluentd paths look like:
      /fluentd/data/logs/kube.<namespace>.<pod-name>.<uid>.<container>.<node>/file.log.log

    Returns the pod-name component, or a fallback slug if parsing fails.
    """
    # The directory name is kube.<ns>.<pod>.<uid>.<container>.<node>
    dir_name = remote_path.rstrip("/").split("/")[-2]  # second-to-last component
    parts = dir_name.split(".")
    if len(parts) >= 3 and parts[0] == "kube":
        return parts[2]  # pod name is always at index 2
    # Fallback: use last path segment minus extension
    return Path(remote_path).parent.name.replace(".", "-")[:60]


def _local_name_for_remote(remote_path: str) -> str:
    """Build a unique local basename for a remote fluentd log path."""
    pod_name = _pod_name_from_path(remote_path)
    base = Path(remote_path).name
    rot = _rotation_closed_ts(base)
    if rot:
        return f"{pod_name}.{rot}.log"
    return f"{pod_name}.log"


def _maybe_decompress_log_bytes(remote_path: str, data: bytes) -> bytes:
    """If *remote_path* is a .gz fluentd rotation, gunzip; otherwise return *data*."""
    if not remote_path.endswith(".gz") and not Path(remote_path).name.endswith(".gz"):
        return data
    import gzip
    import io
    try:
        plain = gzip.GzipFile(fileobj=io.BytesIO(data)).read()
        log.info(
            "Unzipped %s → %.1f KB (was %.1f KB compressed)",
            Path(remote_path).name, len(plain) / 1024, len(data) / 1024,
        )
        return plain
    except OSError as exc:
        log.warning("gzip decompress failed for %s: %s — keeping raw bytes", remote_path, exc)
        return data


def _iter_log_lines(*paths: "Path | None") -> "Iterator[str]":
    """Yield all text lines from one or more log files in sequence.

    Silently skips paths that are None or do not exist.
    """
    from typing import Iterator  # noqa: F401
    for p in paths:
        if not p or not p.is_file():
            continue
        with p.open(errors="replace") as fh:
            yield from fh


class ProcessingProgress:
    """Track per-service file analysis and emit job-page-friendly progress lines.

    Thread-safe so receiver / nats / ndp / diis can run in parallel.

    Example::
        10:10:10  INFO  1/3 diis processing started, receiver 10/10 done, nats 13/13 done
        10:11:50  INFO  1/3 diis processing completed, receiver 10/10 done, nats 13/13 done
    """

    def __init__(self) -> None:
        self._stages: dict[str, dict[str, int]] = {}
        self._order: list[str] = []
        self._lock = threading.Lock()

    def register(self, name: str, total: int) -> None:
        total_i = max(0, int(total))
        with self._lock:
            self._stages[name] = {"total": total_i, "done": 0}
            if name not in self._order:
                self._order.append(name)

    def _others_status_unlocked(self, current: str) -> str:
        parts: list[str] = []
        for name in self._order:
            if name == current:
                continue
            st = self._stages[name]
            total = st["total"]
            done = st["done"]
            if total <= 0:
                parts.append(f"{name} skipped")
            elif done >= total:
                parts.append(f"{name} {total}/{total} done")
            else:
                parts.append(f"{name} {done}/{total}")
        return ", ".join(parts)

    @staticmethod
    def _flush() -> None:
        for handler in logging.root.handlers:
            try:
                handler.flush()
            except Exception:
                pass
        try:
            sys.stdout.flush()
            sys.stderr.flush()
        except Exception:
            pass

    def start_file(self, name: str, index: int, file_label: str = "") -> None:
        with self._lock:
            st = self._stages.get(name) or {"total": index, "done": 0}
            total = st["total"] or index
            others = self._others_status_unlocked(name)
        label = f" ({file_label})" if file_label else ""
        msg = f"{index}/{total} {name} processing started{label}"
        if others:
            msg = f"{msg}, {others}"
        log.info("%s", msg)
        self._flush()

    def complete_file(self, name: str, index: int, file_label: str = "") -> None:
        with self._lock:
            st = self._stages.setdefault(name, {"total": index, "done": 0})
            st["done"] += 1
            total = st["total"] or index
            others = self._others_status_unlocked(name)
        label = f" ({file_label})" if file_label else ""
        msg = f"{index}/{total} {name} processing completed{label}"
        if others:
            msg = f"{msg}, {others}"
        log.info("%s", msg)
        self._flush()


def _existing_files(path: "Path | list[Path] | None") -> list[Path]:
    if path is None:
        return []
    items = path if isinstance(path, list) else [path]
    return [p for p in items if p and p.is_file()]


def fetch_replica_logs(
    kubeconfig: Path,
    namespace: str,
    pod: str,
    remote_paths: list[str],
    out_dir: Path,
) -> "tuple[list[Path], int]":
    """Fetch each remote log into its own local file.

    Active files save as ``<pod_name>.log``; rotated files as
    ``<pod_name>.<YYYYMMDDHHMMSS>.log``. Gzipped rotations are decompressed
    before writing so analysis always reads plain text.

    Returns ``(list_of_local_paths, total_bytes)``.
    """
    if not remote_paths:
        raise RuntimeError("fetch_replica_logs: remote_paths is empty")

    import tempfile

    out_dir.mkdir(parents=True, exist_ok=True)
    local_paths: list[Path] = []
    total_bytes = 0

    for rp in remote_paths:
        stem = _local_name_for_remote(rp)
        local_path = out_dir / stem
        if local_path.exists():
            suffix = 1
            while (out_dir / f"{local_path.stem}-{suffix}.log").exists():
                suffix += 1
            local_path = out_dir / f"{local_path.stem}-{suffix}.log"

        with tempfile.NamedTemporaryFile(delete=False) as tmp:
            tmp_path = Path(tmp.name)
        try:
            cmd = [
                "kubectl", "--kubeconfig", str(kubeconfig),
                "cp", "-n", namespace,
                f"{pod}:{rp}",
                str(tmp_path),
            ]
            # Rotated gz / large active files can exceed 100MB
            _run(cmd, timeout=600)
            chunk = _maybe_decompress_log_bytes(rp, tmp_path.read_bytes())
            local_path.write_bytes(chunk)
            total_bytes += len(chunk)
            log.info(
                "Saved replica log → %s from %s (%.1f KB)",
                local_path.name, Path(rp).name, len(chunk) / 1024,
            )
            local_paths.append(local_path)
        except Exception as exc:
            log.warning("Could not fetch replica %s: %s — skipping", rp, exc)
        finally:
            tmp_path.unlink(missing_ok=True)

    log.info(
        "Fetched %d replica log(s) into %s (%.1f KB total)",
        len(local_paths), out_dir, total_bytes / 1024,
    )
    return local_paths, total_bytes


# ─────────────────────────────────────────────────────────────────────────────
#  Time-window pruning of replica log files
# ─────────────────────────────────────────────────────────────────────────────

# Broad timestamp regex — matches the most common log timestamp formats:
#   ISO-8601 : 2026-10-23T10:05:00   2026-10-23 10:05:00
#   NATS     : 2026/10/23 10:05:00
_BROAD_TS = re.compile(
    r'(\d{4})[-/](\d{2})[-/](\d{2})[T ](\d{2}):(\d{2}):(\d{2})'
)
# glog: [IWEF]MMDD HH:MM:SS  (no year; we assume current year)
_GLOG_TS = re.compile(
    r'^[IWEF](\d{2})(\d{2}) (\d{2}):(\d{2}):(\d{2})',
    re.MULTILINE,
)
_CURRENT_YEAR = str(datetime.now(timezone.utc).year)


def _extract_timestamps_from_chunk(chunk: str) -> list[datetime]:
    """Return all parseable timestamps found in a text chunk."""
    found: list[datetime] = []
    for m in _BROAD_TS.finditer(chunk):
        try:
            found.append(datetime(
                int(m.group(1)), int(m.group(2)), int(m.group(3)),
                int(m.group(4)), int(m.group(5)), int(m.group(6)),
                tzinfo=timezone.utc,
            ))
        except ValueError:
            pass
    for m in _GLOG_TS.finditer(chunk):
        try:
            ts_str = f"{_CURRENT_YEAR}-{m.group(1)}-{m.group(2)}T{m.group(3)}:{m.group(4)}:{m.group(5)}"
            found.append(datetime.fromisoformat(ts_str).replace(tzinfo=timezone.utc))
        except ValueError:
            pass
    return found


def _prune_replica_files_outside_window(
    paths: list[Path],
    since: "datetime | None",
    until: "datetime | None",
    chunk_size: int = 8192,
) -> tuple[list[Path], list[Path]]:
    """Exclude replica log files that contain no data within [since, until].

    Strategy (logs are written chronologically):
    - If the last timestamp in the file < since  → whole file predates window.
    - If the first timestamp in the file > until → whole file postdates window.
    - Files with no parseable timestamp are kept (safe default).

    Out-of-window files are **left on disk** (so a wider re-analysis can reuse
    them) but omitted from the returned keep list. Empty files are still removed.

    Returns (kept_paths, excluded_paths).
    """
    if not since and not until:
        return paths, []

    kept: list[Path] = []
    excluded: list[Path] = []

    for p in paths:
        if not p.is_file():
            kept.append(p)
            continue
        file_size = p.stat().st_size
        if file_size == 0:
            try:
                p.unlink()
            except OSError:
                pass
            excluded.append(p)
            continue

        with p.open("rb") as fh:
            head_bytes = fh.read(min(chunk_size, file_size))
            if file_size > chunk_size * 2:
                fh.seek(-chunk_size, 2)
                tail_bytes = fh.read(chunk_size)
            else:
                tail_bytes = head_bytes

        head_ts = _extract_timestamps_from_chunk(head_bytes.decode("utf-8", errors="replace"))
        tail_ts = _extract_timestamps_from_chunk(tail_bytes.decode("utf-8", errors="replace"))

        if not head_ts and not tail_ts:
            # Can't determine time coverage — keep it (safe)
            kept.append(p)
            continue

        first_ts = min(head_ts) if head_ts else None
        last_ts  = max(tail_ts) if tail_ts else (min(head_ts) if head_ts else None)

        out_of_range = False
        if since and last_ts and last_ts < since:
            out_of_range = True   # entire file is before the window
        if until and first_ts and first_ts > until:
            out_of_range = True   # entire file is after the window

        if out_of_range:
            excluded.append(p)
            log.info(
                "Excluding out-of-window replica from merge: %s  (last=%s, since=%s)",
                p.name,
                last_ts.isoformat() if last_ts else "?",
                since.isoformat() if since else "—",
            )
        else:
            kept.append(p)

    return kept, excluded


def fetch_and_merge_logs(
    kubeconfig: Path,
    namespace: str,
    pod: str,
    remote_paths: list[str],
    local_path: Path,
) -> int:
    """Fetch log files for ALL matching remote_paths and concatenate into *local_path*.

    Returns the total bytes written.
    """
    if not remote_paths:
        raise RuntimeError("fetch_and_merge_logs: remote_paths is empty")

    import tempfile

    local_path.parent.mkdir(parents=True, exist_ok=True)
    total_bytes = 0
    with local_path.open("wb") as out_fh:
        for rp in remote_paths:
            with tempfile.NamedTemporaryFile(delete=False) as tmp:
                tmp_path = Path(tmp.name)
            try:
                cmd = [
                    "kubectl", "--kubeconfig", str(kubeconfig),
                    "cp", "-n", namespace,
                    f"{pod}:{rp}",
                    str(tmp_path),
                ]
                _run(cmd, timeout=120)
                chunk = tmp_path.read_bytes()
                # Ensure the chunk ends with a newline before appending the next
                if chunk and not chunk.endswith(b"\n"):
                    chunk += b"\n"
                out_fh.write(chunk)
                total_bytes += len(chunk)
                log.info("Appended replica log %s → %s (%.1f KB)", rp, local_path.name, len(chunk) / 1024)
            finally:
                tmp_path.unlink(missing_ok=True)

    log.info(
        "Merged %d replica log(s) → %s (%.1f KB total)",
        len(remote_paths), local_path, total_bytes / 1024,
    )
    return total_bytes


def ensure_log_file(fetch_fresh: bool) -> Path:
    """
    Either fetch a fresh copy of the receiver log or verify the local one exists.
    Returns the local Path to pass to the analyser.
    """
    local = RECEIVER_LOG_FILE

    if not fetch_fresh:
        if not local.exists():
            log.error(
                "FETCH_FRESH=False but '%s' does not exist.  "
                "Either set FETCH_FRESH=True or manually copy the log here.", local
            )
            sys.exit(1)
        log.info("Using existing log file: %s (%.1f KB)", local, local.stat().st_size / 1024)
        return local

    # ── FETCH_FRESH=True ────────────────────────────────────────────────────
    kc = KUBECONFIG_FILE
    if kc.exists():
        log.info("Re-using existing kubeconfig: %s", kc)
    else:
        log.info("Fetching kubeconfig from PC %s …", PC_IP)
        fetch_kubeconfig(PC_IP, PC_SSH_USER, PC_SSH_PASS, kc)

    log.info("Discovering receiver log path inside %s/%s …", FLUENTD_NAMESPACE, FLUENTD_POD)
    remote_paths = discover_all_log_paths(
        kc, FLUENTD_NAMESPACE, FLUENTD_POD,
        FLUENTD_LOG_BASE, LOG_RECEIVER_KEYWORD, LOG_RECEIVER_FILENAME,
    )
    if not remote_paths:
        log.error("No log files found for keyword '%s'.", LOG_RECEIVER_KEYWORD)
        sys.exit(1)

    log.info("Fetching and merging %d replica log(s) …", len(remote_paths))
    fetch_and_merge_logs(kc, FLUENTD_NAMESPACE, FLUENTD_POD, remote_paths, local)
    return local


# ─────────────────────────────────────────────────────────────────────────────
#  Core analysis (unchanged public API + new helpers)
# ─────────────────────────────────────────────────────────────────────────────

def parse_ts(value: str) -> datetime:
    if value.endswith("Z") and "." in value:
        return datetime.strptime(value, TS_FMT).replace(tzinfo=timezone.utc)
    if value.endswith("Z"):
        return datetime.strptime(value, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
    raise ValueError(f"unsupported timestamp: {value}")


def parse_time_arg(value: str | None) -> datetime | None:
    """Parse a --since/--until CLI value.

    Accepts:
      • Relative offsets  : "24h", "6h", "1h", "7d", "30d", "90m"
      • ISO 8601 timestamp: "2026-10-21T00:00:00Z" or "2026-10-21T00:00:00+00:00"
                            or bare date "2026-10-21" (treated as 00:00:00 UTC)

    Returns a timezone-aware UTC datetime, or None if value is empty/None.
    """
    if not value:
        return None
    value = value.strip()
    # Relative offset: e.g. "24h", "6h", "1h", "7d", "30m"
    m = re.fullmatch(r"(\d+(?:\.\d+)?)\s*(h|d|m|s)", value, re.IGNORECASE)
    if m:
        from datetime import timedelta
        amount = float(m.group(1))
        unit = m.group(2).lower()
        seconds = {"s": 1, "m": 60, "h": 3600, "d": 86400}[unit]
        return datetime.now(timezone.utc) - timedelta(seconds=amount * seconds)
    # Bare date "YYYY-MM-DD"
    if re.fullmatch(r"\d{4}-\d{2}-\d{2}", value):
        return datetime.strptime(value, "%Y-%m-%d").replace(tzinfo=timezone.utc)
    # ISO timestamp
    ts = value.replace("Z", "+00:00")
    try:
        from datetime import timedelta as _td  # noqa
        dt_obj = datetime.fromisoformat(ts)
    except ValueError:
        raise ValueError(f"Cannot parse time argument: {value!r}  "
                         f"(expected ISO timestamp or relative offset like '24h')")
    if dt_obj.tzinfo is None:
        dt_obj = dt_obj.replace(tzinfo=timezone.utc)
    return dt_obj


def percentile(sorted_values: list[float], p: float) -> float | None:
    if not sorted_values:
        return None
    if len(sorted_values) == 1:
        return sorted_values[0]
    rank = (len(sorted_values) - 1) * p
    low = int(rank)
    high = min(low + 1, len(sorted_values) - 1)
    weight = rank - low
    return sorted_values[low] * (1 - weight) + sorted_values[high] * weight


def summary(values: list[float]) -> dict:
    if not values:
        return {"count": 0}
    ordered = sorted(values)
    return {
        "count": len(ordered),
        "sum": round(sum(ordered), 3),
        "min": ordered[0],
        "max": ordered[-1],
        "mean": round(statistics.fmean(ordered), 3),
        "median": round(percentile(ordered, 0.5), 3),
        "p90": round(percentile(ordered, 0.90), 3),
        "p95": round(percentile(ordered, 0.95), 3),
        "p99": round(percentile(ordered, 0.99), 3),
    }


# High-volume debug lines kept on disk in the raw replica files but skipped from
# the in-memory parse tree (they dominate RAM and are not needed for the report).
_SKIP_JSON_SUBSTR = (
    '"FlowBatch flow record"',
    '"Flush interval triggered flush"',
    '"BatchingPublisher: flush called but no messages to flush."',
)

# If MemAvailable falls below this, receiver file concurrency drops to 1.
_LOW_MEM_BYTES = 2 * 1024 * 1024 * 1024  # 2 GiB
_RECEIVER_MAX_WORKERS = 4
_PLAIN_SAMPLE_CAP = 100


def _mem_available_bytes() -> int | None:
    """Return MemAvailable from /proc/meminfo, or None if unavailable."""
    try:
        with open("/proc/meminfo", encoding="utf-8") as fh:
            for line in fh:
                if line.startswith("MemAvailable:"):
                    # kB
                    return int(line.split()[1]) * 1024
    except (OSError, ValueError, IndexError):
        return None
    return None


def _receiver_worker_count(n_files: int) -> int:
    """Cap receiver parallelism at 4; force 1 when free RAM < 2 GiB."""
    n = max(1, min(_RECEIVER_MAX_WORKERS, int(n_files)))
    avail = _mem_available_bytes()
    if avail is not None and avail < _LOW_MEM_BYTES:
        log.warning(
            "Low memory: MemAvailable=%.1f GiB (< 2 GiB) — receiver concurrency=1",
            avail / (1024 ** 3),
        )
        return 1
    return n


def load_json_lines(
    path: Path,
) -> tuple[list[tuple[int, dict]], list[tuple[int, str]], int]:
    """Parse receiver JSON lines into memory.

    Skips bulky per-flow / flush debug lines (raw files remain on disk for
    drill-down). Returns ``(records, plain_lines, skipped_debug_count)``.
    """
    # Matches Kubernetes log-stream prefixes like "2026-10-15T13:50:34.042809330Z "
    _K8S_PREFIX = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d+Z\s+")
    records: list[tuple[int, dict]] = []
    plain: list[tuple[int, str]] = []
    skipped = 0
    with path.open(errors="replace") as handle:
        for line_no, line in enumerate(handle, 1):
            text = ANSI.sub("", line.strip())
            if not text:
                continue
            # Strip Kubernetes pod-log timestamp prefix if present
            if not text.startswith("{"):
                text = _K8S_PREFIX.sub("", text)
            if not text.startswith("{"):
                plain.append((line_no, text))
                continue
            # Cheap substring gate before json.loads (saves CPU + RAM)
            if any(s in text for s in _SKIP_JSON_SUBSTR):
                skipped += 1
                continue
            try:
                records.append((line_no, json.loads(text)))
            except json.JSONDecodeError:
                plain.append((line_no, text))
    return records, plain, skipped


def _append_batches_csv(
    path: Path,
    report_batches: list[dict],
    *,
    write_header: bool,
) -> None:
    """Append batch rows to CSV (create/header on first call)."""
    fields = [
        "received_at", "published_at", "lag_ms",
        "batch_uuid", "host", "cluster",
        "num_flows", "flow_record_count",
        "size_bytes", "bytes_per_flow", "subject", "ack",
    ]
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields)
        if write_header:
            writer.writeheader()
        for batch in report_batches:
            publish = batch.get("publish") or {}
            writer.writerow(
                {
                    "received_at": batch["received_at"],
                    "published_at": publish.get("published_at"),
                    "lag_ms": publish.get("lag_ms"),
                    "batch_uuid": batch["batch_uuid"],
                    "host": batch["host"],
                    "cluster": batch["cluster"],
                    "num_flows": batch["num_flows"],
                    "flow_record_count": batch["flow_record_count"],
                    "size_bytes": publish.get("size_bytes"),
                    "bytes_per_flow": publish.get("bytes_per_flow"),
                    "subject": publish.get("subject"),
                    "ack": publish.get("ack"),
                }
            )


_MSG_RECEIVED   = "Received FlowBatch"
_MSG_PUBLISHED  = "Published batch to jet-stream"
_MSG_SPLIT      = (
    "FlowBatch exceeds max_flows for a single JetStream message; "
    "splitting into multiple publishes"
)
_MSG_STATS      = "Flow throughput stats"

def _make_publish(record: dict, received_at: str, *,
                  size_bytes: int | None = None) -> dict:
    """Build a publish dict from a log record, normalising the size field name."""
    # Field was "size in bytes" in older builds; "compressedBytes" in newer builds.
    raw_size = (
        record.get("compressedBytes")
        or record.get("size in bytes")
        if size_bytes is None
        else size_bytes
    )
    pub: dict = {
        "line": None,           # caller fills in
        "published_at": record.get("timestamp", ""),
        "size_bytes": raw_size,
        "uncompressed_bytes": record.get("uncompressedBytes"),
        "subject": record.get("subject"),
        "ack": record.get("ack"),
    }
    try:
        lag = round(
            (parse_ts(pub["published_at"]) - parse_ts(received_at)).total_seconds()
            * 1000,
            3,
        )
    except Exception:
        lag = None
    pub["lag_ms"] = lag
    return pub


def _close_split(pending: dict) -> dict:
    """Merge accumulated split publish parts into one publish dict."""
    parts = pending.pop("_split_parts", [])
    total_bytes = sum(p["size_bytes"] or 0 for p in parts)
    total_uncompressed = sum(p.get("uncompressed_bytes") or 0 for p in parts)
    last = parts[-1] if parts else {}
    flows = pending.get("num_flows") or 0
    return {
        "line": last.get("line"),
        "published_at": last.get("published_at", ""),
        "lag_ms": last.get("lag_ms"),
        "size_bytes": total_bytes,
        "uncompressed_bytes": total_uncompressed,
        "subject": last.get("subject"),
        "ack": all(p.get("ack") for p in parts),
        "bytes_per_flow": round(total_bytes / flows, 3) if flows else None,
        "is_split": True,
        "split_count": len(parts),
    }


def pair_batches(records: list[tuple[int, dict]]) -> tuple[list[dict], dict]:
    """Join each Received FlowBatch with its one or more publish lines.

    Handles two message formats for the publish size field:
      • old logs  → "size in bytes"
      • new logs  → "compressedBytes" / "uncompressedBytes"

    Handles split batches: when the receiver log contains
      "FlowBatch exceeds max_flows for a single JetStream message; splitting…"
    the single receive is followed by N publish lines (N = ceil(numFlows/maxFlows)).
    All N publish sizes are summed into one merged publish entry so downstream
    aggregations continue to work without changes.

    Any unrecognised top-level message keys are captured in startup["unknown_msgs"]
    so new log patterns surface immediately in the report.
    """
    batches: list[dict] = []
    pending: dict | None = None
    orphan_publishes = 0
    startup: dict[str, object] = {}
    unknown_msgs: Counter = Counter()

    def _flush_pending(reason: str) -> None:
        """Close a pending batch that never received its publish(es)."""
        nonlocal pending
        if pending is None:
            return
        if "_split_parts" in pending and pending["_split_parts"]:
            # End-of-log or new-receive arrived while split still accumulating.
            pending["publish"] = _close_split(pending)
            pending["publish"]["incomplete_split"] = True
        else:
            pending["publish"] = None
        batches.append(pending)
        pending = None

    for line_no, record in records:
        message = record.get("msg", "")

        # ── Receive ──────────────────────────────────────────────────────────
        if message == _MSG_RECEIVED:
            _flush_pending("new receive arrived")
            pending = {
                "line": line_no,
                "received_at": record["timestamp"],
                "batch_uuid": record.get("batchUuid"),
                "host": record.get("host"),
                "cluster": record.get("cluster"),
                "num_flows": record.get("numFlows"),
                "flow_record_count": record.get("flowRecordCount"),
            }
            continue

        # ── Split warning ─────────────────────────────────────────────────────
        if message == _MSG_SPLIT:
            if pending is not None:
                max_flows = record.get("maxFlows") or 1
                num_flows = pending.get("num_flows") or record.get("numFlows") or 1
                pending["_split_expected"] = max(2, math.ceil(num_flows / max_flows))
                pending["_split_parts"] = []
            continue

        # ── Publish ───────────────────────────────────────────────────────────
        if message == _MSG_PUBLISHED:
            if pending is None:
                orphan_publishes += 1
                continue

            pub = _make_publish(record, pending["received_at"])
            pub["line"] = line_no

            if "_split_parts" in pending:
                # Accumulate split pieces
                pending["_split_parts"].append(pub)
                if len(pending["_split_parts"]) < pending.get("_split_expected", 2):
                    continue  # more pieces expected
                # Got them all — merge and close
                pending["publish"] = _close_split(pending)
                batches.append(pending)
                pending = None
                continue

            # Normal (non-split) publish
            flows = pending["num_flows"] or 0
            size  = pub["size_bytes"] or 0
            pub["bytes_per_flow"] = round(size / flows, 3) if flows else None
            pending["publish"] = pub
            batches.append(pending)
            pending = None
            continue

        # ── Skip known non-batch messages ─────────────────────────────────────
        if message == _MSG_STATS:
            continue

        # ── Everything else → startup / unknown ───────────────────────────────
        unknown_msgs[message] += 1
        startup.setdefault("events", [])
        if len(startup["events"]) < 40:
            extra = {
                key: value
                for key, value in record.items()
                if key not in ("level", "timestamp", "caller", "msg")
            }
            startup["events"].append(
                {
                    "line": line_no,
                    "timestamp": record.get("timestamp"),
                    "caller": record.get("caller"),
                    "msg": message,
                    "fields": extra,
                }
            )

    # Close any dangling pending at end of file
    _flush_pending("end of file")

    # Throughput-stats pass (unchanged)
    stats = []
    for line_no, record in records:
        if record.get("msg") != _MSG_STATS:
            continue
        stats.append(
            {
                "line": line_no,
                "timestamp": record["timestamp"],
                "interval_seconds": record.get("interval in seconds"),
                "flows_in_interval": record.get("flows in last interval"),
                "total_flows_since_start": record.get("total flows since start"),
            }
        )
    startup["throughput_stats"] = stats
    startup["orphan_publishes"] = orphan_publishes
    startup["unpaired_receives"] = sum(1 for batch in batches if batch["publish"] is None)

    # Surface any new/unrecognised message patterns seen in this log
    known = {_MSG_RECEIVED, _MSG_PUBLISHED, _MSG_SPLIT, _MSG_STATS}
    startup["unknown_msgs"] = [
        {"msg": msg, "count": cnt}
        for msg, cnt in unknown_msgs.most_common()
        if msg not in known
    ]

    return batches, startup


def load_processor_terminations(path: Path | None) -> list[dict]:
    if path is None or not path.exists():
        return []
    terminations = []
    with path.open(errors="replace") as handle:
        for line_no, line in enumerate(handle, 1):
            text = ANSI.sub("", line.strip())
            if not text.startswith("{") or "Message Terminated" not in text:
                continue
            record = json.loads(text)
            if record.get("msg") != "Message Terminated":
                continue
            terminations.append(
                {
                    "line": line_no,
                    "timestamp": record.get("ts") or record.get("timestamp"),
                    "pipeline": record.get("pipeline-name"),
                    "worker": record.get("worker-name"),
                    "subject": record.get("subject"),
                    "error": record.get("error"),
                }
            )
    return terminations


def bucket_key(timestamp: str, width: str) -> str:
    if width == "day":
        return timestamp[:10]
    if width == "hour":
        return timestamp[:13]
    raise ValueError(width)


def aggregate(batches: list[dict], width: str) -> list[dict]:
    grouped: dict[str, list[dict]] = defaultdict(list)
    for batch in batches:
        grouped[bucket_key(batch["received_at"], width)].append(batch)
    rows = []
    for key in sorted(grouped):
        items = grouped[key]
        flows = [item["num_flows"] for item in items if item["num_flows"] is not None]
        sizes = [
            item["publish"]["size_bytes"]
            for item in items
            if item["publish"] and item["publish"]["size_bytes"] is not None
        ]
        lags = [
            item["publish"]["lag_ms"]
            for item in items
            if item["publish"] and item["publish"]["lag_ms"] is not None
        ]
        bpf = [
            item["publish"]["bytes_per_flow"]
            for item in items
            if item["publish"] and item["publish"]["bytes_per_flow"] is not None
        ]
        rows.append(
            {
                width: key,
                "batches": len(items),
                "flows": int(sum(flows)),
                "flows_summary": summary(flows),
                "bytes": int(sum(sizes)),
                "bytes_summary": summary(sizes),
                "bytes_per_flow_summary": summary(bpf),
                "lag_ms_summary": summary(lags),
                "acks": sum(1 for item in items if item["publish"] and item["publish"]["ack"] is True),
                "empty_cluster": sum(1 for item in items if item["cluster"] == ""),
            }
        )
    return rows


def gaps(batches: list[dict], min_seconds: float, max_seconds: float) -> list[dict]:
    found = []
    for previous, current in zip(batches, batches[1:]):
        delta = (parse_ts(current["received_at"]) - parse_ts(previous["received_at"])).total_seconds()
        if delta < min_seconds or delta > max_seconds:
            found.append(
                {
                    "gap_seconds": round(delta, 3),
                    "from": previous["received_at"],
                    "to": current["received_at"],
                    "from_batch_uuid": previous["batch_uuid"],
                    "to_batch_uuid": current["batch_uuid"],
                    "from_flows": previous["num_flows"],
                    "to_flows": current["num_flows"],
                }
            )
    return found


def detect_regime(hourly: list[dict], jump_ratio: float = 1.5) -> dict | None:
    """Find the first hour whose mean flows/batch jumps well above the prior hour."""
    previous = None
    for row in hourly:
        mean = row["flows_summary"].get("mean")
        if previous and previous["flows_summary"].get("mean") and mean:
            before = previous["flows_summary"]["mean"]
            if before > 0 and mean / before >= jump_ratio:
                return {
                    "from_hour": previous["hour"],
                    "to_hour": row["hour"],
                    "from_mean_flows": before,
                    "to_mean_flows": mean,
                }
        previous = row
    return None


def split_regimes(batches: list[dict], jump_hour: str | None) -> list[dict]:
    if not jump_hour:
        return []
    boundary = jump_hour + ":00:00.000Z"
    before = [batch for batch in batches if batch["received_at"] < boundary]
    after = [batch for batch in batches if batch["received_at"] >= boundary]

    def pack(name: str, items: list[dict]) -> dict:
        flows = [item["num_flows"] for item in items]
        return {
            "window": name,
            "batches": len(items),
            "flows": int(sum(flows)),
            "flows_summary": summary(flows),
            "start": items[0]["received_at"] if items else None,
            "end": items[-1]["received_at"] if items else None,
        }

    return [pack(f"before {jump_hour}:00Z", before), pack(f"from {jump_hour}:00Z", after)]


def reconcile(batches: list[dict], terminations: list[dict]) -> dict | None:
    if not terminations:
        return None
    last_processor = max(item["timestamp"] for item in terminations)
    overlap = [batch for batch in batches if batch["received_at"] <= last_processor]
    after = [batch for batch in batches if batch["received_at"] > last_processor]
    errors = Counter(item["error"] for item in terminations)
    subjects = Counter(item["subject"] for item in terminations)
    first_batch = batches[0]
    first_term = min(terminations, key=lambda item: item["timestamp"])
    lag_ms = None
    if first_batch["publish"]:
        lag_ms = round(
            (
                parse_ts(first_term["timestamp"]) - parse_ts(first_batch["publish"]["published_at"])
            ).total_seconds()
            * 1000,
            3,
        )
    return {
        "processor_terminations": len(terminations),
        "processor_first": first_term["timestamp"],
        "processor_last": last_processor,
        "receiver_batches_in_overlap": len(overlap),
        "receiver_flows_in_overlap": int(sum(batch["num_flows"] for batch in overlap)),
        "receiver_batches_after_processor_log": len(after),
        "receiver_flows_after_processor_log": int(sum(batch["num_flows"] for batch in after)),
        "count_delta_published_minus_terminated": len(batches) - len(terminations),
        "first_publish_to_first_terminate_ms": lag_ms,
        "error_signatures": errors.most_common(),
        "processor_subjects": subjects.most_common(),
        "processor_pipeline": first_term["pipeline"],
        "processor_worker": first_term["worker"],
    }


def distribution(batches: list[dict], field: str) -> list[dict]:
    counts = Counter(batch[field] for batch in batches)
    return [{"value": value if value != "" else "(empty)", "count": count} for value, count in counts.most_common()]


# ─── New: per-cluster and per-host breakdown ──────────────────────────────────

def per_group_stats(batches: list[dict], field: str) -> list[dict]:
    """Aggregate batches by a string field (e.g. 'cluster', 'host')."""
    grouped: dict[str, list[dict]] = defaultdict(list)
    for batch in batches:
        key = batch.get(field) or "(empty)"
        grouped[key].append(batch)
    rows = []
    for key in sorted(grouped, key=lambda k: -len(grouped[k])):
        items = grouped[key]
        published = [b for b in items if b["publish"]]
        flows = [b["num_flows"] for b in items if b["num_flows"] is not None]
        lags = [b["publish"]["lag_ms"] for b in published if b["publish"]["lag_ms"] is not None]
        sizes = [b["publish"]["size_bytes"] for b in published if b["publish"]["size_bytes"] is not None]
        rows.append({
            field: key,
            "batches": len(items),
            "batches_published": len(published),
            "total_flows": int(sum(flows)),
            "flows_mean": round(statistics.fmean(flows), 1) if flows else None,
            "flows_max": max(flows) if flows else None,
            "total_bytes": int(sum(sizes)),
            "lag_ms_median": round(percentile(sorted(lags), 0.5), 1) if lags else None,
            "lag_ms_p95": round(percentile(sorted(lags), 0.95), 1) if lags else None,
            "lag_ms_max": max(lags) if lags else None,
        })
    return rows


def flows_histogram(batches: list[dict], buckets: int = 10) -> list[dict]:
    """Build a simple histogram of batch flow counts."""
    values = [b["num_flows"] for b in batches if b["num_flows"] is not None]
    if not values:
        return []
    lo, hi = min(values), max(values)
    if lo == hi:
        return [{"range": f"{lo}", "count": len(values)}]
    width = (hi - lo) / buckets
    counts: Counter = Counter()
    for v in values:
        bucket = int((v - lo) / width)
        bucket = min(bucket, buckets - 1)
        counts[bucket] += 1
    rows = []
    for i in range(buckets):
        low = round(lo + i * width)
        high = round(lo + (i + 1) * width)
        rows.append({"range": f"{low}–{high}", "count": counts[i]})
    return rows


def error_log_entries(records: list[tuple[int, dict]]) -> list[dict]:
    """Collect all error/warn level log lines.

    For each error entry, also captures numFlows from the most recent
    preceding 'Received FlowBatch' line so callers can correlate NATS
    payload-size failures with the batch size that triggered them.
    
    Filters out IPv6-related warnings as these are expected operational noise.
    """
    out = []
    last_batch_num_flows: int | None = None
    for line_no, record in records:
        msg = record.get("msg", "")
        # Track the most recent received-batch size as we scan forward
        if msg == "Received FlowBatch":
            last_batch_num_flows = record.get("numFlows") or record.get("flowRecordCount")
            continue
        # Split-batch warnings are normal operational behaviour, not errors.
        if msg == _MSG_SPLIT:
            continue
        # Filter out IPv6 skipping warnings (expected operational noise)
        if "ipv6" in msg.lower() and "skip" in msg.lower():
            continue
        lvl = record.get("level", "").lower()
        if lvl in ("error", "warn", "warning", "fatal"):
            out.append({
                "line": line_no,
                "level": record.get("level"),
                "timestamp": record.get("timestamp"),
                "caller": record.get("caller"),
                "msg": msg,
                "num_flows": last_batch_num_flows,
                "fields": {k: v for k, v in record.items()
                           if k not in ("level", "timestamp", "caller", "msg")},
            })
    return out


def rate_analysis(batches: list[dict]) -> dict:
    """Compute flows/minute, peak window, and idle periods."""
    if len(batches) < 2:
        return {}
    start = parse_ts(batches[0]["received_at"])
    end = parse_ts(batches[-1]["received_at"])
    span_minutes = (end - start).total_seconds() / 60
    total_flows = sum(b["num_flows"] or 0 for b in batches)
    avg_flows_per_min = round(total_flows / span_minutes, 2) if span_minutes else None

    # Per-minute buckets
    minute_flows: Counter = Counter()
    for b in batches:
        key = parse_ts(b["received_at"]).strftime("%Y-%m-%dT%H:%M")
        minute_flows[key] += (b["num_flows"] or 0)

    peak_minute = minute_flows.most_common(1)[0] if minute_flows else None
    zero_minutes = sum(1 for v in minute_flows.values() if v == 0)

    return {
        "span_minutes": round(span_minutes, 2),
        "avg_flows_per_minute": avg_flows_per_min,
        "peak_minute": {"minute": peak_minute[0], "flows": peak_minute[1]} if peak_minute else None,
        "active_minutes": len(minute_flows),
        "zero_flow_minutes": zero_minutes,
    }



# ─── Pipeline service parsers ──────────────────────────────────────────────────

def _categorize_nats_error(msg: str) -> str:
    """Categorize NATS errors into groups for better reporting."""
    msg_lower = msg.lower()
    if "route" in msg_lower or "connection" in msg_lower:
        return "Routing/Connection"
    if "dns" in msg_lower or "lookup" in msg_lower or "no such host" in msg_lower:
        return "DNS Resolution"
    if "consumer" in msg_lower and "offline" in msg_lower:
        return "Consumer Offline"
    if "timeout" in msg_lower or "i/o timeout" in msg_lower:
        return "Timeout"
    if "cluster" in msg_lower:
        return "Cluster"
    if "stream" in msg_lower:
        return "Stream"
    return "Other"


def parse_nats_log(
    path: "Path | list[Path]",
    run_window: "tuple[str, str] | None" = None,
    progress: "ProcessingProgress | None" = None,
    progress_name: str = "nats",
) -> dict:
    """
    Parse a NATS server log and extract stream states, errors, cluster events.

    Log format: [<pid>] YYYY/MM/DD HH:MM:SS.ms [LEVEL] message

    *path* may be a single ``Path`` or a list of ``Path`` objects (one per replica).
    All replica files are scanned in sequence; their statistics are aggregated.
    
    *run_window* is an optional ``(start_ts, end_ts)`` tuple of ISO-8601 UTC strings
    taken from the Network Log Receiver's log window. When supplied, errors and warnings
    are filtered to only include events within this time window.
    """
    import re as _re
    LINE = _re.compile(r'^\[(\d+)\] (\S+ \S+) \[(\w+)\] (.*)')
    FS_STATE = _re.compile(
        r'Filestore \[([^\]]+)\].*?state.*?Msgs:(\d+) Bytes:(\d+)'
    )
    
    # ── Run-window helper ────────────────────────────────────────────────────
    _win_start, _win_end = (run_window or ("", ""))
    
    def _normalize_nats_ts(nats_ts: str) -> str:
        """Convert NATS timestamp (YYYY/MM/DD HH:MM:SS) to ISO format for comparison."""
        if not nats_ts or "/" not in nats_ts:
            return nats_ts
        # Convert "2026/11/04 07:15:31.123" to "2026-11-04T07:15:31.123+00:00"
        try:
            parts = nats_ts.split()
            if len(parts) >= 2:
                date_part = parts[0].replace("/", "-")
                time_part = parts[1]
                return f"{date_part}T{time_part}+00:00"
        except:
            pass
        return nats_ts
    
    def _in_window(nats_ts: str) -> bool:
        """Return True if NATS timestamp falls within [_win_start, _win_end]."""
        if not run_window or not nats_ts:
            return True
        # Normalize NATS timestamp to ISO format
        ts_norm = _normalize_nats_ts(nats_ts)
        # Normalize window timestamps (handle Z vs +00:00)
        win_start_norm = _win_start.replace("Z", "+00:00") if _win_start and _win_start.endswith("Z") else _win_start
        win_end_norm = _win_end.replace("Z", "+00:00") if _win_end and _win_end.endswith("Z") else _win_end
        if win_start_norm and ts_norm < win_start_norm:
            return False
        if win_end_norm and ts_norm > win_end_norm:
            return False
        return True

    # (ts, msg) pairs — keep full history; health/UI use in-window only.
    error_events: list[tuple[str, str]] = []
    warning_events: list[tuple[str, str]] = []
    streams: dict[str, dict] = {}          # stream_name → latest state
    consumer_leaders: list[str] = []
    cluster_started = False
    cluster_leader: str | None = None
    line_counts: dict[str, int] = {}
    first_ts: str | None = None
    last_ts: str | None = None

    paths = _existing_files(path)
    if not paths:
        return {"available": False}

    for _fi, _fp in enumerate(paths, 1):
        if progress is not None:
            progress.start_file(progress_name, _fi, _fp.name)
        for line in _iter_log_lines(_fp):
            line = line.strip()
            m = LINE.match(line)
            if not m:
                continue
            ts, lvl, msg = m.group(2), m.group(3), m.group(4)
            if first_ts is None:
                first_ts = ts
            last_ts = ts
            line_counts[lvl] = line_counts.get(lvl, 0) + 1

            if lvl == "ERR":
                error_events.append((ts, msg[:200]))
            elif lvl == "WRN":
                warning_events.append((ts, msg[:200]))

            if "JetStream cluster bootstrapping" in msg:
                cluster_started = True
            if "JetStream cluster new metadata leader" in msg:
                cluster_leader = msg.split("leader:")[-1].strip()[:60]
            if "JetStream cluster new consumer leader" in msg:
                consumer_leaders.append(msg[msg.find("'$G"):].strip("'").strip()[:100])

            sm = FS_STATE.search(msg)
            if sm:
                name, msgs, byt = sm.group(1), int(sm.group(2)), int(sm.group(3))
                existing = streams.get(name, {})
                if msgs >= existing.get("msgs", 0):
                    streams[name] = {"name": name, "msgs": msgs, "bytes": byt, "ts": ts}
        if progress is not None:
            progress.complete_file(progress_name, _fi, _fp.name)

    ipfix_stream = streams.get("IPFIX-COLLECTOR-1") or streams.get("IPFIX-COLLECTOR") or {}
    active_streams = sorted(
        [v for k, v in streams.items() if not k.startswith("_meta_") and v.get("msgs", 0) > 0],
        key=lambda x: x.get("msgs", 0), reverse=True,
    )

    in_window_errors = [(ts, m) for ts, m in error_events if _in_window(ts)]
    in_window_warnings = [(ts, m) for ts, m in warning_events if _in_window(ts)]
    errors_in_window = len(in_window_errors)
    warnings_in_window = len(in_window_warnings)

    # Active health uses in-window only; totals retained for historical accordion.
    active_err_msgs = [m for _, m in in_window_errors]
    all_err_msgs = [m for _, m in error_events]
    all_warn_msgs = [m for _, m in warning_events]

    route_errors = sum(1 for e in active_err_msgs if "route" in e.lower())
    dns_failures = sum(1 for e in active_err_msgs if "no such host" in e.lower() or "lookup" in e.lower())
    i_o_timeout_errors = sum(1 for e in active_err_msgs if "i/o timeout" in e.lower())
    route_errors_all = sum(1 for e in all_err_msgs if "route" in e.lower())
    dns_failures_all = sum(1 for e in all_err_msgs if "no such host" in e.lower() or "lookup" in e.lower())

    consumer_offline = (
        any("consumer is offline" in e.lower() for e in active_err_msgs + [m for _, m in in_window_warnings])
    )
    ipfix_consumer_leader_changes = sum(1 for cl in consumer_leaders if "IPFIX-COLLECTOR-1" in cl)

    # Strict in-window display when a window is set — never dump historical on empty window.
    if run_window:
        display_error_events = in_window_errors[-50:]
        display_warning_events = [
            (ts, m) for ts, m in in_window_warnings if "Plaintext" not in m
        ][-50:]
    else:
        display_error_events = error_events[-50:]
        display_warning_events = [
            (ts, m) for ts, m in warning_events if "Plaintext" not in m
        ][-50:]

    total_stream_msgs = sum(s.get("msgs", 0) for s in streams.values())
    total_stream_bytes = sum(s.get("bytes", 0) for s in streams.values())

    nats_issues: list[str] = []
    if dns_failures > 0:
        nats_issues.append(
            f"NATS cluster routing broken: DNS lookup failed for {dns_failures} peer node(s) — inter-node routing unavailable"
        )
    elif route_errors > 0:
        nats_issues.append(f"NATS routing errors (transient): {route_errors}")
    if i_o_timeout_errors > 0:
        nats_issues.append(f"NATS I/O timeout errors: {i_o_timeout_errors} — network partition or slowness detected")

    error_entries = []
    for i, (ts, err) in enumerate(display_error_events, 1):
        error_entries.append({
            "line": i,
            "level": "ERROR",
            "timestamp": _normalize_nats_ts(ts),
            "msg": err,
            "category": _categorize_nats_error(err),
        })

    warning_entries = []
    for i, (ts, warn) in enumerate(display_warning_events, 1):
        warning_entries.append({
            "line": i,
            "level": "WARN",
            "timestamp": _normalize_nats_ts(ts),
            "msg": warn,
            "category": _categorize_nats_error(warn),
        })

    out_of_window_error_samples = [
        {"timestamp": _normalize_nats_ts(ts), "msg": m}
        for ts, m in error_events
        if not _in_window(ts)
    ][-10:]

    return {
        "available": True,
        "first_ts": first_ts,
        "last_ts": last_ts,
        "line_counts": line_counts,
        "total_lines": sum(line_counts.values()),
        "errors": [m for _, m in display_error_events],
        "warnings": [m for _, m in display_warning_events],
        "errors_in_window": errors_in_window if run_window else len(error_events),
        "warnings_in_window": warnings_in_window if run_window else len(
            [m for _, m in warning_events if "Plaintext" not in m]
        ),
        "total_errors": len(error_events),
        "total_warnings": len(warning_events),
        "out_of_window_error_samples": out_of_window_error_samples,
        "run_window_start": _win_start or None,
        "run_window_end": _win_end or None,
        "error_entries": error_entries,
        "warning_entries": warning_entries,
        "cluster_started": cluster_started,
        "cluster_leader": cluster_leader,
        "streams": streams,
        "active_streams": active_streams[:15],
        "total_streams": len(streams),
        "total_stream_msgs": total_stream_msgs,
        "total_stream_bytes": total_stream_bytes,
        "ipfix_stream": ipfix_stream,
        "ipfix_stream_msgs": ipfix_stream.get("msgs", 0),
        "ipfix_stream_bytes": ipfix_stream.get("bytes", 0),
        "consumer_leaders": consumer_leaders[:20],
        "route_errors": route_errors,
        "dns_failures": dns_failures,
        "route_errors_all": route_errors_all,
        "dns_failures_all": dns_failures_all,
        "i_o_timeout_errors": i_o_timeout_errors,
        "consumer_offline": consumer_offline,
        "ipfix_consumer_leader_changes": ipfix_consumer_leader_changes,
        "issues": nats_issues,
        # Populated later by query_nats_ipfix_consumer when kubeconfig is available.
        "consumer_num_pending": None,
        "consumer_num_ack_pending": None,
        "consumer_info_source": None,
    }


def query_nats_ipfix_consumer(
    kubeconfig: Path,
    stream: str = "IPFIX-COLLECTOR-1",
    consumer: str = "IPFIXConsumer1",
    namespace: str = "ntnx-ncm-datastore",
) -> dict:
    """Best-effort live consumer lag via ``nats consumer info`` in nats-box.

    Returns keys ``consumer_num_pending``, ``consumer_num_ack_pending``,
    ``consumer_info_source``, and optional ``error``. Never raises.
    """
    empty = {
        "consumer_num_pending": None,
        "consumer_num_ack_pending": None,
        "consumer_info_source": None,
        "error": None,
    }
    if not kubeconfig or not Path(kubeconfig).is_file():
        empty["error"] = "kubeconfig missing"
        return empty

    kc = str(kubeconfig)

    def _kubectl(*args: str, timeout: int = 45) -> subprocess.CompletedProcess:
        return subprocess.run(
            ["kubectl", "--kubeconfig", kc, *args],
            capture_output=True, text=True, timeout=timeout, check=False,
        )

    try:
        # Prefer an already-running nats-box / cpaas-nats-box pod (do not scale).
        pods = _kubectl(
            "get", "pods", "-n", namespace, "-o",
            "jsonpath={.items[*].metadata.name}",
            timeout=30,
        )
        if pods.returncode != 0:
            empty["error"] = (pods.stderr or "kubectl get pods failed")[:200]
            return empty
        names = [p for p in (pods.stdout or "").split() if p]
        box_pods = [p for p in names if "nats-box" in p.lower()]
        if not box_pods:
            box_pods = [p for p in names if re.search(r"cpaas-nats-\d", p)]
        if not box_pods:
            empty["error"] = "no nats-box / cpaas-nats pod found"
            return empty
        pod = box_pods[0]

        # Try JSON first, then plain text.
        for use_json in (True, False):
            cmd = ["exec", "-n", namespace, pod, "--",
                   "nats", "consumer", "info", stream, consumer]
            if use_json:
                cmd.append("--json")
            result = _kubectl(*cmd, timeout=60)
            if result.returncode != 0:
                continue
            out = (result.stdout or "").strip()
            if not out:
                continue

            num_pending = None
            num_ack = None
            if use_json:
                try:
                    data = json.loads(out)
                    # nats CLI JSON shapes vary by version.
                    state = data.get("state") if isinstance(data.get("state"), dict) else {}
                    num_pending = (
                        data.get("num_pending")
                        if data.get("num_pending") is not None
                        else data.get("NumPending")
                        if data.get("NumPending") is not None
                        else state.get("num_pending")
                        if state.get("num_pending") is not None
                        else state.get("pending")
                    )
                    num_ack = (
                        data.get("num_ack_pending")
                        if data.get("num_ack_pending") is not None
                        else data.get("NumAckPending")
                        if data.get("NumAckPending") is not None
                        else data.get("ack_pending")
                        if data.get("ack_pending") is not None
                        else state.get("num_ack_pending")
                    )
                except json.JSONDecodeError:
                    continue
            else:
                # Text: "Num Pending: 12" / "Unprocessed Messages: 12" / "Ack Floor"...
                m_pend = re.search(
                    r"(?:Num Pending|Unprocessed Messages|Num Pending Messages)\s*[:=]\s*([\d,]+)",
                    out, re.I,
                )
                m_ack = re.search(
                    r"(?:Num Ack Pending|Ack Pending)\s*[:=]\s*([\d,]+)",
                    out, re.I,
                )
                if m_pend:
                    num_pending = int(m_pend.group(1).replace(",", ""))
                if m_ack:
                    num_ack = int(m_ack.group(1).replace(",", ""))

            if num_pending is not None or num_ack is not None:
                return {
                    "consumer_num_pending": int(num_pending or 0),
                    "consumer_num_ack_pending": int(num_ack or 0),
                    "consumer_info_source": f"kubectl exec {pod} — nats consumer info",
                    "error": None,
                    "raw_preview": out[:400],
                }

        empty["error"] = "nats consumer info returned no parseable pending fields"
        return empty
    except subprocess.TimeoutExpired:
        empty["error"] = "timeout querying nats consumer info"
        return empty
    except Exception as exc:  # noqa: BLE001 — best-effort probe
        empty["error"] = str(exc)[:200]
        return empty


def _categorize_ndp_error(msg: str) -> str:
    """Categorize NDP errors into groups for better reporting."""
    msg_lower = msg.lower()
    if "message terminated" in msg_lower:
        return "Message Termination"
    if "subscription" in msg_lower and "fail" in msg_lower:
        return "Subscription Failure"
    if "consumer" in msg_lower and "offline" in msg_lower:
        return "Consumer Offline"
    if "no responders" in msg_lower:
        return "No Responders"
    if "enrichment" in msg_lower or "agent" in msg_lower:
        return "Enrichment/Agent"
    if "watch" in msg_lower:
        return "Watch Events"
    if "worker" in msg_lower:
        return "Worker"
    return "Other"


def parse_data_processor_log(
    path: "Path | list[Path]",
    run_window: "tuple[str, str] | None" = None,
    progress: "ProcessingProgress | None" = None,
    progress_name: str = "ndp",
) -> dict:
    """
    Parse the ncm-network-log-data-processor structured JSON log.
    Extracts pipeline config, subscription details, worker stats, errors,
    and detailed Message Terminated error breakdown.

    *path* may be a single ``Path`` or a list of ``Path`` objects (one per replica).

    *run_window* is an optional ``(start_ts, end_ts)`` tuple of ISO-8601 UTC strings
    taken from the Network Log Receiver's log window.  When supplied, per-message
    counters (``msg_terminated``, error codes, termination events, subscription
    failure retries) are restricted to log lines whose timestamp falls within that
    window, preventing stale events from earlier runs from polluting the report.
    """
    import re as _re
    K8S = _re.compile(r'^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d+Z\s+')
    ANSI = _re.compile(r'\x1b\[[0-9;]*m')

    # ── Run-window helper ────────────────────────────────────────────────────
    _win_start, _win_end = (run_window or ("", ""))

    def _in_window(ts: str) -> bool:
        """Return True if ts falls within [_win_start, _win_end] (inclusive)."""
        if not run_window or not ts:
            return True
        if _win_start and ts < _win_start:
            return False
        if _win_end and ts > _win_end:
            return False
        return True

    paths = _existing_files(path)
    if not paths:
        return {"available": False}

    pipeline_name: str | None = None
    stream_name: str | None = None
    consumer_name: str | None = None
    subject: str | None = None
    batch_size: int | None = None
    worker_count: int | None = None
    errors: list[str] = []
    warnings: list[str] = []
    errors_in_window = 0
    warnings_in_window = 0
    error_entries: list[dict] = []  # Full error entries with ts, msg, error field
    warning_entries: list[dict] = []
    seen_errors: dict[str, int] = {}  # Track unique errors: key -> count
    seen_warnings: dict[str, int] = {}
    msg_terminated = 0
    watch_events = 0
    pipeline_started = False
    workers_started = False
    subscription_added = False
    first_ts: str | None = None
    last_ts: str | None = None

    # NDP subscription failure tracking
    subscription_failures = 0
    consumer_offline_retries = 0
    no_responders_errors = 0
    nats_pull_errors = 0  # "Unexpected error pulling from NATS"
    nats_dispatch_errors = 0  # "Error getting and dispatching messages"
    
    # Message processing tracking
    watch_callbacks_processed = 0  # Actual processing events
    entity_updates = 0
    
    # Detailed termination error tracking
    error_codes: dict[str, int] = {}
    agent_ids: dict[str, int] = {}
    termination_events: list[dict] = []   # {ts, code, agent_id, error_msg}
    msg_terminated_outside_window = 0     # stale events from earlier runs

    for _fi, _fp in enumerate(paths, 1):
      if progress is not None:
          progress.start_file(progress_name, _fi, _fp.name)
      for line in _iter_log_lines(_fp):
            raw = line.strip()
            if not raw:
                continue
            text = ANSI.sub("", raw)
            if not text.startswith("{"):
                text = K8S.sub("", text)
            if not text.startswith("{"):
                continue
            try:
                d = json.loads(text)
            except json.JSONDecodeError:
                continue

            ts = str(d.get("ts") or d.get("timestamp") or "")
            if ts and first_ts is None:
                first_ts = ts
            if ts:
                last_ts = ts

            msg = str(d.get("msg", ""))
            lvl_raw = str(d.get("level", ""))
            # Strip ANSI color codes from level field
            lvl = ANSI.sub("", lvl_raw).lower().strip()
            in_win = _in_window(ts)
            
            # Extract error details for deduplication
            error_field = str(d.get("error", ""))
            
            if lvl in ("error", "err"):
                # Create unique key from msg + first 200 chars of error field
                error_key = msg + "|" + error_field[:200]
                
                if error_key not in seen_errors:
                    # First occurrence - store full error
                    seen_errors[error_key] = 1
                    full_msg = msg
                    if error_field:
                        # Include error code and agentID if present
                        import re as _re2
                        code_match = _re2.search(r'Code:\s*(\w+)', error_field)
                        agent_match = _re2.search(r'agentID\s+([a-f0-9\-]{36})', error_field)
                        summary = []
                        if code_match:
                            summary.append(f"Code: {code_match.group(1)}")
                        if agent_match:
                            summary.append(f"agentID: {agent_match.group(1)}")
                        if summary:
                            full_msg += f" ({', '.join(summary)})"
                    errors.append(full_msg)
                    # UI error list must respect the analyse window (e.g. Last 1h).
                    if in_win:
                        error_entries.append({
                            "ts": ts, "timestamp": ts, "msg": msg,
                            "error": error_field[:500], "full": True,
                            "category": _categorize_ndp_error(msg),
                        })
                else:
                    # Subsequent occurrence - store abbreviated
                    seen_errors[error_key] += 1
                    count = seen_errors[error_key]
                    errors.append(f"{msg} (×{count})")
                    if in_win:
                        error_entries.append({
                            "ts": ts, "timestamp": ts, "msg": msg,
                            "error": error_field[:100], "full": False, "count": count,
                            "category": _categorize_ndp_error(msg),
                        })
                
                if in_win:
                    errors_in_window += 1
                    
            elif lvl in ("warn", "warning"):
                # Same deduplication logic for warnings
                warn_key = msg + "|" + error_field[:200]
                
                if warn_key not in seen_warnings:
                    seen_warnings[warn_key] = 1
                    warnings.append(msg)
                    if in_win:
                        warning_entries.append({
                            "ts": ts, "timestamp": ts, "msg": msg, "full": True,
                            "category": _categorize_ndp_error(msg),
                        })
                else:
                    seen_warnings[warn_key] += 1
                    count = seen_warnings[warn_key]
                    warnings.append(f"{msg} (×{count})")
                    if in_win:
                        warning_entries.append({
                            "ts": ts, "timestamp": ts, "msg": msg, "full": False,
                            "count": count, "category": _categorize_ndp_error(msg),
                        })
                
                if in_win:
                    warnings_in_window += 1

            # Per-message event counters — only counted within the run window
            # so that stale events from earlier runs don't pollute the report.
            if in_win:
                # NATS connection/fetch failures
                if "Unexpected error pulling from NATS" in msg:
                    nats_pull_errors += 1
                if "Error getting and dispatching messages" in msg:
                    nats_dispatch_errors += 1
                if "consumer is offline" in str(d.get("error", "")).lower():
                    consumer_offline_retries += 1
                if ("no responders available" in str(d.get("error", "")).lower()
                        or "no responders available" in msg.lower()):
                    no_responders_errors += 1
                if "Failed to create subscription" in msg:
                    subscription_failures += 1
                
                # Successful processing events
                if "Watch callback processed" in msg:
                    watch_callbacks_processed += 1
                if "Entity watch fired kEntityUpdate" in msg:
                    entity_updates += 1

                if "Message Terminated" in msg:
                    msg_terminated += 1
                    err_text = str(d.get("error", ""))
                    # Extract error code
                    mc = _re.search(r'Code:\s*(\w+)\s*\(\d+\)', err_text)
                    code = mc.group(1) if mc else "Unknown"
                    # Extract agent ID
                    ma = _re.search(r'agentID\s+([a-f0-9\-]{36})', err_text)
                    agent_id = ma.group(1) if ma else ""
                    error_codes[code] = error_codes.get(code, 0) + 1
                    if agent_id:
                        agent_ids[agent_id] = agent_ids.get(agent_id, 0) + 1
                    # Store compact event (limit to 200 for JSON size)
                    if len(termination_events) < 200:
                        termination_events.append({
                            "ts": ts,
                            "code": code,
                            "agent_id": agent_id,
                            "error": err_text[:120],
                        })
            elif "Message Terminated" in msg:
                # Count but don't include in error_codes/termination_events
                msg_terminated_outside_window += 1
            elif "watch" in msg.lower():
                watch_events += 1

            if "Registering pipeline with fanout" in msg or "Successfully created pipeline" in msg:
                pipeline_started = True
                if not pipeline_name and ":" in msg:
                    pipeline_name = str(d.get("type") or "")

            if "All workers started successfully" in msg or "Successfully started workers" in msg:
                workers_started = True
                if not worker_count:
                    wc = d.get("worker-count") or d.get("worker_count")
                    if wc:
                        worker_count = int(wc)

            if "Added subscription to the worker" in msg:
                subscription_added = True

            if "Registering data source" in msg:
                rc = d.get("receiver-config") or {}
                if isinstance(rc, dict):
                    for cfg in rc.get("configs", []):
                        for shard in cfg.get("shards", []):
                            stream_name = stream_name or shard.get("stream-name")
                            consumer_name = consumer_name or shard.get("consumer-name")
                            subject = subject or shard.get("subjects")
                            batch_size = batch_size or shard.get("batch-size")

            if "Assigning shard to the worker" in msg:
                si = str(d.get("shard-info", ""))
                m2 = _re.search(r'streamName: (\S+),', si)
                if m2 and not stream_name: stream_name = m2.group(1)
                m3 = _re.search(r'consumerName: (\S+),', si)
                if m3 and not consumer_name: consumer_name = m3.group(1)
                m4 = _re.search(r'subjectName: (\S+),', si)
                if m4 and not subject: subject = m4.group(1)

            if "nx-network-log-pipeline" in msg and not pipeline_name:
                pipeline_name = "nx-network-log-pipeline"

      if progress is not None:
          progress.complete_file(progress_name, _fi, _fp.name)

    # Compute termination event rate (events per hour)
    termination_rate_per_hour: float | None = None
    if len(termination_events) >= 2:
        try:
            from datetime import datetime, timezone
            t0 = datetime.fromisoformat(termination_events[0]["ts"].replace("Z","")).replace(tzinfo=timezone.utc)
            t1 = datetime.fromisoformat(termination_events[-1]["ts"].replace("Z","")).replace(tzinfo=timezone.utc)
            span_hours = (t1 - t0).total_seconds() / 3600.0
            if span_hours > 0:
                termination_rate_per_hour = round(len(termination_events) / span_hours, 1)
        except Exception:
            pass

    dominant_error = max(error_codes, key=lambda k: error_codes[k]) if error_codes else None

    # Per-replica subscription tracking
    subscribed_replicas = 0
    total_replicas = 0
    for p in paths:
        if not (p and p.is_file()):
            continue
        total_replicas += 1
        had_subscription = False
        for line in p.open(errors="replace"):
            if "Added subscription to the worker" in line:
                had_subscription = True
                break
        if had_subscription:
            subscribed_replicas += 1

    # error_entries / warning_entries are built only for in-window events above.
    # Do NOT fall back to dumping the full historical errors list with last_ts —
    # that made "Last 1h" UIs show Dec-old watch errors stamped with "now".
    
    # Calculate effective consumption
    # If there are NATS pull errors, it means no messages were consumed
    effective_consumed = 0 if nats_pull_errors > 0 else watch_callbacks_processed
    
    issues = []
    if not pipeline_started:
        issues.append("Pipeline did not start successfully")
    if not subscription_added:
        issues.append("No NATS subscription was created")
    if nats_pull_errors > 0:
        issues.append(
            f"NATS connection failure: {nats_pull_errors} pull errors "
            f"({no_responders_errors} 'no responders' errors) — 0 messages consumed"
        )
    if error_codes:
        top_code = dominant_error or "Unknown"
        issues.append(f"ALL {msg_terminated} messages failed: {top_code} — messages are being dropped")
    if subscription_failures > 0:
        issues.append(f"{subscription_failures} subscription attempt(s) failed (consumer offline)")
    if no_responders_errors > 0 and nats_pull_errors == 0:
        issues.append(f"One or more NDP replicas cannot reach NATS: {no_responders_errors} 'no responders' errors")
    if total_replicas > 0 and subscribed_replicas < total_replicas:
        issues.append(f"Only {subscribed_replicas}/{total_replicas} replicas subscribed to NATS")
    if watch_callbacks_processed > 0:
        issues.append(f"Successfully processed {watch_callbacks_processed} watch callbacks")
    if warnings:
        issues.extend([f"Warning: {w}" for w in warnings[:3]])

    return {
        "available": True,
        "first_ts": first_ts,
        "last_ts": last_ts,
        "pipeline_name": pipeline_name or "nx-network-log-pipeline",
        "stream_name": stream_name,
        "consumer_name": consumer_name,
        "subject": subject,
        "batch_size": batch_size,
        "worker_count": worker_count,
        "pipeline_started": pipeline_started,
        "workers_started": workers_started,
        "subscription_added": subscription_added,
        "msg_terminated": msg_terminated,
        "msg_terminated_outside_window": msg_terminated_outside_window,
        "run_window_start": _win_start or None,
        "run_window_end": _win_end or None,
        "watch_events": watch_events,
        # Message processing metrics
        "nats_pull_errors": nats_pull_errors,
        "nats_dispatch_errors": nats_dispatch_errors,
        "watch_callbacks_processed": watch_callbacks_processed,
        "entity_updates": entity_updates,
        "effective_consumed": effective_consumed,
        # Detailed error breakdown
        "error_codes": error_codes,
        "dominant_error_code": dominant_error,
        "unique_failing_agent_ids": len(agent_ids),
        "failing_agent_ids": dict(list(agent_ids.items())[:10]),
        "termination_events": termination_events[:50],  # first 50 for timeline
        "termination_rate_per_hour": termination_rate_per_hour,
        "all_messages_dropped": msg_terminated > 0 and sum(error_codes.values()) == msg_terminated,
        "subscription_failures": subscription_failures,
        "consumer_offline_retries": consumer_offline_retries,
        "no_responders_errors": no_responders_errors,
        "subscribed_replicas": subscribed_replicas,
        "total_replicas": total_replicas,
        "errors": errors[:20],  # Only first 20 unique errors for summary
        "warnings": warnings[:20],
        "errors_in_window": errors_in_window,
        "warnings_in_window": warnings_in_window,
        "total_errors": len(errors),
        "total_warnings": len(warnings),
        "error_entries": error_entries[:100],  # Full entries for UI
        "warning_entries": warning_entries[:100],
        "issues": issues,
    }


def _categorize_diis_error(msg: str) -> str:
    """Categorize DIIS errors into groups for better reporting."""
    msg_lower = msg.lower()
    if "clickhouse" in msg_lower or "ch" in msg_lower:
        return "ClickHouse"
    if "insert" in msg_lower:
        return "Insert"
    if "grpc" in msg_lower or "rpc" in msg_lower:
        return "gRPC"
    if "nats" in msg_lower or "consume" in msg_lower:
        return "NATS/Consumer"
    if "batch" in msg_lower:
        return "Batch Processing"
    if "connection" in msg_lower or "alive" in msg_lower:
        return "Connection"
    return "Other"


def parse_diis_log(
    path: "Path | list[Path]",
    run_window: "tuple[str, str] | None" = None,
    progress: "ProcessingProgress | None" = None,
    progress_name: str = "diis",
) -> dict:
    """
    Parse the DIIS log (mixed glog + zap/logrus format).
    Extracts ClickHouse config, insert events, gRPC server info, errors,
    and CH connection gauge time series.

    *path* may be a single ``Path`` or a list of ``Path`` objects (one per replica).
    
    *run_window* is an optional ``(start_ts, end_ts)`` tuple of ISO-8601 UTC strings
    taken from the Network Log Receiver's log window. When supplied, errors and warnings
    are filtered to only include events within this time window.
    """
    import re as _re
    ANSI = _re.compile(r'\x1b\[[0-9;]*m')
    GLOG = _re.compile(r'^([IWEF])(\d{4}) (\d{2}:\d{2}:\d{2}\.\d+)\s+\d+\s+\S+:\d+\]\s*(.*)')
    TAB_ZAP = _re.compile(r'^(\d{4}-\d{2}-\d{2}T[\d:.]+Z)\t(\w+)\t(\S+)\t([^\t]+)(.*)')
    LOGRUS = _re.compile(r'time="([^"]+)" level=(\w+) msg="([^"]+)"')
    
    # ── Run-window helper ────────────────────────────────────────────────────
    _win_start, _win_end = (run_window or ("", ""))
    
    def _normalize_ts(ts: str) -> str:
        """Normalize timestamp for comparison (handle Z vs +00:00 suffix)."""
        if not ts:
            return ts
        return ts.replace("Z", "+00:00") if ts.endswith("Z") else ts
    
    def _in_window(ts: str) -> bool:
        """Return True if ts falls within [_win_start, _win_end] (inclusive)."""
        if not run_window or not ts:
            return True
        ts_norm = _normalize_ts(ts)
        win_start_norm = _normalize_ts(_win_start)
        win_end_norm = _normalize_ts(_win_end)
        if win_start_norm and ts_norm < win_start_norm:
            return False
        if win_end_norm and ts_norm > win_end_norm:
            return False
        return True

    paths = _existing_files(path)
    if not paths:
        return {"available": False}

    errors: list[str] = []
    warnings: list[str] = []
    errors_in_window = 0
    warnings_in_window = 0
    ch_table: str | None = None
    ch_inserts = 0
    ch_errors = 0
    grpc_port: str | None = None
    nats_consume_events = 0
    gauge_updates = 0
    service_started = False
    first_ts: str | None = None
    last_ts: str | None = None
    total_lines = 0

    # DIIS-specific ingestion tracking
    batches_created = 0
    batches_prepared = 0
    metrics_completed = 0
    per_flow_byte_missing = 0
    ch_not_alive_count = 0
    
    # Ingestion failure tracking
    ingestion_failures = 0
    ingestion_failure_flows = 0
    retriable_errors = 0

    # CH connection gauge time series (downsampled to at most 200 points)
    ch_open_series: list[dict] = []     # {ts, value}
    ch_idle_series: list[dict] = []
    _ch_sample_interval = 60           # sample at most once per minute
    _ch_last_ts: str | None = None

    # Rate limiter config
    rate_limits: dict[str, dict] = {}

    for _fi, _fp in enumerate(paths, 1):
      if progress is not None:
          progress.start_file(progress_name, _fi, _fp.name)
      for line in _iter_log_lines(_fp):
            raw = ANSI.sub("", line.strip())
            if not raw:
                continue
            total_lines += 1

            ts: str | None = None
            lvl = "info"
            msg = ""

            mg = GLOG.match(raw)
            if mg:
                lvl_char = mg.group(1)
                ts = f"2026-{mg.group(2)[:2]}-{mg.group(2)[2:]}T{mg.group(3)}"
                msg = mg.group(4)
                lvl = {"I": "info", "W": "warn", "E": "error", "F": "fatal"}.get(lvl_char, "info")
            else:
                mz = TAB_ZAP.match(raw)
                if mz:
                    ts = mz.group(1)
                    lvl = mz.group(2).lower()
                    msg = mz.group(4).strip()
                    tail = mz.group(5).strip()

                    # Gauge metric parsing
                    if msg == "Updating gauge for metric" and tail.startswith("{"):
                        try:
                            gd = json.loads(tail)
                            metric_name = gd.get("metric", "")
                            metric_val = int(gd.get("value", 0))
                            gauge_updates += 1
                            # Downsample: keep one point per interval per metric
                            if ts != _ch_last_ts:
                                _ch_last_ts = ts
                                if "open" in metric_name:
                                    if len(ch_open_series) < 200:
                                        ch_open_series.append({"ts": ts, "v": metric_val})
                                elif "idle" in metric_name:
                                    if len(ch_idle_series) < 200:
                                        ch_idle_series.append({"ts": ts, "v": metric_val})
                        except Exception:
                            pass
                        continue  # don't process further

                    # Rate limiter registration
                    if "Registering rate limiter" in msg and tail.startswith("{"):
                        try:
                            rl = json.loads(tail)
                            method = rl.get("method", "")
                            cfg = rl.get("config", {})
                            if method and isinstance(cfg, dict):
                                # get the "Medium" tier count as representative
                                med = cfg.get("Medium", cfg.get("Small", {}))
                                rate_limits[method] = {
                                    "count": med.get("Count", 0) if isinstance(med, dict) else 0,
                                    "unit": med.get("TimeUnit", "") if isinstance(med, dict) else "",
                                }
                        except Exception:
                            pass

                    # Extract CH table from 'Created new ingestion batch' tail JSON
                    if msg == "Created new ingestion batch" and tail.startswith("{"):
                        try:
                            tbl_d = json.loads(tail)
                            tbl = tbl_d.get("table", "")
                            if "ncm.nx_ipfix" in tbl and not ch_table:
                                ch_table = tbl
                        except Exception:
                            pass
                else:
                    ml = LOGRUS.match(raw)
                    if ml:
                        ts = ml.group(1)
                        lvl = ml.group(2).lower()
                        msg = ml.group(3)
                    else:
                        continue

            if ts and first_ts is None:
                first_ts = ts
            if ts:
                last_ts = ts

            if lvl in ("error", "err"):
                errors.append(msg[:120])
                if _in_window(ts):
                    errors_in_window += 1
                if "clickhouse" in msg.lower() or "insert" in msg.lower():
                    ch_errors += 1
                
                # Track ingestion failures with flow counts
                if "ingestion failed for some data points" in msg.lower():
                    ingestion_failures += 1
                    # Count flows in the payload (resource_metrics occurrences)
                    flows_in_batch = raw.count('resource_metrics:{')
                    ingestion_failure_flows += flows_in_batch
                    # Check if retriable
                    if "retriable error" in raw.lower():
                        retriable_errors += 1
            elif lvl in ("warn", "warning"):
                warnings.append(msg[:120])
                if _in_window(ts):
                    warnings_in_window += 1

            lmsg = msg.lower()
            if "gauge" in lmsg:
                gauge_updates += 1
            if "clickhouse table config" in lmsg:
                m2 = _re.search(r'"(ncm\.\w+)"', raw)
                if m2 and not ch_table:
                    ch_table = m2.group(1)
            if "Created new ingestion batch" in msg:
                batches_created += 1
            if "Prepared clickhouse batches" in msg:
                batches_prepared += 1
            if "Metrics ingestion completed" in msg:
                metrics_completed += 1
            if "PerFlowByte datapoints not found" in msg:
                per_flow_byte_missing += 1
            if "Clickhouse server is not alive" in msg:
                ch_not_alive_count += 1
            if "nats" in lmsg or ("consume" in lmsg and "jetstream" in lmsg):
                nats_consume_events += 1
            if "starting" in lmsg and ("server" in lmsg or "http" in lmsg or "grpc" in lmsg):
                service_started = True
                if not grpc_port:
                    m3 = _re.search(r':(\d+)', msg)
                    if m3:
                        grpc_port = m3.group(1)

      if progress is not None:
          progress.complete_file(progress_name, _fi, _fp.name)

    # Compute max CH connections from series
    ch_max_open = max((p["v"] for p in ch_open_series), default=0)
    ch_max_idle = max((p["v"] for p in ch_idle_series), default=0)
    
    # Filter errors/warnings for display (only show those in window if window is specified)
    if run_window:
        display_errors = errors[-50:] if errors_in_window == 0 else errors[-min(errors_in_window, 50):]
        display_warnings = warnings[-50:] if warnings_in_window == 0 else warnings[-min(warnings_in_window, 50):]
    else:
        display_errors = errors
        display_warnings = warnings

    # Create structured error entries for detailed reporting (use display_errors)
    error_entries = []
    for i, err in enumerate(display_errors[:50], 1):  # limit to 50 most recent
        error_entries.append({
            "line": i,
            "level": "ERROR",
            "timestamp": last_ts or "",
            "msg": err,
            "category": _categorize_diis_error(err),
        })
    
    warning_entries = []
    for i, warn in enumerate(display_warnings[:50], 1):
        warning_entries.append({
            "line": i,
            "level": "WARN",
            "timestamp": last_ts or "",
            "msg": warn,
            "category": _categorize_diis_error(warn),
        })
    
    issues: list[str] = []
    if ch_errors:
        issues.append(f"ClickHouse insert errors: {ch_errors}")
    if not service_started:
        issues.append("DIIS server may not have started")
    if ch_max_open == 0 and len(ch_open_series) > 0:
        issues.append("ClickHouse connection pool has 0 open connections throughout the log")
    if ch_not_alive_count > 0:
        issues.append(f"ClickHouse readiness check failed {ch_not_alive_count} time(s)")

    return {
        "available": True,
        "first_ts": first_ts,
        "last_ts": last_ts,
        "total_lines": total_lines,
        "ch_table": ch_table,
        "ch_inserts": metrics_completed,
        "ch_errors": ch_errors,
        "grpc_port": grpc_port,
        "nats_consume_events": nats_consume_events,
        "gauge_updates": gauge_updates,
        "service_started": service_started,
        "ch_max_open_connections": ch_max_open,
        "ch_max_idle_connections": ch_max_idle,
        "ch_open_series": ch_open_series[::max(1, len(ch_open_series)//60)],  # downsample to ~60 pts
        "ch_idle_series": ch_idle_series[::max(1, len(ch_idle_series)//60)],
        "rate_limits": rate_limits,
        "batches_created": batches_created,
        "batches_prepared": batches_prepared,
        "metrics_completed": metrics_completed,
        "per_flow_byte_missing": per_flow_byte_missing,
        "ch_not_alive_count": ch_not_alive_count,
        "ingestion_failures": ingestion_failures,
        "ingestion_failure_flows": ingestion_failure_flows,
        "retriable_errors": retriable_errors,
        "errors": display_errors[:20],  # Only errors in window
        "warnings": display_warnings[:20],
        "errors_in_window": errors_in_window if run_window else len(errors),
        "warnings_in_window": warnings_in_window if run_window else len(warnings),
        "total_errors": len(errors),  # All time count
        "total_warnings": len(warnings),  # All time count
        "run_window_start": _win_start or None,
        "run_window_end": _win_end or None,
        "error_entries": error_entries,
        "warning_entries": warning_entries,
        "issues": issues,
    }


# ─── Pipeline metric helpers ────────────────────────────────────────────────

def _build_e2e_latency(totals: dict, dp_result: dict | None, ch_inserts: int) -> dict:
    """Compute end-to-end latency metrics from available log data."""
    recv_lag = totals.get("publish_lag_ms_summary", {})
    # Compute average interval between NDP termination events (proxy for processing rate)
    term_events = (dp_result or {}).get("termination_events", [])
    ndp_avg_interval_sec: float | None = None
    if len(term_events) >= 2:
        from datetime import datetime, timezone as _tz
        try:
            times = []
            for ev in term_events[:50]:
                ts = ev.get("ts", "")
                if ts:
                    t = datetime.fromisoformat(ts.replace("Z", "")).replace(tzinfo=_tz.utc)
                    times.append(t)
            if len(times) >= 2:
                span = (times[-1] - times[0]).total_seconds()
                ndp_avg_interval_sec = round(span / (len(times) - 1), 1)
        except Exception:
            pass

    # Estimated full E2E: recv_lag + NATS transit (~negligible) + NDP processing (~interval/5 estimate)
    p50_ms = recv_lag.get("median")
    p95_ms = recv_lag.get("p95")
    p99_ms = recv_lag.get("p99")
    return {
        "recv_to_nats_ms": {
            "min": recv_lag.get("min"),
            "p50": p50_ms,
            "p95": p95_ms,
            "p99": p99_ms,
            "max": recv_lag.get("max"),
        },
        "ndp_avg_processing_interval_sec": ndp_avg_interval_sec,
        "full_e2e_available": ch_inserts > 0,
        "note": (
            "Full E2E latency (PE → ClickHouse) requires successful CH inserts. "
            "Showing Receiver → NATS publish lag only."
            if ch_inserts == 0 else None
        ),
    }


def _build_backpressure(
    recv_batches: int, recv_pub: int,
    nats_msgs: int,
    dp_msg_term: int, dp_all_drop: bool, dp_err_codes: dict,
    ch_max_open: int, ch_inserts: int,
    diis_result: dict | None,
    consumer_lag: "int | None" = None,
    consumer_lag_known: bool = False,
    nats_pending_warn: int = 10,
    dp_watch_callbacks: int = 0,
    dp_nats_errors: int = 0,
) -> dict:
    """Build per-component backpressure / health indicator objects.

    NATS health uses *consumer* lag (ack_pending + unprocessed), not retained
    stream message count. DIIS open-connection gauge is not treated as an
    error when ClickHouse inserts succeeded in-window.
    """
    recv_ratio = recv_pub / recv_batches if recv_batches else 1.0
    ndp_success = 0 if dp_all_drop else (
        (dp_msg_term - sum(dp_err_codes.values())) / dp_msg_term if dp_msg_term else 1.0
    )

    def _status(val: float, ok_thresh: float, warn_thresh: float, higher_is_better: bool = True) -> str:
        if higher_is_better:
            return "ok" if val >= ok_thresh else ("warn" if val >= warn_thresh else "error")
        else:
            return "ok" if val <= ok_thresh else ("warn" if val <= warn_thresh else "error")

    # Consumer lag (preferred). Fall back to unknown — never treat retained
    # stream msgs as backlog.
    if consumer_lag_known and consumer_lag is not None:
        lag_status = _status(consumer_lag, nats_pending_warn, max(nats_pending_warn * 10, 100),
                             higher_is_better=False)
        lag_value = f"{consumer_lag:,} consumer pending"
        lag_detail = (
            "No consumer backlog (ack_pending + unprocessed = 0)"
            if consumer_lag == 0
            else f"Ack pending + unprocessed = {consumer_lag:,}"
        )
        lag_pct = min(100, round(consumer_lag / max(nats_pending_warn * 10, 1) * 100, 1))
        lag_label = "consumer lag %"
    else:
        lag_status = "ok" if recv_pub > 0 or nats_msgs >= 0 else "idle"
        lag_value = f"{nats_msgs:,} msgs in stream"
        lag_detail = (
            "Retained stream messages (not consumer lag — consumer info unavailable)"
        )
        lag_pct = 0
        lag_label = "stream retained (info)"

    if dp_all_drop or dp_nats_errors > 0:
        ndp_status = "error"
        ndp_value = "100% drop rate" if dp_all_drop else f"{dp_nats_errors} NATS errors"
        ndp_detail = (
            f"All {dp_msg_term} msgs dropped — {max(dp_err_codes, key=lambda k: dp_err_codes[k], default='?')}"
            if dp_all_drop else f"{dp_nats_errors} NATS pull/dispatch errors in window"
        )
        ndp_pct = 0
    elif dp_msg_term == 0 and dp_watch_callbacks > 0:
        ndp_status = "ok"
        ndp_value = f"{dp_watch_callbacks} entity updates"
        ndp_detail = "No drops — entity-watch activity only (not IPFIX throughput)"
        ndp_pct = 100
    elif dp_msg_term == 0:
        ndp_status = "ok" if recv_pub == 0 else "idle"
        ndp_value = "No terminations"
        ndp_detail = "No errors observed in window"
        ndp_pct = 100 if recv_pub == 0 else 0
    else:
        ndp_status = _status(ndp_success, 0.99, 0.90)
        ndp_value = f"{int(ndp_success * 100)}% success"
        ndp_detail = (
            f"{sum(dp_err_codes.values())} errors / {dp_msg_term} msgs" if dp_err_codes
            else "No errors observed"
        )
        ndp_pct = round(ndp_success * 100, 1)

    if ch_inserts > 0:
        diis_status = "ok"
        diis_value = f"{ch_inserts:,} inserts"
        diis_detail = (
            f"{ch_inserts:,} CH inserts in window"
            + (f"; gauge last saw {ch_max_open} open conn" if ch_max_open > 0
               else " (open-conn gauge idle between flushes — normal)")
        )
        diis_pct = 100
    elif ch_max_open == 0 and (diis_result or {}).get("available"):
        diis_status = "error"
        diis_value = "0 open connections"
        diis_detail = "Connection pool empty and no CH inserts in window"
        diis_pct = 0
    elif ch_max_open > 0:
        diis_status = "ok"
        diis_value = f"{ch_max_open} open connections"
        diis_detail = f"{ch_max_open} open, {ch_inserts:,} inserts"
        diis_pct = min(100, ch_max_open * 20)
    else:
        diis_status = "idle"
        diis_value = "No DIIS activity"
        diis_detail = "No inserts observed in window"
        diis_pct = 0

    components = [
        {
            "name": "Receiver Ingestion",
            "icon": "📥",
            "status": _status(recv_ratio, 0.99, 0.90) if recv_batches else "idle",
            "value": f"{recv_pub}/{recv_batches} published",
            "detail": f"Publish ratio: {recv_ratio * 100:.1f}%" if recv_batches else "No batches",
            "pct": round(recv_ratio * 100, 1) if recv_batches else 0,
            "pct_label": "publish success",
        },
        {
            "name": "NATS Consumer Lag",
            "icon": "📡",
            "status": lag_status,
            "value": lag_value,
            "detail": lag_detail,
            "pct": lag_pct,
            "pct_label": lag_label,
        },
        {
            "name": "NDP Processing",
            "icon": "⚙️",
            "status": ndp_status,
            "value": ndp_value,
            "detail": ndp_detail,
            "pct": ndp_pct,
            "pct_label": "success rate",
        },
        {
            "name": "DIIS/CH Health",
            "icon": "🗄",
            "status": diis_status,
            "value": diis_value,
            "detail": diis_detail,
            "pct": diis_pct,
            "pct_label": "insert / pool health",
        },
    ]

    overall = (
        "error" if any(c["status"] == "error" for c in components)
        else ("warn" if any(c["status"] == "warn" for c in components) else "ok")
    )
    return {"components": components, "overall": overall}


def _build_error_drops(
    recv_batches: int, recv_pub: int, recv_errors: list,
    nats_result: dict | None,
    dp_result: dict | None, dp_msg_term: int, dp_all_drop: bool, dp_err_codes: dict,
    ch_inserts: int, ch_errors: int,
    ingestion_failures: int = 0, ingestion_failure_flows: int = 0,
) -> dict:
    """Build per-stage error and drop rate summary (in-window only)."""
    recv_drops = recv_batches - recv_pub
    # Prefer in-window counters; fall back to entry lists that are already filtered.
    nats_errs = (nats_result or {}).get("errors_in_window")
    if nats_errs is None:
        nats_errs = len((nats_result or {}).get("error_entries") or [])
    ndp_errs = (dp_result or {}).get("errors_in_window")
    if ndp_errs is None:
        ndp_errs = len((dp_result or {}).get("error_entries") or [])
    ndp_drops = sum(dp_err_codes.values()) if dp_err_codes else 0

    stages = [
        {
            "stage": "Receiver",
            "icon": "📥",
            "errors": len([e for e in recv_errors if e]),
            "drops": recv_drops,
            "total": recv_batches,
            "drop_rate_pct": round(recv_drops / recv_batches * 100, 2) if recv_batches else 0.0,
            "note": "Batch exceeded NATS max_payload limit" if recv_drops > 0 else None,
            "dlq": 0,
        },
        {
            "stage": "NATS JetStream",
            "icon": "📡",
            "errors": int(nats_errs or 0),
            "drops": 0,
            "total": (nats_result or {}).get("total_streams", 0),
            "drop_rate_pct": 0.0,
            "note": (
                f"{nats_errs} in-window routing/DNS errors"
                if nats_errs else None
            ),
            "dlq": 0,
        },
        {
            "stage": "Data Processor",
            "icon": "⚙️",
            "errors": int(ndp_errs or 0),
            "drops": ndp_drops,
            "total": dp_msg_term,
            "drop_rate_pct": round(ndp_drops / dp_msg_term * 100, 2) if dp_msg_term else 0.0,
            "note": (
                f"100% drop: {max(dp_err_codes, key=lambda k: dp_err_codes[k], default='?')}"
                if dp_all_drop else None
            ),
            "dlq": 0,
        },
        {
            "stage": "DIIS / ClickHouse",
            "icon": "🗄",
            "errors": ch_errors,
            "drops": 0,
            "total": ch_inserts,
            "drop_rate_pct": 0.0,
            "note": (
                "0 inserts — upstream drops prevent data reaching DIIS" if ch_inserts == 0 and recv_pub > 0
                else f"{ingestion_failures} batch failures ({ingestion_failure_flows:,} flows, retriable)" if ingestion_failures > 0
                else None
            ),
            "dlq": 0,
        },
    ]

    return {
        "stages": stages,
        "total_drops": recv_drops + ndp_drops,
        "total_errors": len([e for e in recv_errors if e]) + int(nats_errs or 0) + int(ndp_errs or 0) + ch_errors,
        "dlq_events": 0,
        "pipeline_drop_rate_pct": round(
            (recv_drops + ndp_drops) / max(recv_batches + dp_msg_term, 1) * 100, 2
        ),
    }



def build_pipeline_report(
    receiver_result: dict,
    nats_result: dict | None,
    dp_result: dict | None,
    diis_result: dict | None,
) -> dict:
    """
    Combine per-service analysis results into a unified pipeline health report.
    Identifies where data is dropping off and what the likely root cause is.
    """
    totals = receiver_result.get("totals", {})
    recv_flows    = totals.get("flows", 0)
    recv_batches  = totals.get("batches_received", 0)
    recv_pub      = totals.get("batches_published", 0)
    recv_bytes_total = totals.get("bytes", 0)  # Total bytes published
    recv_errors   = receiver_result.get("error_log_entries", [])

    nats_msgs     = (nats_result or {}).get("ipfix_stream_msgs", 0)
    # In-window NATS errors only for active health / stage error boxes.
    nats_errors_in_window = (nats_result or {}).get("errors_in_window")
    if nats_errors_in_window is None:
        nats_errors_in_window = len((nats_result or {}).get("error_entries") or [])
    nats_errors   = list((nats_result or {}).get("errors") or [])[:5]  # may be historical
    nats_stream_bytes = (nats_result or {}).get("ipfix_stream_bytes", 0)
    consumer_num_pending = (nats_result or {}).get("consumer_num_pending")
    consumer_ack_pending = (nats_result or {}).get("consumer_num_ack_pending")
    consumer_lag_known = (
        consumer_num_pending is not None or consumer_ack_pending is not None
    )
    consumer_lag = None
    if consumer_lag_known:
        consumer_lag = int(consumer_num_pending or 0) + int(consumer_ack_pending or 0)

    dp_msg_term   = (dp_result or {}).get("msg_terminated", 0)
    dp_msg_outside = (dp_result or {}).get("msg_terminated_outside_window", 0)
    dp_errors_in_window = (dp_result or {}).get("errors_in_window")
    if dp_errors_in_window is None:
        dp_errors_in_window = len((dp_result or {}).get("error_entries") or [])
    dp_errors     = list((dp_result or {}).get("errors") or [])[:5]
    dp_subs       = (dp_result or {}).get("subscription_added", False)
    dp_all_drop   = (dp_result or {}).get("all_messages_dropped", False)
    dp_err_codes  = (dp_result or {}).get("error_codes", {})
    dp_agents     = (dp_result or {}).get("failing_agent_ids", {})
    # Infer msgs consumed from receiver + NATS stream retained count (approx).
    nats_remaining = (nats_result or {}).get("ipfix_stream_msgs", None)
    dp_msgs_consumed = (recv_pub - nats_remaining) if (nats_remaining is not None and recv_pub > 0) else None
    dp_msgs_ok = (dp_msgs_consumed - dp_msg_term) if dp_msgs_consumed is not None else None
    dp_effective = (dp_result or {}).get("effective_consumed", 0)
    dp_nats_errors = (dp_result or {}).get("nats_pull_errors", 0)
    dp_watch_callbacks = (dp_result or {}).get("watch_callbacks_processed", 0)

    if dp_msgs_consumed is not None and dp_msgs_consumed >= 0:
        _ndp_consumed_display = dp_msgs_consumed
        _ndp_consumed_note = (
            f"ℹ️ {dp_watch_callbacks} entity updates" if dp_watch_callbacks > 0 else None
        )
    elif dp_effective > 0:
        _ndp_consumed_display = dp_effective
        _ndp_consumed_note = f"ℹ️ {dp_effective} entity updates"
    else:
        _ndp_consumed_display = dp_msg_term
        _ndp_consumed_note = None

    _ndp_dropped_display  = dp_msg_term  # only terminations within run window

    ch_inserts    = (diis_result or {}).get("ch_inserts", 0)
    ch_errors     = (diis_result or {}).get("ch_errors", 0)
    ch_max_open   = (diis_result or {}).get("ch_max_open_connections", 0)

    # ── Threshold-based alerts (in-window only; historical → accordion) ────
    alerts: list[dict] = []
    historical: list[dict] = []
    THRESHOLDS = {
        "recv_publish_ratio":   0.95,
        "nats_consumer_lag_warn": 10,   # warn if consumer pending > 10
        "ch_insert_min":        1,
    }

    if recv_batches > 0 and recv_pub / recv_batches < THRESHOLDS["recv_publish_ratio"]:
        alerts.append({
            "level": "warn",
            "stage": "Receiver",
            "title": "Publish ratio below threshold",
            "detail": f"{recv_pub}/{recv_batches} batches published ({recv_pub/recv_batches*100:.1f}% < {THRESHOLDS['recv_publish_ratio']*100}%)",
        })

    if any("payload" in str(e).lower() for e in recv_errors):
        alerts.append({
            "level": "error",
            "stage": "Receiver → NATS",
            "title": "NATS max_payload exceeded",
            "detail": "One or more batches exceeded the NATS message size limit. Reduce batchSize in receiver config.",
        })

    if dp_all_drop and dp_msg_term > 0:
        top_code = max(dp_err_codes, key=lambda k: dp_err_codes[k], default="Unknown")
        top_agents = list(dp_agents.keys())[:3]
        alerts.append({
            "level": "error",
            "stage": "Data Processor",
            "title": f"100% message drop — {top_code}",
            "detail": (
                f"All {dp_msg_term} messages terminated with '{top_code}'. "
                + (f"Failing agent ID(s): {', '.join(top_agents)}. " if top_agents else "")
                + "The cluster is not registered with the enrichment service."
            ),
        })
    elif dp_msg_term > 0 and dp_err_codes:
        alerts.append({
            "level": "warn",
            "stage": "Data Processor",
            "title": f"{dp_msg_term} messages dropped",
            "detail": f"Error breakdown: {dict(list(dp_err_codes.items())[:3])}",
        })

    if dp_msg_outside > 0:
        historical.append({
            "kind": "ndp_terminations",
            "stage": "Data Processor",
            "title": f"{dp_msg_outside} historical termination(s) from earlier runs",
            "detail": (
                f"{dp_msg_outside} 'Message Terminated' event(s) outside this run's window "
                f"({(dp_result or {}).get('run_window_start', '?')[:19]} → "
                f"{(dp_result or {}).get('run_window_end', '?')[:19]})."
            ),
            "count": dp_msg_outside,
        })

    nats_hist_errs = int((nats_result or {}).get("total_errors", 0) or 0) - int(nats_errors_in_window or 0)
    if nats_hist_errs > 0:
        hist_samples = (nats_result or {}).get("out_of_window_error_samples") or []
        if not hist_samples:
            hist_samples = [{"msg": e} for e in nats_errors[:5]]
        historical.append({
            "kind": "nats_errors",
            "stage": "NATS",
            "title": f"{nats_hist_errs} out-of-window NATS error(s)",
            "detail": "Legacy/startup NATS log lines outside the selected analyse window.",
            "count": nats_hist_errs,
            "samples": [
                (s.get("msg") if isinstance(s, dict) else s) for s in hist_samples[:5]
            ],
        })

    excluded_replicas = (receiver_result.get("fetch") or {}).get("excluded_replicas") or []
    if excluded_replicas:
        historical.append({
            "kind": "excluded_replicas",
            "stage": "Fetch",
            "title": f"{len(excluded_replicas)} replica log(s) fully outside window",
            "detail": "Skipped for merge/analysis because last timestamp precedes --since.",
            "count": len(excluded_replicas),
            "samples": [str(x) for x in excluded_replicas[:8]],
        })

    if consumer_lag_known and consumer_lag is not None and consumer_lag > THRESHOLDS["nats_consumer_lag_warn"]:
        alerts.append({
            "level": "warn",
            "stage": "NATS",
            "title": "NATS consumer lag",
            "detail": (
                f"IPFIXConsumer1 lag = {consumer_lag:,} "
                f"(ack_pending={consumer_ack_pending or 0}, unprocessed={consumer_num_pending or 0})."
            ),
        })

    if recv_pub > 0 and ch_inserts == 0 and not dp_all_drop:
        alerts.append({
            "level": "error",
            "stage": "DIIS → ClickHouse",
            "title": "No ClickHouse inserts",
            "detail": f"0 rows inserted despite {recv_pub} published batches. Check DIIS gRPC connectivity to ClickHouse.",
        })

    # Instantaneous open-conn gauge is normal at 0 between flushes when inserts succeeded —
    # only warn when the pool stayed empty AND no inserts occurred in-window.
    if ch_max_open == 0 and (diis_result or {}).get("available") and ch_inserts == 0:
        alerts.append({
            "level": "warn",
            "stage": "DIIS",
            "title": "ClickHouse connection pool is empty",
            "detail": "dbal_ch_open_connections_count stayed at 0 and no inserts occurred in-window.",
        })

    ingestion_failures = (diis_result or {}).get("ingestion_failures", 0)
    ingestion_failure_flows = (diis_result or {}).get("ingestion_failure_flows", 0)
    retriable_errors = (diis_result or {}).get("retriable_errors", 0)

    if ingestion_failures > 0:
        alerts.append({
            "level": "warn" if retriable_errors == ingestion_failures else "error",
            "stage": "DIIS",
            "title": f"{ingestion_failures} ingestion failure(s) affecting {ingestion_failure_flows:,} flows",
            "detail": (
                f"DIIS failed to insert {ingestion_failure_flows:,} flows across {ingestion_failures} batch(es). "
                + (f"All errors are retriable (ClickHouse server error). DIIS should automatically retry these batches."
                   if retriable_errors == ingestion_failures
                   else f"{retriable_errors}/{ingestion_failures} are retriable. Some flows may be permanently lost.")
            ),
        })

    # ── Per-stage status ───────────────────────────────────────────────────
    _bytes_label = (
        f"{nats_stream_bytes / 1048576:.1f} MB" if nats_stream_bytes >= 1048576
        else f"{nats_stream_bytes / 1024:.1f} KB"
    )
    _nats_stream_note = (
        f"Current stream state: {nats_msgs} msgs in stream ({_bytes_label})"
        if nats_msgs > 0 else
        ("Stream empty — consumer acks quickly" if recv_pub > 0 else None)
    )
    if consumer_lag_known and consumer_lag is not None:
        _nats_lag_metric_extra = f"; consumer lag {consumer_lag}"
    else:
        _nats_lag_metric_extra = ""

    # NDP stage: entity-updates-only with 0 drops → OK (not warn)
    if dp_all_drop or dp_nats_errors > 0:
        _ndp_status = "error"
        _ndp_note = (
            f"NATS connection failure: {dp_nats_errors} pull errors"
            if dp_nats_errors > 0
            else f"100% drop — {max(dp_err_codes, key=lambda k: dp_err_codes[k], default='?')}"
        )
    elif not dp_subs and (dp_result or {}).get("available"):
        _ndp_status = "error"
        _ndp_note = "No NATS subscription"
    elif _ndp_dropped_display == 0 and dp_watch_callbacks > 0:
        _ndp_status = "ok"
        _ndp_note = f"ℹ️ {dp_watch_callbacks} entity updates"
    elif dp_subs or _ndp_consumed_display or recv_pub == 0:
        _ndp_status = "ok"
        _ndp_note = _ndp_consumed_note
    else:
        _ndp_status = "warn"
        _ndp_note = _ndp_consumed_note

    stages = [
        {
            "name": "PE → Receiver",
            "label": "PE / AHV Host",
            "icon": "🖥",
            "status": "ok" if recv_flows > 0 else "error",
            "metric": f"{recv_flows:,} flows received",
            "note": "No IPFIX data sent from PE" if recv_flows == 0 else None,
        },
        {
            "name": "Receiver",
            "label": "Network Log Receiver",
            "icon": "📥",
            "status": "ok" if recv_pub > 0 and not any("payload" in str(e) for e in recv_errors) else (
                "warn" if recv_pub > 0 else "error"
            ),
            "metric": f"{recv_batches} rx / {recv_pub} pub",
            "note": (
                "Payload exceeded NATS limit on 1+ batches"
                if any("payload" in str(e).lower() for e in recv_errors)
                else ("0 flows received from PE" if recv_flows == 0 else None)
            ),
        },
        {
            "name": "NATS",
            "label": "NATS JetStream (IPFIX-COLLECTOR-1)",
            "icon": "📡",
            "status": (
                "warn" if (consumer_lag_known and consumer_lag is not None
                           and consumer_lag > THRESHOLDS["nats_consumer_lag_warn"])
                else ("ok" if recv_pub > 0 or nats_msgs >= 0 else "idle")
            ),
            "metric": (
                f"{recv_pub:,} batches published ({recv_bytes_total / 1048576:.1f} MB)"
                f"{_nats_lag_metric_extra}"
                if recv_pub > 0
                else f"{nats_msgs:,} msgs in stream{_nats_lag_metric_extra}"
            ),
            "note": _nats_stream_note,
        },
        {
            "name": "Data Processor",
            "label": "NDP (nx-network-log-pipeline)",
            "icon": "⚙️",
            "status": _ndp_status,
            "metric": (
                f"Consumed: {_ndp_consumed_display:,}, Dropped: {_ndp_dropped_display}"
                + (f" ({dp_msgs_ok} ok)" if dp_msgs_ok is not None and dp_msgs_ok > 0 else "")
                + (f" ({dp_nats_errors} NATS errors)" if dp_nats_errors > 0 else "")
            ),
            "note": _ndp_note,
        },
        {
            "name": "DIIS → ClickHouse",
            "label": "DIIS (ncm.nx_ipfix_network_logs_3d_raw)",
            "icon": "🗄",
            "status": (
                "ok" if ch_inserts > 0 and ingestion_failures == 0
                else ("warn" if ingestion_failures > 0 else ("error" if recv_pub > 0 else "idle"))
            ),
            "metric": f"{ch_inserts:,} CH inserts" + (f" ({ingestion_failures} failed)" if ingestion_failures > 0 else ""),
            "note": (
                "No data inserted (NDP drops all messages upstream)" if ch_inserts == 0 and recv_pub > 0
                else (f"{ingestion_failure_flows:,} flows failed ingestion (retriable CH errors)" if ingestion_failures > 0 else None)
            ),
        },
    ]

    # ── Root cause + overall (same evaluation as Component Health) ─────────
    backpressure = _build_backpressure(
        recv_batches, recv_pub, nats_msgs,
        dp_msg_term, dp_all_drop, dp_err_codes,
        ch_max_open, ch_inserts, diis_result,
        consumer_lag=consumer_lag,
        consumer_lag_known=consumer_lag_known,
        nats_pending_warn=THRESHOLDS["nats_consumer_lag_warn"],
        dp_watch_callbacks=dp_watch_callbacks,
        dp_nats_errors=dp_nats_errors,
    )

    if recv_flows == 0:
        root_cause = (
            "PE is not sending IPFIX data to the receiver's gRPC port. "
            "Check that the Network Log Exporter on AHV hosts is running and pointing at the correct receiver IP:8081."
        )
    elif recv_pub == 0:
        root_cause = "Receiver received flows but failed to publish any batches to NATS."
    elif any("payload" in str(e).lower() for e in recv_errors):
        root_cause = (
            "Receiver attempted to publish an oversized batch. "
            "NATS max_payload limit exceeded — reduce batch_size in the receiver config."
        )
    elif dp_all_drop and dp_msg_term > 0:
        top_code = max(dp_err_codes, key=lambda k: dp_err_codes[k], default="Unknown")
        agents = list(dp_agents.keys())[:2]
        root_cause = (
            f"NDP enrichment failure: all {dp_msg_term} consumed messages raised '{top_code}'. "
            + (f"Agent ID(s) not registered with enrichment service: {', '.join(agents)}. " if agents else "")
            + "Register the cluster or check the enrichment service configuration."
        )
    elif dp_nats_errors > 0:
        root_cause = f"NDP could not pull from NATS ({dp_nats_errors} pull errors in window)."
    elif not dp_subs and (dp_result or {}).get("available"):
        root_cause = "Data Processor has no NATS subscription — pipeline worker did not start."
    elif ch_inserts == 0 and recv_pub > 0 and not dp_all_drop:
        root_cause = "Batches published but DIIS is not inserting into ClickHouse — check DIIS gRPC connectivity."
    elif backpressure.get("overall") == "warn":
        warn_names = [c["name"] for c in backpressure.get("components", []) if c.get("status") == "warn"]
        root_cause = "Pipeline warning: " + (", ".join(warn_names) if warn_names else "see Component Health.")
    elif backpressure.get("overall") == "error":
        err_names = [c["name"] for c in backpressure.get("components", []) if c.get("status") == "error"]
        root_cause = "Pipeline degraded: " + (", ".join(err_names) if err_names else "see Component Health.")
    else:
        root_cause = "Pipeline appears healthy."

    # Map component health → end-to-end badge (single source of truth).
    _bp_overall = backpressure.get("overall", "ok")
    if any(s["status"] == "error" for s in stages) or _bp_overall == "error":
        overall = "degraded"
    elif any(s["status"] == "warn" for s in stages) or _bp_overall == "warn":
        overall = "warn"
    else:
        overall = "healthy"

    # ── Cross-pipeline throughput comparison ──────────────────────────────
    throughput_comparison = [
        {"stage": "Received from PE",   "value": recv_flows,            "unit": "flows", "bytes": 0},
        {"stage": "Published to NATS",  "value": recv_pub,              "unit": "batches",
         "bytes": recv_bytes_total,
         "note": f"{recv_bytes_total / 1048576:.1f} MB published"},
        {"stage": "NATS Stream Retained", "value": nats_msgs,           "unit": "msgs",
         "bytes": nats_stream_bytes,
         "note": f"{nats_stream_bytes / 1048576:.1f} MB in stream" if nats_stream_bytes > 0 else None},
        {"stage": "NDP Consumed",       "value": _ndp_consumed_display, "unit": "msgs", "bytes": 0},
        {"stage": "NDP Dropped",        "value": _ndp_dropped_display,  "unit": "msgs", "bytes": 0},
        {"stage": "CH Inserts",         "value": ch_inserts,            "unit": "rows", "bytes": 0},
    ]

    # In-window NATS/NDP errors for UI cards (not historical dump).
    nats_err_entries = list((nats_result or {}).get("error_entries") or [])[:5]
    nats_warn_entries = list((nats_result or {}).get("warning_entries") or [])[:5]
    dp_err_entries = list((dp_result or {}).get("error_entries") or [])[:5]
    dp_warn_entries = list((dp_result or {}).get("warning_entries") or [])[:5]

    return {
        "overall_status": overall,
        "root_cause": root_cause,
        "stages": stages,
        "alerts": [a for a in alerts if a.get("level") != "info"],
        "historical": historical,
        "thresholds": THRESHOLDS,
        "throughput_comparison": throughput_comparison,
        "receiver": {
            "flows": recv_flows,
            "batches_received": recv_batches,
            "batches_published": recv_pub,
            "publish_ratio": round(recv_pub / recv_batches, 4) if recv_batches else 0,
            "errors": [str(e) for e in recv_errors][:10],
        },
        "nats": {
            "available": bool(nats_result and nats_result.get("available")),
            "stream_msgs": nats_msgs,
            "stream_bytes": nats_stream_bytes,
            "consumer_num_pending": consumer_num_pending,
            "consumer_num_ack_pending": consumer_ack_pending,
            "consumer_lag": consumer_lag,
            "consumer_lag_known": consumer_lag_known,
            "errors": [e.get("msg", e) if isinstance(e, dict) else e for e in nats_err_entries],
            "warnings": [e.get("msg", e) if isinstance(e, dict) else e for e in nats_warn_entries],
            "errors_in_window": nats_errors_in_window,
            "cluster_leader": (nats_result or {}).get("cluster_leader"),
            "active_streams": (nats_result or {}).get("active_streams", []),
            "total_streams": (nats_result or {}).get("total_streams", 0),
            "route_errors": (nats_result or {}).get("route_errors", 0),
            "dns_failures": (nats_result or {}).get("dns_failures", 0),
            "consumer_offline": (nats_result or {}).get("consumer_offline", False),
            "ipfix_consumer_leader_changes": (nats_result or {}).get("ipfix_consumer_leader_changes", 0),
        },
        "data_processor": {
            "available": bool(dp_result and dp_result.get("available")),
            "pipeline_name": (dp_result or {}).get("pipeline_name"),
            "pipeline": (dp_result or {}).get("pipeline_name"),
            "stream_name": (dp_result or {}).get("stream_name"),
            "stream": (dp_result or {}).get("stream_name"),
            "consumer_name": (dp_result or {}).get("consumer_name"),
            "consumer": (dp_result or {}).get("consumer_name"),
            "subject": (dp_result or {}).get("subject"),
            "worker_count": (dp_result or {}).get("worker_count"),
            "workers": (dp_result or {}).get("worker_count"),
            "subscription_added": dp_subs,
            "subscription_active": dp_subs,
            "msgs_consumed": dp_msgs_consumed,
            "msgs_successfully_processed": dp_msgs_ok,
            "effective_consumed": dp_effective,
            "watch_callbacks_processed": dp_watch_callbacks,
            "nats_pull_errors": dp_nats_errors,
            "msg_terminated": dp_msg_term,
            "msg_terminated_outside_window": dp_msg_outside,
            "all_messages_dropped": dp_all_drop,
            "error_codes": dp_err_codes,
            "dominant_error_code": (dp_result or {}).get("dominant_error_code"),
            "unique_failing_agent_ids": (dp_result or {}).get("unique_failing_agent_ids", 0),
            "failing_agent_ids": dict(list(dp_agents.items())[:5]),
            "termination_events": (dp_result or {}).get("termination_events", [])[:20],
            "termination_rate_per_hour": (dp_result or {}).get("termination_rate_per_hour"),
            "subscription_failures": (dp_result or {}).get("subscription_failures", 0),
            "consumer_offline_retries": (dp_result or {}).get("consumer_offline_retries", 0),
            "no_responders_errors": (dp_result or {}).get("no_responders_errors", 0),
            "subscribed_replicas": (dp_result or {}).get("subscribed_replicas", 0),
            "total_replicas": (dp_result or {}).get("total_replicas", 0),
            "errors": [e.get("msg", e) if isinstance(e, dict) else e for e in dp_err_entries],
            "warnings": [e.get("msg", e) if isinstance(e, dict) else e for e in dp_warn_entries],
            "errors_in_window": dp_errors_in_window,
        },
        "diis": {
            "available": bool(diis_result and diis_result.get("available")),
            "ch_table": (diis_result or {}).get("ch_table"),
            "ch_inserts": ch_inserts,
            "ch_errors": ch_errors,
            "grpc_port": (diis_result or {}).get("grpc_port"),
            "gauge_updates": (diis_result or {}).get("gauge_updates", 0),
            "ch_max_open_connections": ch_max_open,
            "ch_max_idle_connections": (diis_result or {}).get("ch_max_idle_connections", 0),
            "ch_open_series": (diis_result or {}).get("ch_open_series", []),
            "ch_idle_series": (diis_result or {}).get("ch_idle_series", []),
            "rate_limits": (diis_result or {}).get("rate_limits", {}),
            "batches_created": (diis_result or {}).get("batches_created", 0),
            "batches_prepared": (diis_result or {}).get("batches_prepared", 0),
            "metrics_completed": (diis_result or {}).get("metrics_completed", 0),
            "per_flow_byte_missing": (diis_result or {}).get("per_flow_byte_missing", 0),
            "ch_not_alive_count": (diis_result or {}).get("ch_not_alive_count", 0),
            "errors": (diis_result or {}).get("errors", [])[:5],
            "warnings": (diis_result or {}).get("warnings", [])[:5],
        },
        "e2e_latency": _build_e2e_latency(totals, dp_result, ch_inserts),
        "backpressure": backpressure,
        "error_drops": _build_error_drops(
            recv_batches, recv_pub, recv_errors,
            nats_result, dp_result, dp_msg_term, dp_all_drop, dp_err_codes,
            ch_inserts, ch_errors,
            ingestion_failures, ingestion_failure_flows,
        ),
    }
# ─── Per-file receiver worker (separate OS process) ───────────────────────────

def _analyze_one_receiver_file_job(payload: dict) -> dict:
    """Analyze one receiver log file in a child process.

    Peak parse-tree RSS lives only in this process and is reclaimed when it
    exits. Batches are spilled to a per-file CSV part when requested.
    """
    idx = int(payload["idx"])
    total = int(payload.get("total") or idx)
    path = Path(payload["path"])
    since_iso = payload.get("since_iso")
    until_iso = payload.get("until_iso")
    part_csv = payload.get("part_csv")

    since = parse_time_arg(since_iso) if since_iso else None
    until = parse_time_arg(until_iso) if until_iso else None

    log.info("%d/%d receiver processing started (%s) [pid=%s]", idx, total, path.name, os.getpid())
    for h in logging.root.handlers:
        try:
            h.flush()
        except Exception:
            pass

    recs, plains, skipped = load_json_lines(path)
    before = len(recs)

    def _in_window(rec: dict) -> bool:
        if not since and not until:
            return True
        ts_str = rec.get("timestamp")
        if not ts_str:
            return True
        try:
            ts = parse_ts(ts_str)
        except ValueError:
            return True
        if since and ts < since:
            return False
        if until and ts > until:
            return False
        return True

    if since or until:
        recs = [(ln, rec) for ln, rec in recs if _in_window(rec)]

    file_batches, file_startup = pair_batches(recs)
    file_errors = error_log_entries(recs)
    levels = Counter(rec.get("level", "").lower() for _, rec in recs)
    messages = Counter(rec.get("msg", "") for _, rec in recs)
    first_ts = next((rec.get("timestamp") for _, rec in recs if rec.get("timestamp")), None)
    last_ts = None
    for _, rec in reversed(recs):
        if rec.get("timestamp"):
            last_ts = rec["timestamp"]
            break
    kept = len(recs)
    del recs  # free parse tree before returning / exiting process

    if part_csv and file_batches:
        _append_batches_csv(Path(part_csv), file_batches, write_header=True)

    log.info(
        "%d/%d receiver processing completed (%s) batches=%d kept=%d skipped_debug=%d [pid=%s]",
        idx, total, path.name, len(file_batches), kept, skipped, os.getpid(),
    )
    for h in logging.root.handlers:
        try:
            h.flush()
        except Exception:
            pass

    return {
        "idx": idx,
        "batches": file_batches,
        "startup": file_startup,
        "errors": file_errors,
        "plain": plains[:20],
        "levels": dict(levels),
        "messages": dict(messages),
        "first_ts": first_ts,
        "last_ts": last_ts,
        "kept_records": kept,
        "window_dropped": max(0, before - kept),
        "skipped_debug": skipped,
        "file": path.name,
        "part_csv": part_csv,
        "worker_pid": os.getpid(),
    }


def _merge_batch_csv_parts(final_path: Path, part_paths: list[Path]) -> None:
    """Concatenate per-process CSV parts into one batches CSV (single header)."""
    final_path.parent.mkdir(parents=True, exist_ok=True)
    header_written = False
    with final_path.open("w", newline="", encoding="utf-8") as out_fh:
        for pp in part_paths:
            if not pp or not Path(pp).is_file():
                continue
            with Path(pp).open(encoding="utf-8", errors="replace") as in_fh:
                first = True
                for line in in_fh:
                    if first:
                        first = False
                        if not header_written:
                            out_fh.write(line)
                            header_written = True
                        continue
                    out_fh.write(line)
            try:
                Path(pp).unlink(missing_ok=True)
            except OSError:
                pass


# ─── Build the full report ────────────────────────────────────────────────────

def build(receiver_path: Path, processor_path: Path | None,
          fetch_meta: dict | None = None,
          nats_log: "Path | list[Path] | None" = None,
          data_processor_log: "Path | list[Path] | None" = None,
          diis_log: "Path | list[Path] | None" = None,
          since: "datetime | None" = None,
          until: "datetime | None" = None,
          batches_csv_path: "Path | None" = None) -> "tuple[dict, list[dict]]":
    """Build the analysis report.

    Returns ``(report, batches)``. When *batches_csv_path* is set, batch rows are
    spilled to that CSV as each receiver file finishes (no second full pass).
    """
    # Prefer per-replica receiver files (progress N/M) when fetch saved them;
    # otherwise fall back to the single receiver_path (legacy / --no-fetch-fresh).
    _replica_meta = [
        Path(p) for p in ((fetch_meta or {}).get("replica_files") or [])
        if Path(p).is_file()
    ]
    receiver_files = _replica_meta if _replica_meta else _existing_files(receiver_path)
    if not receiver_files and receiver_path.is_file():
        receiver_files = [receiver_path]

    nats_files = _existing_files(nats_log)
    ndp_files = _existing_files(data_processor_log)
    diis_files = _existing_files(diis_log)

    progress = ProcessingProgress()
    progress.register("receiver", len(receiver_files))
    progress.register("nats", len(nats_files))
    progress.register("ndp", len(ndp_files))
    progress.register("diis", len(diis_files))
    _recv_workers = _receiver_worker_count(len(receiver_files))
    _avail = _mem_available_bytes()
    log.info(
        "Analysis plan (process-per-file receiver): %d file(s) max_procs=%d, "
        "nats %d, ndp %d, diis %d%s",
        len(receiver_files), _recv_workers,
        len(nats_files), len(ndp_files), len(diis_files),
        (
            f", MemAvailable={_avail / (1024 ** 3):.1f} GiB"
            if _avail is not None else ""
        ),
    )
    ProcessingProgress._flush()

    def _load_all_receiver() -> dict:
        empty = {
            "batches": [],
            "startup": {"throughput_stats": [], "unknown_msgs": []},
            "errors": [],
            "plain": [],
            "levels": Counter(),
            "messages": Counter(),
            "first_ts": None,
            "last_ts": None,
            "kept_records": 0,
            "window_dropped": 0,
            "skipped_debug": 0,
        }
        if not receiver_files:
            return empty

        workers = _recv_workers
        since_iso = since.isoformat() if since else None
        until_iso = until.isoformat() if until else None
        part_dir = None
        if batches_csv_path is not None:
            part_dir = Path(batches_csv_path).parent / "_batch_parts"
            part_dir.mkdir(parents=True, exist_ok=True)

        payloads = []
        for i, p in enumerate(receiver_files, 1):
            part_csv = str(part_dir / f"batches.{i:04d}.csv") if part_dir else None
            payloads.append({
                "idx": i,
                "total": len(receiver_files),
                "path": str(p),
                "since_iso": since_iso,
                "until_iso": until_iso,
                "part_csv": part_csv,
            })

        loaded: list[dict] = []
        # Separate OS processes: each file's parse-tree RSS is freed when the
        # child exits (threads would share one growing address space).
        # Use fork on Linux so workers inherit the already-imported module
        # (spawn re-imports __main__ and breaks when this file is the entry
        # script). Callers must not hold other active threads during the pool.
        ctx = mp.get_context("fork" if sys.platform != "win32" else "spawn")
        log.info(
            "Receiver: ProcessPoolExecutor workers=%d (process-per-file, ctx=%s)",
            workers,
            ctx.get_start_method(),
        )
        ProcessingProgress._flush()
        with ProcessPoolExecutor(max_workers=workers, mp_context=ctx) as pool:
            futs = {
                pool.submit(_analyze_one_receiver_file_job, pl): pl["idx"]
                for pl in payloads
            }
            for fut in as_completed(futs):
                idx = futs[fut]
                try:
                    part = fut.result()
                except Exception as exc:
                    log.error("Receiver file %d/%d failed: %s", idx, len(payloads), exc)
                    raise
                progress.complete_file("receiver", part["idx"], part.get("file") or "")
                loaded.append(part)

        loaded.sort(key=lambda d: d["idx"])

        if batches_csv_path is not None:
            parts = [
                Path(p["part_csv"])
                for p in loaded
                if p.get("part_csv")
            ]
            _merge_batch_csv_parts(Path(batches_csv_path), parts)
            if part_dir is not None:
                try:
                    part_dir.rmdir()
                except OSError:
                    pass

        all_batches: list[dict] = []
        all_errors: list[dict] = []
        all_plain: list[tuple[int, str]] = []
        levels: Counter = Counter()
        messages: Counter = Counter()
        startup: dict = {
            "throughput_stats": [],
            "events": [],
            "orphan_publishes": 0,
            "unpaired_receives": 0,
        }
        unk_counter: Counter = Counter()
        first_ts = None
        last_ts = None
        kept = 0
        dropped = 0
        skipped = 0
        for part in loaded:
            all_batches.extend(part["batches"])
            all_errors.extend(part["errors"])
            all_plain.extend(part["plain"])
            levels.update(part.get("levels") or {})
            messages.update(part.get("messages") or {})
            kept += part["kept_records"]
            dropped += part["window_dropped"]
            skipped += part["skipped_debug"]
            st = part["startup"] or {}
            startup["throughput_stats"].extend(st.get("throughput_stats") or [])
            ev = st.get("events") or []
            if isinstance(ev, list) and len(startup["events"]) < 40:
                startup["events"].extend(ev[: max(0, 40 - len(startup["events"]))])
            startup["orphan_publishes"] = int(startup["orphan_publishes"]) + int(
                st.get("orphan_publishes") or 0
            )
            startup["unpaired_receives"] = int(startup["unpaired_receives"]) + int(
                st.get("unpaired_receives") or 0
            )
            unk = st.get("unknown_msgs") or []
            if isinstance(unk, list):
                for item in unk:
                    if isinstance(item, dict) and item.get("msg"):
                        unk_counter[item["msg"]] += int(item.get("count") or 0)
            for key, val in st.items():
                if key in (
                    "throughput_stats", "unknown_msgs", "events",
                    "orphan_publishes", "unpaired_receives",
                ):
                    continue
                if key not in startup:
                    startup[key] = val
            if part["first_ts"] and (first_ts is None or part["first_ts"] < first_ts):
                first_ts = part["first_ts"]
            if part["last_ts"] and (last_ts is None or part["last_ts"] > last_ts):
                last_ts = part["last_ts"]

        startup["unknown_msgs"] = [
            {"msg": msg, "count": cnt} for msg, cnt in unk_counter.most_common()
        ]

        log.info(
            "Receiver parse: kept %d record(s), window-dropped %d, "
            "skipped_debug %d (raw files on disk), batches %d "
            "(merged from %d processes)",
            kept, dropped, skipped, len(all_batches), len(loaded),
        )
        if since or until:
            log.info(
                "Time window [%s → %s] applied per file during load",
                since.isoformat() if since else "start",
                until.isoformat() if until else "end",
            )
        return {
            "batches": all_batches,
            "startup": startup,
            "errors": all_errors,
            "plain": all_plain[:_PLAIN_SAMPLE_CAP],
            "levels": levels,
            "messages": messages,
            "first_ts": first_ts,
            "last_ts": last_ts,
            "kept_records": kept,
            "window_dropped": dropped,
            "skipped_debug": skipped,
        }

    # When the user supplied --since/--until, extras can start immediately in
    # parallel with receiver. Otherwise extras wait for receiver coverage.
    _early_window: "tuple[str, str] | None" = None
    if since or until:
        _early_window = (
            since.isoformat() if since else "",
            until.isoformat() if until else ((fetch_meta or {}).get("analysed_at") or ""),
        )

    _nats_r = None
    _dp_r = None
    _diis_r = None
    _extra_futs: dict[str, object] = {}

    # Receiver ProcessPool on main thread first (fork-safe: no other threads).
    # Then parse nats/ndp/diis in parallel threads.
    recv_agg = _load_all_receiver()

    _run_window = _early_window
    if _run_window is None and (nats_files or ndp_files or diis_files):
        _recv_start = recv_agg.get("first_ts") or ""
        _recv_end = recv_agg.get("last_ts") or ""
        _win_start = _recv_start or ""
        _win_end = _recv_end or ((fetch_meta or {}).get("analysed_at") or "")
        _run_window = (_win_start, _win_end) if _win_start else None

    _extra_n = sum(1 for x in (nats_files, ndp_files, diis_files) if x)
    if _extra_n:
        log.info("Parallel parse: nats/ndp/diis after receiver (process-per-file done)")
        ProcessingProgress._flush()
        with ThreadPoolExecutor(
            max_workers=_extra_n, thread_name_prefix="anlz-x"
        ) as pool:
            if nats_files:
                _extra_futs["nats"] = pool.submit(
                    parse_nats_log, nats_files, _run_window, progress, "nats",
                )
            if ndp_files:
                _extra_futs["ndp"] = pool.submit(
                    parse_data_processor_log, ndp_files, _run_window, progress, "ndp",
                )
            if diis_files:
                _extra_futs["diis"] = pool.submit(
                    parse_diis_log, diis_files, _run_window, progress, "diis",
                )
            if "nats" in _extra_futs:
                _nats_r = _extra_futs["nats"].result()  # type: ignore[attr-defined]
            if "ndp" in _extra_futs:
                _dp_r = _extra_futs["ndp"].result()  # type: ignore[attr-defined]
            if "diis" in _extra_futs:
                _diis_r = _extra_futs["diis"].result()  # type: ignore[attr-defined]

    batches: list[dict] = recv_agg["batches"]
    startup: dict = recv_agg["startup"]
    levels: Counter = recv_agg["levels"]
    messages: Counter = recv_agg["messages"]
    plain = recv_agg["plain"]
    published = [batch for batch in batches if batch["publish"]]
    flows = [batch["num_flows"] for batch in batches if batch["num_flows"] is not None]
    sizes = [batch["publish"]["size_bytes"] for batch in published
             if batch["publish"]["size_bytes"] is not None]
    lags  = [batch["publish"]["lag_ms"] for batch in published
             if batch["publish"]["lag_ms"] is not None]
    hourly = aggregate(batches, "hour")
    daily = aggregate(batches, "day")
    regime = detect_regime(hourly)
    jump_hour = regime["to_hour"] if regime else None
    terminations = load_processor_terminations(processor_path)
    uuids = [batch["batch_uuid"] for batch in batches]
    mismatch = [
        batch["batch_uuid"]
        for batch in batches
        if batch["num_flows"] != batch["flow_record_count"]
    ]
    stats = startup.pop("throughput_stats", []) or []
    stats_check = None
    if stats and batches:
        last = stats[-1]
        summed = sum(
            batch["num_flows"]
            for batch in batches
            if batch["received_at"] <= last["timestamp"]
        )
        stats_check = {
            "intervals": len(stats),
            "zero_intervals": sum(1 for item in stats if item["flows_in_interval"] == 0),
            "first": stats[0],
            "last": last,
            "sum_num_flows_at_or_before_last_stats": summed,
            "counter_minus_sum_num_flows": last["total_flows_since_start"] - summed,
        }
    first_received = batches[0]["received_at"] if batches else None
    quiet_seconds = None
    if recv_agg.get("first_ts") and first_received:
        try:
            quiet_seconds = round(
                (parse_ts(first_received) - parse_ts(recv_agg["first_ts"])).total_seconds(),
                3,
            )
        except Exception:
            quiet_seconds = None

    # Helper to format log path(s) for source section
    # Handles both single Path and list[Path] arguments
    def _format_log_paths(log_arg):
        if log_arg is None:
            return None
        if isinstance(log_arg, list):
            paths = [str(p) for p in log_arg if p and p.exists()]
            return paths if paths else None  # Return None if list is empty
        return str(log_arg) if log_arg.exists() else None

    result = {
        "fetch": fetch_meta or {},
        "source": {
            "receiver_log": (
                [str(p) for p in receiver_files] if len(receiver_files) > 1
                else (str(receiver_files[0]) if receiver_files else str(receiver_path))
            ),
            "processor_log": _format_log_paths(data_processor_log) or _format_log_paths(processor_path),
            "json_lines": recv_agg["kept_records"],
            "skipped_debug_lines": recv_agg["skipped_debug"],
            "plain_lines": [{"line": line_no, "text": text} for line_no, text in plain],
            "levels": dict(levels),
            "messages": messages.most_common(),
            "log_start": recv_agg.get("first_ts"),
            "log_end": recv_agg.get("last_ts"),
            "analysis_since": since.isoformat() if since else None,
            # When the user asks for "last Nh" with open end, pin until to analyse time
            # so the UI can show an exact window (never a literal "now"/"nownow").
            "analysis_until": (
                until.isoformat() if until
                else (fetch_meta or {}).get("analysed_at")
            ),
            "requested_window": {
                "since": since.isoformat() if since else None,
                "until": until.isoformat() if until else None,
                "until_is_open": bool(since and not until),
            },
        },
        "startup": startup,
        "identity": {
            "hosts": distribution(batches, "host"),
            "clusters": distribution(batches, "cluster"),
            "subjects": distribution(
                [{"subject": batch["publish"]["subject"] if batch["publish"] else None} for batch in batches],
                "subject",
            ),
            "ack_values": Counter(
                str(batch["publish"]["ack"]) if batch["publish"] else "missing" for batch in batches
            ).most_common(),
            "unique_batch_uuids": len(set(uuids)),
            "duplicate_batch_uuids": len(uuids) - len(set(uuids)),
            "num_flows_mismatch_flow_record_count": len(mismatch),
        },
        "totals": {
            "batches_received": len(batches),
            "batches_published": len(published),
            "flows": int(sum(flows)),
            "bytes": int(sum(sizes)),
            "gibibytes": round(sum(sizes) / (1024**3), 6) if sizes else 0,
            "flows_summary": summary(flows),
            "bytes_summary": summary(sizes),
            "bytes_per_flow_summary": summary(
                [batch["publish"]["bytes_per_flow"] for batch in published
                 if batch["publish"]["bytes_per_flow"] is not None]
            ),
            "publish_lag_ms_summary": summary(lags),
            "quiet_seconds_before_first_batch": quiet_seconds,
        },
        "daily": daily,
        "hourly": hourly,
        "per_cluster": per_group_stats(batches, "cluster"),
        "per_host": per_group_stats(batches, "host"),
        "flows_histogram": flows_histogram(batches),
        "rate_analysis": rate_analysis(batches),
        "error_log_entries": recv_agg["errors"],
        "receive_gaps_outside_100_to_130_seconds": gaps(batches, 100, 130),
        "volume_regime": {"jump": regime, "windows": split_regimes(batches, jump_hour)},
        "throughput_stats_check": stats_check,
        "processor_reconciliation": reconcile(batches, terminations),
        "samples": {
            "first": batches[0] if batches else None,
            "largest_by_flows": max(batches, key=lambda batch: batch["num_flows"] or 0) if batches else None,
            "largest_by_bytes": max(
                published, key=lambda batch: batch["publish"]["size_bytes"] or 0
            )
            if published
            else None,
            "last": batches[-1] if batches else None,
        },
    }

    # Pipeline extras were parsed in parallel above (when files exist).
    if _nats_r is not None or _dp_r is not None or _diis_r is not None:
        _cinfo = (fetch_meta or {}).get("nats_consumer_info") or {}
        if _nats_r is not None and _cinfo:
            for _k in ("consumer_num_pending", "consumer_num_ack_pending", "consumer_info_source"):
                if _cinfo.get(_k) is not None:
                    _nats_r[_k] = _cinfo.get(_k)
            if _cinfo.get("error"):
                _nats_r["consumer_info_error"] = _cinfo.get("error")
        result["pipeline"] = build_pipeline_report(result, _nats_r, _dp_r, _diis_r)
        result["_nats_parse"] = _nats_r or {}
        result["_dp_parse"] = _dp_r or {}
        result["_diis_parse"] = _diis_r or {}

    return result, batches



# ─────────────────────────────────────────────────────────────────────────────
#  Output writers
# ─────────────────────────────────────────────────────────────────────────────

def write_hourly_csv(path: Path, hourly: list[dict]) -> None:
    fields = [
        "hour", "batches", "flows",
        "flows_min", "flows_mean", "flows_max",
        "bytes", "bytes_per_flow_mean",
        "lag_ms_median", "lag_ms_p95", "lag_ms_max",
        "acks", "empty_cluster",
    ]
    with path.open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields)
        writer.writeheader()
        for row in hourly:
            writer.writerow(
                {
                    "hour": row["hour"],
                    "batches": row["batches"],
                    "flows": row["flows"],
                    "flows_min": row["flows_summary"].get("min"),
                    "flows_mean": row["flows_summary"].get("mean"),
                    "flows_max": row["flows_summary"].get("max"),
                    "bytes": row["bytes"],
                    "bytes_per_flow_mean": row["bytes_per_flow_summary"].get("mean"),
                    "lag_ms_median": row["lag_ms_summary"].get("median"),
                    "lag_ms_p95": row["lag_ms_summary"].get("p95"),
                    "lag_ms_max": row["lag_ms_summary"].get("max"),
                    "acks": row["acks"],
                    "empty_cluster": row["empty_cluster"],
                }
            )


def write_batches(path: Path, report_batches: list[dict]) -> None:
    fields = [
        "received_at", "published_at", "lag_ms",
        "batch_uuid", "host", "cluster",
        "num_flows", "flow_record_count",
        "size_bytes", "bytes_per_flow", "subject", "ack",
    ]
    with path.open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields)
        writer.writeheader()
        for batch in report_batches:
            publish = batch.get("publish") or {}
            writer.writerow(
                {
                    "received_at": batch["received_at"],
                    "published_at": publish.get("published_at"),
                    "lag_ms": publish.get("lag_ms"),
                    "batch_uuid": batch["batch_uuid"],
                    "host": batch["host"],
                    "cluster": batch["cluster"],
                    "num_flows": batch["num_flows"],
                    "flow_record_count": batch["flow_record_count"],
                    "size_bytes": publish.get("size_bytes"),
                    "bytes_per_flow": publish.get("bytes_per_flow"),
                    "subject": publish.get("subject"),
                    "ack": publish.get("ack"),
                }
            )


def fmt_num(value) -> str:
    if isinstance(value, float):
        return f"{value:,.3f}".rstrip("0").rstrip(".")
    if isinstance(value, int):
        return f"{value:,}"
    return str(value)


def bar(value: int, max_value: int, width: int = 20) -> str:
    if not max_value:
        return ""
    filled = round(value / max_value * width)
    return "█" * filled + "░" * (width - filled)


def write_markdown(path: Path, report: dict) -> None:  # noqa: C901
    totals = report["totals"]
    identity = report["identity"]
    src = report["source"]
    fetch = report.get("fetch") or {}
    rate = report.get("rate_analysis") or {}
    errors = report.get("error_log_entries") or []

    lines: list[str] = [
        "# Network Log Receiver — Analysis Report",
        "",
    ]

    # ── Fetch / source info ──────────────────────────────────────────────────
    if fetch:
        lines += [
            "## Fetch Info",
            "",
            f"| Key | Value |",
            f"|---|---|",
        ]
        for k, v in fetch.items():
            lines.append(f"| {k} | `{v}` |")
        lines.append("")

    lines += [
        "## Source",
        "",
        f"- **Log file:** `{src['receiver_log']}`",
        f"- **Window:** {src['log_start']}  →  {src['log_end']}",
        f"- **JSON lines:** {fmt_num(src['json_lines'])}",
    ]
    if src["processor_log"]:
        if isinstance(src["processor_log"], list):
            lines.append(f"- **Processor logs:** {len(src['processor_log'])} file(s)")
            for plog in src["processor_log"]:
                lines.append(f"  - `{plog}`")
        else:
            lines.append(f"- **Processor log:** `{src['processor_log']}`")
    level_str = "  ".join(f"{k}: {v}" for k, v in src["levels"].items())
    lines += [f"- **Log levels:** {level_str}", ""]

    # ── Totals ───────────────────────────────────────────────────────────────
    lines += [
        "## Totals",
        "",
        f"| Metric | Value |",
        f"|---|---|",
        f"| Batches received | {fmt_num(totals['batches_received'])} |",
        f"| Batches published | {fmt_num(totals['batches_published'])} |",
        f"| Unpaired (no publish) | {fmt_num(totals['batches_received'] - totals['batches_published'])} |",
        f"| Flow records | {fmt_num(totals['flows'])} |",
        f"| Bytes published | {fmt_num(totals['bytes'])} ({totals['gibibytes']} GiB) |",
        f"| Quiet seconds before first batch | {fmt_num(totals['quiet_seconds_before_first_batch'])} |",
        "",
        "### Flows per batch",
        "",
        f"| min | mean | median | p90 | p95 | p99 | max |",
        f"|---:|---:|---:|---:|---:|---:|---:|",
        "| {} | {} | {} | {} | {} | {} | {} |".format(
            fmt_num(totals['flows_summary'].get('min')),
            fmt_num(totals['flows_summary'].get('mean')),
            fmt_num(totals['flows_summary'].get('median')),
            fmt_num(totals['flows_summary'].get('p90')),
            fmt_num(totals['flows_summary'].get('p95')),
            fmt_num(totals['flows_summary'].get('p99')),
            fmt_num(totals['flows_summary'].get('max')),
        ),
        "",
        "### Publish lag (ms)",
        "",
        f"| min | mean | median | p90 | p95 | p99 | max |",
        f"|---:|---:|---:|---:|---:|---:|---:|",
        "| {} | {} | {} | {} | {} | {} | {} |".format(
            fmt_num(totals['publish_lag_ms_summary'].get('min')),
            fmt_num(totals['publish_lag_ms_summary'].get('mean')),
            fmt_num(totals['publish_lag_ms_summary'].get('median')),
            fmt_num(totals['publish_lag_ms_summary'].get('p90')),
            fmt_num(totals['publish_lag_ms_summary'].get('p95')),
            fmt_num(totals['publish_lag_ms_summary'].get('p99')),
            fmt_num(totals['publish_lag_ms_summary'].get('max')),
        ),
        "",
        "### Bytes per flow",
        "",
        f"| min | mean | median | p95 | max |",
        f"|---:|---:|---:|---:|---:|",
        "| {} | {} | {} | {} | {} |".format(
            fmt_num(totals['bytes_per_flow_summary'].get('min')),
            fmt_num(totals['bytes_per_flow_summary'].get('mean')),
            fmt_num(totals['bytes_per_flow_summary'].get('median')),
            fmt_num(totals['bytes_per_flow_summary'].get('p95')),
            fmt_num(totals['bytes_per_flow_summary'].get('max')),
        ),
        "",
    ]

    # ── Rate analysis ────────────────────────────────────────────────────────
    if rate:
        peak = rate.get("peak_minute") or {}
        lines += [
            "## Rate Analysis",
            "",
            f"| Metric | Value |",
            f"|---|---|",
            f"| Log span | {fmt_num(rate.get('span_minutes'))} minutes |",
            f"| Avg flows / minute | {fmt_num(rate.get('avg_flows_per_minute'))} |",
            f"| Active minutes | {fmt_num(rate.get('active_minutes'))} |",
            f"| Zero-flow minutes | {fmt_num(rate.get('zero_flow_minutes'))} |",
            f"| Peak minute | {peak.get('minute', '—')} ({fmt_num(peak.get('flows', 0))} flows) |",
            "",
        ]

    # ── Batch size histogram ─────────────────────────────────────────────────
    hist = report.get("flows_histogram") or []
    if hist:
        max_count = max(row["count"] for row in hist) if hist else 1
        lines += ["## Batch-size Distribution (flows per batch)", ""]
        lines.append("| Flow range | Count | Bar |")
        lines.append("|---|---:|---|")
        for row in hist:
            lines.append(f"| {row['range']} | {row['count']} | {bar(row['count'], max_count)} |")
        lines.append("")

    # ── Identity ─────────────────────────────────────────────────────────────
    lines += [
        "## Identity",
        "",
        f"- **Unique batch UUIDs:** {identity['unique_batch_uuids']} "
        f"(duplicates: **{identity['duplicate_batch_uuids']}**)",
        f"- **numFlows ≠ flowRecordCount:** {identity['num_flows_mismatch_flow_record_count']} batches",
        f"- **Ack values:** {dict(identity['ack_values'])}",
        "",
    ]

    # ── Per-cluster breakdown ────────────────────────────────────────────────
    per_cluster = report.get("per_cluster") or []
    if per_cluster:
        lines += ["## Per-Cluster Breakdown", ""]
        lines.append("| Cluster | Batches | Published | Total flows | Mean flows | Max flows | Total bytes | Median lag ms | P95 lag ms | Max lag ms |")
        lines.append("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
        for row in per_cluster:
            lines.append(
                f"| {row['cluster']} "
                f"| {fmt_num(row['batches'])} "
                f"| {fmt_num(row['batches_published'])} "
                f"| {fmt_num(row['total_flows'])} "
                f"| {fmt_num(row['flows_mean'])} "
                f"| {fmt_num(row['flows_max'])} "
                f"| {fmt_num(row['total_bytes'])} "
                f"| {fmt_num(row['lag_ms_median'])} "
                f"| {fmt_num(row['lag_ms_p95'])} "
                f"| {fmt_num(row['lag_ms_max'])} |"
            )
        lines.append("")

    # ── Per-host breakdown ───────────────────────────────────────────────────
    per_host = report.get("per_host") or []
    if per_host:
        lines += ["## Per-Host Breakdown", ""]
        lines.append("| Host | Batches | Total flows | Mean flows | Median lag ms | P95 lag ms |")
        lines.append("|---|---:|---:|---:|---:|---:|")
        for row in per_host:
            lines.append(
                f"| {row['host']} "
                f"| {fmt_num(row['batches'])} "
                f"| {fmt_num(row['total_flows'])} "
                f"| {fmt_num(row['flows_mean'])} "
                f"| {fmt_num(row['lag_ms_median'])} "
                f"| {fmt_num(row['lag_ms_p95'])} |"
            )
        lines.append("")

    # ── Subjects ─────────────────────────────────────────────────────────────
    lines += ["## JetStream Subjects", ""]
    for entry in identity["subjects"]:
        lines.append(f"- `{entry['value']}`: **{fmt_num(entry['count'])}** batches")
    lines.append("")

    # ── Daily ────────────────────────────────────────────────────────────────
    lines += [
        "## Daily",
        "",
        "| Day | Batches | Flows | Mean flows/batch | Total bytes | Median lag ms | Acks |",
        "|---|---:|---:|---:|---:|---:|---:|",
    ]
    for row in report["daily"]:
        lines.append(
            f"| {row['day']} | {row['batches']} | {fmt_num(row['flows'])} | "
            f"{row['flows_summary'].get('mean')} | {fmt_num(row['bytes'])} | "
            f"{row['lag_ms_summary'].get('median')} | {row['acks']} |"
        )
    lines.append("")

    # ── Hourly ───────────────────────────────────────────────────────────────
    lines += [
        "## Hourly",
        "",
        "| Hour (UTC) | Batches | Flows | Flows mean | Bytes | Lag median ms | Lag p95 ms | Acks |",
        "|---|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for row in report["hourly"]:
        lines.append(
            f"| {row['hour']} "
            f"| {row['batches']} "
            f"| {fmt_num(row['flows'])} "
            f"| {row['flows_summary'].get('mean')} "
            f"| {fmt_num(row['bytes'])} "
            f"| {row['lag_ms_summary'].get('median')} "
            f"| {row['lag_ms_summary'].get('p95')} "
            f"| {row['acks']} |"
        )
    lines.append("")

    # ── Volume regime ────────────────────────────────────────────────────────
    lines += ["## Volume Regime", ""]
    jump = report["volume_regime"]["jump"]
    if jump:
        lines.append(
            f"- Mean flows/batch jumped from **{jump['from_mean_flows']}** at {jump['from_hour']} "
            f"to **{jump['to_mean_flows']}** at {jump['to_hour']}."
        )
    else:
        lines.append("- No significant volume regime change detected.")
    for window in report["volume_regime"]["windows"]:
        lines.append(
            f"- {window['window']}: {fmt_num(window['batches'])} batches, "
            f"{fmt_num(window['flows'])} flows, mean {window['flows_summary'].get('mean')}"
        )
    lines.append("")

    # ── Receive gaps ─────────────────────────────────────────────────────────
    gap_rows = report["receive_gaps_outside_100_to_130_seconds"]
    lines += ["## Receive Gaps (outside 100–130 s)", ""]
    if not gap_rows:
        lines.append("- None — all inter-batch intervals were within 100–130 s.")
    else:
        lines += [
            f"**{len(gap_rows)} gap(s) detected.**",
            "",
            "| Gap (s) | From | To | Flows before | Flows after |",
            "|---:|---|---|---:|---:|",
        ]
        for gap in gap_rows[:50]:
            lines.append(
                f"| {gap['gap_seconds']} "
                f"| {gap['from']} "
                f"| {gap['to']} "
                f"| {gap['from_flows']} "
                f"| {gap['to_flows']} |"
            )
        if len(gap_rows) > 50:
            lines.append(f"\n_(showing first 50 of {len(gap_rows)} gaps)_")
    lines.append("")

    # ── Errors ───────────────────────────────────────────────────────────────
    lines += ["## Error / Warning Log Entries", ""]
    if not errors:
        lines.append("- No error or warning lines found. ✓")
    else:
        lines.append(f"**{len(errors)} error/warn line(s):**")
        lines.append("")
        lines.append("| Line | Level | Timestamp | Caller | Message | Fields |")
        lines.append("|---:|---|---|---|---|---|")
        for e in errors[:100]:
            fields_str = ", ".join(f"{k}={v}" for k, v in (e.get("fields") or {}).items())
            lines.append(
                f"| {e['line']} "
                f"| **{e['level']}** "
                f"| {e['timestamp']} "
                f"| `{e['caller']}` "
                f"| {e['msg']} "
                f"| {fields_str} |"
            )
    lines.append("")

    # ── Processor reconciliation ─────────────────────────────────────────────
    recon = report["processor_reconciliation"]
    lines += ["## Processor Reconciliation", ""]
    if not recon:
        lines.append("- No processor log was provided.")
    else:
        lines += [
            f"| Metric | Value |",
            f"|---|---|",
            f"| Terminations | {fmt_num(recon['processor_terminations'])} |",
            f"| First | {recon['processor_first']} |",
            f"| Last | {recon['processor_last']} |",
            f"| Overlap batches | {fmt_num(recon['receiver_batches_in_overlap'])} |",
            f"| Overlap flows | {fmt_num(recon['receiver_flows_in_overlap'])} |",
            f"| After processor log | {fmt_num(recon['receiver_batches_after_processor_log'])} batches, "
            f"{fmt_num(recon['receiver_flows_after_processor_log'])} flows |",
            f"| Published − terminated | {recon['count_delta_published_minus_terminated']} |",
            f"| First publish→first terminate | {recon['first_publish_to_first_terminate_ms']} ms |",
            f"| Error signatures | {recon['error_signatures']} |",
            f"| Pipeline / worker | {recon['processor_pipeline']} / {recon['processor_worker']} |",
        ]
    lines.append("")

    # ── Throughput counter ───────────────────────────────────────────────────
    check = report["throughput_stats_check"]
    if check:
        lines += [
            "## Throughput Counter",
            "",
            f"| Metric | Value |",
            f"|---|---|",
            f"| Intervals | {check['intervals']} ({check['zero_intervals']} at zero flows) |",
            f"| First | {check['first']['timestamp']} — {fmt_num(check['first']['total_flows_since_start'])} flows |",
            f"| Last | {check['last']['timestamp']} — {fmt_num(check['last']['total_flows_since_start'])} flows |",
            f"| Counter − summed numFlows | {check['counter_minus_sum_num_flows']} |",
            "",
        ]

    # ── Startup events ───────────────────────────────────────────────────────
    startup = report.get("startup") or {}
    events = startup.get("events") or []
    if events:
        lines += ["## Startup Events (first 40)", ""]
        lines.append("| Line | Timestamp | Caller | Message | Key fields |")
        lines.append("|---:|---|---|---|---|")
        for ev in events:
            fields_str = ", ".join(f"{k}={v}" for k, v in (ev.get("fields") or {}).items())
            lines.append(
                f"| {ev['line']} | {ev['timestamp']} | `{ev['caller']}` | {ev['msg']} | {fields_str} |"
            )
        lines.append("")
        orphans = startup.get("orphan_publishes", 0)
        unpaired = startup.get("unpaired_receives", 0)
        lines += [
            f"- Orphan publishes (no preceding receive): **{orphans}**",
            f"- Unpaired receives (no following publish): **{unpaired}**",
            "",
        ]

    # ── Unknown / new message patterns ───────────────────────────────────────
    unknown = (report.get("startup") or {}).get("unknown_msgs") or []
    if unknown:
        lines += ["## ⚠ Unrecognised Message Patterns (new in this log)", ""]
        lines.append("These messages were not matched by the parser. "
                     "A schema update may have introduced new log keys.")
        lines.append("")
        lines.append("| Message | Count |")
        lines.append("|---|---:|")
        for entry in unknown:
            lines.append(f"| `{entry['msg']}` | {entry['count']} |")
        lines.append("")

    # ── Samples ──────────────────────────────────────────────────────────────
    lines += ["## Sample Batches", ""]
    for label, sample in report["samples"].items():
        if not sample:
            continue
        publish = sample.get("publish") or {}
        lines.append(
            f"**{label}** — {sample['received_at']}  "
            f"uuid `{sample['batch_uuid']}`  "
            f"host `{sample['host']}`  "
            f"cluster `{sample['cluster']}`  "
            f"flows {sample['num_flows']}  "
            f"bytes {publish.get('size_bytes')}  "
            f"lag {publish.get('lag_ms')} ms  "
            f"subject `{publish.get('subject')}`  "
            f"ack {publish.get('ack')}"
        )
    lines.append("")

    path.write_text("\n".join(lines))


# ─────────────────────────────────────────────────────────────────────────────
#  Entry point
# ─────────────────────────────────────────────────────────────────────────────

def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pc-ip", default=PC_IP, help="Prism Central IP (default: %(default)s)")
    parser.add_argument("--pc-user", default=PC_SSH_USER, help="PC SSH user (default: %(default)s)")
    parser.add_argument("--pc-pass", default=PC_SSH_PASS, help="PC SSH password")
    parser.add_argument(
        "--fetch-fresh",
        action=argparse.BooleanOptionalAction,
        default=FETCH_FRESH,
        help="Fetch kubeconfig + log from PC before analysing (default: %(default)s)",
    )
    parser.add_argument("--kubeconfig", type=Path, default=KUBECONFIG_FILE,
                        help="Path to save/reuse kubeconfig (default: %(default)s)")
    parser.add_argument("--receiver", type=Path, default=RECEIVER_LOG_FILE,
                        help="Local receiver log path (default: %(default)s)")
    parser.add_argument("--processor", type=Path, default=PROCESSOR_LOG_FILE,
                        help="Optional ncm-data-processor log (default: %(default)s)")
    parser.add_argument("--out-dir", type=Path, default=Path("."),
                        help="Directory for json, csv, and markdown output")
    parser.add_argument(
        "--pod-keywords",
        default=",".join([LOG_RECEIVER_KEYWORD] + EXTRA_POD_KEYWORDS),
        help=(
            "Comma-separated pod-name keywords to fetch when --fetch-fresh is active. "
            "The first keyword is used as the primary receiver log; "
            "the rest are fetched and saved to <out-dir>/<keyword>.log. "
            "(default: %(default)s)"
        ),
    )
    parser.add_argument(
        "--since", default=None,
        help=(
            "Only analyse log records at or after this time. "
            "Accepts an ISO 8601 timestamp (e.g. '2026-10-21T00:00:00Z') "
            "or a relative offset (e.g. '24h', '6h', '1h', '7d')."
        ),
    )
    parser.add_argument(
        "--until", default=None,
        help=(
            "Only analyse log records at or before this time. "
            "Accepts an ISO 8601 timestamp or a relative offset. "
            "Defaults to now (no upper bound)."
        ),
    )
    args = parser.parse_args()

    _since = parse_time_arg(args.since)
    _until = parse_time_arg(args.until)

    # Resolved config (CLI overrides module-level defaults)
    _pc_ip       = args.pc_ip
    _pc_user     = args.pc_user
    _pc_pass     = args.pc_pass
    _fetch_fresh = args.fetch_fresh
    _kubeconfig  = args.kubeconfig
    receiver_path = args.receiver

    fetch_meta: dict = {
        "fetch_fresh": _fetch_fresh,
        "pc_ip": _pc_ip,
        "analysed_at": datetime.now(timezone.utc).isoformat(),
    }

    if _fetch_fresh:
        log.info("FETCH_FRESH=True — fetching log from PC %s", _pc_ip)
        kc = _kubeconfig
        if kc.exists():
            log.info("Re-using existing kubeconfig: %s", kc)
            fetch_meta["kubeconfig_source"] = "reused"
        else:
            log.info("Fetching kubeconfig …")
            fetch_kubeconfig(_pc_ip, _pc_user, _pc_pass, kc)
            fetch_meta["kubeconfig_source"] = "fresh"
        fetch_meta["kubeconfig_file"] = str(kc)

        # Parse pod keywords: first = primary receiver, rest = additional pods
        all_keywords = [k.strip() for k in args.pod_keywords.split(",") if k.strip()]
        primary_keyword = all_keywords[0] if all_keywords else LOG_RECEIVER_KEYWORD
        extra_keywords  = all_keywords[1:]

        log.info(
            "Discovering receiver log path(s) inside pod (keyword: %s, include rotated/.gz) …",
            primary_keyword,
        )
        remote_paths = discover_all_log_paths(
            kc, FLUENTD_NAMESPACE, FLUENTD_POD,
            FLUENTD_LOG_BASE, primary_keyword, LOG_RECEIVER_FILENAME,
            since=_since, until=_until, include_rotated=True,
        )
        if not remote_paths:
            log.error(
                "No log files found for primary keyword '%s' under '%s' in pod %s "
                "(active + rotated/gz) for the selected time window.",
                primary_keyword, FLUENTD_LOG_BASE, FLUENTD_POD,
            )
            sys.exit(1)
        fetch_meta["remote_log_paths"] = remote_paths
        fetch_meta["replica_count"] = len(remote_paths)
        fetch_meta["rotated_or_gz_count"] = sum(
            1 for p in remote_paths if _rotation_closed_ts(Path(p).name)
        )

        log.info(
            "Fetching primary receiver log from %d file(s) "
            "(%d rotated/gz, rest active replicas) …",
            len(remote_paths),
            fetch_meta["rotated_or_gz_count"],
        )
        # Save each receiver replica as its own file for inspection
        receiver_replica_paths, _recv_bytes = fetch_replica_logs(
            kc, FLUENTD_NAMESPACE, FLUENTD_POD, remote_paths, args.out_dir,
        )
        _excluded_replicas: list[str] = []
        if _since or _until:
            receiver_replica_paths, _pruned_recv = _prune_replica_files_outside_window(
                receiver_replica_paths, _since, _until,
            )
            if _pruned_recv:
                _excluded_replicas.extend(p.name for p in _pruned_recv)
                log.info(
                    "Excluded %d/%d receiver replica(s) outside time window "
                    "(files kept on disk for wider re-analysis)",
                    len(_pruned_recv), len(receiver_replica_paths) + len(_pruned_recv),
                )
        fetch_meta["log_size_bytes"] = _recv_bytes
        fetch_meta["replica_files"] = [str(p) for p in receiver_replica_paths]
        fetch_meta["excluded_replicas"] = _excluded_replicas
        # Analyse per-replica files directly — no merged file.log (avoids
        # doubling disk I/O and a second full read for CSV).
        if receiver_replica_paths:
            # Keep --receiver pointing at the first replica for legacy callers /
            # existence checks; build() prefers fetch_meta["replica_files"].
            receiver_path = receiver_replica_paths[0]
            log.info(
                "Skipping merged file.log — will analyse %d receiver file(s) directly",
                len(receiver_replica_paths),
            )
        elif not receiver_path.exists():
            log.error("No receiver replica files fetched and %s missing", receiver_path)
            sys.exit(1)

        # Fetch additional pod logs (best-effort; non-fatal if not found)
        args.out_dir.mkdir(parents=True, exist_ok=True)
        fetched_extra: list[dict] = []
        for kw in extra_keywords:
            try:
                log.info(
                    "Discovering log path(s) for extra pod keyword '%s' "
                    "(include rotated/.gz) …",
                    kw,
                )
                extra_paths = discover_all_log_paths(
                    kc, FLUENTD_NAMESPACE, FLUENTD_POD,
                    FLUENTD_LOG_BASE, kw, LOG_RECEIVER_FILENAME,
                    since=_since, until=_until, include_rotated=True,
                )
                if not extra_paths:
                    log.warning("No log files found for keyword '%s' — skipping", kw)
                    continue
                log.info(
                    "Fetching extra log '%s' from %d replica(s) as individual files …",
                    kw, len(extra_paths),
                )
                replica_local_paths, total_extra_bytes = fetch_replica_logs(
                    kc, FLUENTD_NAMESPACE, FLUENTD_POD, extra_paths, args.out_dir,
                )
                # Keep ALL replicas for NATS / NDP / DIIS. Line-level run_window
                # filtering drops out-of-range events; excluding whole files here
                # previously hid in-window data and still let stale errors through.
                _noted_outside: list[str] = []
                if _since or _until:
                    _kept_extra, _out_extra = _prune_replica_files_outside_window(
                        list(replica_local_paths), _since, _until,
                    )
                    if _out_extra:
                        _noted_outside = [p.name for p in _out_extra]
                        log.info(
                            "Note: %d/%d '%s' replica(s) look fully outside the "
                            "window — still analysing all %d (window filter applies)",
                            len(_out_extra),
                            len(replica_local_paths),
                            kw,
                            len(replica_local_paths),
                        )
                        # Still record names for the historical accordion (not skipped).
                        fetch_meta.setdefault("excluded_replicas", [])
                        fetch_meta["excluded_replicas"].extend(
                            f"{kw}:{n} (noted out-of-window, still analysed)"
                            for n in _noted_outside
                        )
                    # Intentionally do not shrink replica_local_paths.
                fetched_extra.append({
                    "keyword": kw,
                    "replica_files": [str(p) for p in replica_local_paths],
                    "size_bytes": total_extra_bytes,
                    "replicas": len(replica_local_paths),
                    "replica_paths": extra_paths,
                    "noted_out_of_window": _noted_outside,
                })
                log.info(
                    "Extra pod log '%s' saved → %d file(s) in %s",
                    kw, len(replica_local_paths), args.out_dir,
                )
            except Exception as exc:
                log.warning("Could not fetch log for '%s': %s — skipping", kw, exc)
        if fetched_extra:
            fetch_meta["extra_pod_logs"] = fetched_extra
    else:
        log.info("FETCH_FRESH=False — using local files")
        if not receiver_path.exists():
            log.error(
                "FETCH_FRESH=False but '%s' does not exist.  "
                "Set FETCH_FRESH=True or copy the log here manually.",
                receiver_path,
            )
            sys.exit(1)
        log.info("Using existing log: %s (%.1f KB)", receiver_path, receiver_path.stat().st_size / 1024)
        fetch_meta["log_size_bytes"] = receiver_path.stat().st_size

    processor_path = args.processor if args.processor.exists() else None

    # Auto-discover extra service logs from the output directory (if already fetched).
    # New layout: individual per-replica files (no merged file).
    # Legacy layout: single merged <keyword>.log (backward compat for --no-fetch-fresh).
    _out = args.out_dir

    def _find_extra_list(keyword: str) -> "list[Path]":
        """Return list of log Paths for *keyword*, preferring per-replica files."""
        # 1. Per-replica files recorded in fetch_meta (most accurate)
        if "extra_pod_logs" in fetch_meta:
            for entry in fetch_meta["extra_pod_logs"]:
                if entry.get("keyword") == keyword:
                    paths_from_meta = [Path(p) for p in entry.get("replica_files", []) if Path(p).is_file()]
                    if paths_from_meta:
                        return paths_from_meta
        # 2. Fall back to legacy merged file (backward compat)
        safe = keyword.replace("/", "_").replace(" ", "_")
        for candidate in [_out / f"{safe}.log", receiver_path.parent / f"{safe}.log"]:
            if candidate.is_file():
                return [candidate]
        return []

    _nats_paths = _find_extra_list("nats")
    _dp_paths   = _find_extra_list("ncm-network-log-data-processor")
    _diis_paths = _find_extra_list("diis")

    # Best-effort live IPFIX consumer lag (does not scale nats-box).
    _kc_for_nats = _kubeconfig if _kubeconfig.exists() else None
    if _kc_for_nats is None and (fetch_meta.get("kubeconfig_file")):
        _cand = Path(fetch_meta["kubeconfig_file"])
        if _cand.is_file():
            _kc_for_nats = _cand
    if _kc_for_nats is not None:
        log.info("Querying NATS IPFIX consumer lag (best-effort) …")
        _cinfo = query_nats_ipfix_consumer(_kc_for_nats)
        fetch_meta["nats_consumer_info"] = _cinfo
        if _cinfo.get("consumer_num_pending") is not None or _cinfo.get("consumer_num_ack_pending") is not None:
            log.info(
                "NATS consumer lag: pending=%s ack_pending=%s (%s)",
                _cinfo.get("consumer_num_pending"),
                _cinfo.get("consumer_num_ack_pending"),
                _cinfo.get("consumer_info_source"),
            )
        elif _cinfo.get("error"):
            log.info("NATS consumer info unavailable: %s", _cinfo["error"])

    if _since or _until:
        log.info(
            "Time range: %s → %s",
            _since.isoformat() if _since else "start of log",
            _until.isoformat() if _until else "end of log",
        )
    args.out_dir.mkdir(parents=True, exist_ok=True)
    json_path  = args.out_dir / "network_receiver_analysis.json"
    hourly_path= args.out_dir / "network_receiver_hourly.csv"
    batch_path = args.out_dir / "network_receiver_batches.csv"
    md_path    = args.out_dir / "network_receiver_analysis.md"

    log.info("Analysing …")
    report, batches = build(
        receiver_path, processor_path, fetch_meta,
        nats_log=_nats_paths or None,
        data_processor_log=_dp_paths or None,
        diis_log=_diis_paths or None,
        since=_since,
        until=_until,
        batches_csv_path=batch_path,
    )

    # Pipeline report is now built inside build() — just log the root cause if present
    pipeline_report = report.get("pipeline") or {}
    if pipeline_report.get("root_cause"):
        log.info("Pipeline root cause: %s", pipeline_report["root_cause"])

    json_path.write_text(json.dumps(report, indent=2) + "\n")
    write_hourly_csv(hourly_path, report["hourly"])
    # Batches CSV already spilled incrementally during receiver parse; rewrite
    # only if nothing was written (e.g. zero batches).
    if not batch_path.is_file() or batch_path.stat().st_size == 0:
        write_batches(batch_path, batches)
    write_markdown(md_path, report)

    totals = report["totals"]
    print(f"\nbatches received={totals['batches_received']}  published={totals['batches_published']}")
    print(f"flows {fmt_num(totals['flows'])}  bytes {fmt_num(totals['bytes'])}")
    rate = report.get("rate_analysis") or {}
    if rate.get("avg_flows_per_minute"):
        print(f"avg rate {fmt_num(rate['avg_flows_per_minute'])} flows/min  span {rate['span_minutes']} min")
    errs = report.get("error_log_entries") or []
    if errs:
        print(f"⚠  {len(errs)} error/warn line(s) found — see report for details")
    print(f"\nwrote {json_path}")
    print(f"wrote {hourly_path}")
    print(f"wrote {batch_path}")
    print(f"wrote {md_path}")


if __name__ == "__main__":
    main()
