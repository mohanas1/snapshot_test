"""Web UI to configure and run bulk VM snapshots; logs per run with download."""

from __future__ import annotations

import json
import logging
import logging.handlers
import os
import re
import shutil
import socket
import statistics
import subprocess
import sys
import tempfile
import threading
import time
import tarfile
import uuid
import datetime as dt
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

import requests
from flask import Flask, abort, jsonify, redirect, render_template, request, send_file, url_for
from flask_socketio import SocketIO

from snapshot_runner import RANDOM_CRASH_OR_APP, RunCancelled, SnapshotConfig, run_snapshots
from vm_disk_runner import (
    DiskOpConfig,
    _build_cluster_pe_ip_map,
    build_guest_disk_worklist,
    normalize_guest_dd_bs,
    preview_guest_disk_targets,
    run_disk_ops,
)
from vm_power_runner import PowerOpConfig, run_power_operations
from vm_inventory import fetch_vm_inventory_rows, summarize_inventory_rows
import recovery_points_analyzer
import recovery_points_cache

_DISK_OP_MODES = frozenset({"create", "add", "update", "delete", "random_mix"})
from run_history import append_record, load_records

app = Flask(__name__)
app.config["MAX_CONTENT_LENGTH"] = 1 * 1024 * 1024
app.config["TEMPLATES_AUTO_RELOAD"] = True
socketio = SocketIO(app, cors_allowed_origins="*")

PROJECT_DIR = Path(__file__).resolve().parent
LOG_DIR = PROJECT_DIR / "logs"
LOG_DIR.mkdir(exist_ok=True)
RUN_LOG_DIR = LOG_DIR / "runs"
CG_LIVE_LOG_DIR = LOG_DIR / "cg_namespace_live"
FETCH_LOG_DIR = LOG_DIR / "fetch"
POWER_LOG_DIR = LOG_DIR / "power"
OPS_LOG_DIR = LOG_DIR / "ops"
for _d in (RUN_LOG_DIR, CG_LIVE_LOG_DIR, FETCH_LOG_DIR, POWER_LOG_DIR, OPS_LOG_DIR):
    _d.mkdir(parents=True, exist_ok=True)

# Global variable to store uploaded microservice files list (for UI display)
uploaded_microservice_files = ""

# Log collection jobs history
LOG_JOBS_HISTORY_FILE = PROJECT_DIR / "data" / "log_jobs_history.jsonl"
LOG_JOBS_HISTORY_FILE.parent.mkdir(exist_ok=True)

# IPFIX traffic jobs history
IPFIX_JOBS_HISTORY_FILE = PROJECT_DIR / "data" / "ipfix_jobs_history.jsonl"
IPFIX_JOBS_HISTORY_FILE.parent.mkdir(exist_ok=True)

# NATS Stream monitoring
NATS_STREAM_DATA_DIR = PROJECT_DIR / "data" / "nats_streams"
NATS_STREAM_DATA_DIR.mkdir(parents=True, exist_ok=True)
NATS_PC_CONFIG_FILE = NATS_STREAM_DATA_DIR / "pc_configs.json"
KUBECONFIG_DIR = PROJECT_DIR / "kubeconfigs"
KUBECONFIG_DIR.mkdir(exist_ok=True)

# Setup SEPARATE log files for each operation type
LOG_FILES = {
    'app': OPS_LOG_DIR / "app.log",              # General Flask app logs
    'snapshots': OPS_LOG_DIR / "snapshots.log",  # Snapshot operations
    'diskops': OPS_LOG_DIR / "diskops.log",      # Disk operations (VM/disk runner)
    'recovery': OPS_LOG_DIR / "recovery_points.log",  # Recovery points operations
    'logs_fetch': OPS_LOG_DIR / "logs_fetch.log",     # Fluentd/Logbay log collection
    'ipfix': OPS_LOG_DIR / "ipfix.log",          # IPFIX traffic testing (live & mock)
}

# Same rotation policy for every ops log (app.log, diskops.log, …):
# when app.log hits the limit → app.log.1, app.log.2, app.log.3
OPS_LOG_MAX_BYTES = 50 * 1024 * 1024  # 50 MiB
OPS_LOG_BACKUP_COUNT = 3

CG_REPORTS_SCRIPT_PATH = PROJECT_DIR / "cg_random_reports_download.py"
IPFIX_SCRIPT_PATH = PROJECT_DIR / "ipfix_test.py"
IPFIX_LIVE_SCRIPT_PATH = PROJECT_DIR / "ipfix_live.py"
CG_DATA_LOADER_SCRIPT_PATH = PROJECT_DIR / "trigger_data_loader_job.sh"
CG_STREAM_DATA_LOADER_SCRIPT_PATH = PROJECT_DIR / "trigger_data_loader_job.sh"
# Required binaries: sshpass + ssh (local Flask host), kubectl + mspctl (remote execution host).
CG_SSH_OPTIONS = [
    "-o",
    "StrictHostKeyChecking=no",
    "-o",
    "UserKnownHostsFile=/dev/null",
    "-o",
    "GlobalKnownHostsFile=/dev/null",
    "-o",
    "ConnectTimeout=10",
]


def _run_log_path(run_id: str) -> Path:
    return RUN_LOG_DIR / f"run_{run_id}.log"


def _run_log_dir(run_id: str) -> Path:
    """Directory for multi-part rotated run logs (file_1.log, file_2.log, …)."""
    return RUN_LOG_DIR / f"run_{run_id}"


def _legacy_run_log_path(run_id: str) -> Path:
    return LOG_DIR / f"run_{run_id}.log"


# Per-job run log rotation (IPFIX and other long jobs write huge stdout).
RUN_LOG_PART_MAX_BYTES = 20 * 1024 * 1024  # 20 MiB per file_N.log


class RotatingRunLogWriter:
    """Write run output into ``<log_dir>/file_1.log``, ``file_2.log``, … at size limit."""

    def __init__(self, log_dir: Path, max_bytes: int = RUN_LOG_PART_MAX_BYTES) -> None:
        self.log_dir = Path(log_dir)
        self.max_bytes = max(1024 * 1024, int(max_bytes))  # at least 1 MiB
        self.log_dir.mkdir(parents=True, exist_ok=True)
        self.part = 1
        self._bytes = 0
        self._fh = open(self.current_path(), "w", encoding="utf-8")

    def current_path(self) -> Path:
        return self.log_dir / f"file_{self.part}.log"

    def parts(self) -> list[Path]:
        return _list_run_log_parts(self.log_dir)

    def write(self, text: str) -> None:
        if not text:
            return
        raw = text.encode("utf-8", errors="replace")
        # Rotate before write when current part is full (keep lines intact).
        if self._bytes > 0 and (self._bytes + len(raw)) > self.max_bytes:
            self._rotate()
        self._fh.write(text)
        self._bytes += len(raw)
        # If a single write exceeds max, still rotate after so the next write starts fresh.
        if self._bytes >= self.max_bytes:
            self._rotate()

    def flush(self) -> None:
        self._fh.flush()

    def close(self) -> None:
        try:
            self._fh.flush()
        finally:
            self._fh.close()

    def _rotate(self) -> None:
        marker = (
            f"{dt.datetime.now(dt.timezone.utc).isoformat()} "
            f"[INFO] Log part file_{self.part}.log reached ~{self.max_bytes} bytes; "
            f"continuing in file_{self.part + 1}.log\n"
        )
        try:
            self._fh.write(marker)
            self._fh.flush()
        except Exception:
            pass
        self._fh.close()
        self.part += 1
        self._bytes = 0
        self._fh = open(self.current_path(), "w", encoding="utf-8")
        self._fh.write(
            f"{dt.datetime.now(dt.timezone.utc).isoformat()} "
            f"[INFO] Continuing run log (part {self.part})\n"
        )
        self._fh.flush()
        self._bytes = self.current_path().stat().st_size

    def __enter__(self) -> "RotatingRunLogWriter":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()


def _list_run_log_parts(log_path: Path | str | None) -> list[Path]:
    """Return ordered log parts for a run (file_1.log …) or a single legacy .log file."""
    if not log_path:
        return []
    p = Path(log_path)
    candidates: list[Path] = []
    if p.is_dir():
        candidates = list(p.glob("file_*.log"))
    elif p.suffix == ".log" and p.with_suffix("").is_dir():
        candidates = list(p.with_suffix("").glob("file_*.log"))
    elif p.is_file():
        return [p]
    else:
        # Directory path that may not exist yet, or missing file.
        if p.exists() and p.is_dir():
            candidates = list(p.glob("file_*.log"))
        return []

    def _part_num(path: Path) -> int:
        m = re.search(r"file_(\d+)\.log$", path.name)
        return int(m.group(1)) if m else 0

    return sorted(candidates, key=_part_num)


def _read_run_log_text(log_path: Path | str | None, limit: int = 200_000) -> tuple[str, bool]:
    """Read run log text across rotated parts; return (text, truncated)."""
    parts = _list_run_log_parts(log_path)
    if not parts:
        # Fall back to legacy single file path if provided.
        p = Path(log_path) if log_path else None
        if p and p.is_file():
            parts = [p]
        else:
            return "", False
    chunks: list[str] = []
    total = 0
    # Read from newest part backwards until limit.
    for part in reversed(parts):
        try:
            data = part.read_text(encoding="utf-8", errors="replace")
        except OSError:
            continue
        chunks.append(data)
        total += len(data)
        if total >= limit:
            break
    text = "".join(reversed(chunks))
    if len(text) <= limit:
        return text, len(parts) > 1 and total > limit
    return text[-limit:], True


def _fetch_job_log_path(log_job_id: str) -> Path:
    return FETCH_LOG_DIR / f"{log_job_id}.log"


def _power_log_path(run_id: str) -> Path:
    return POWER_LOG_DIR / f"power_{run_id}.log"

def _make_ops_rotating_handler(log_file) -> logging.handlers.RotatingFileHandler:
    """Rotating handler matching other ops logs: ``name.log`` → ``name.log.1`` … ``.3``."""
    path = Path(log_file)
    path.parent.mkdir(parents=True, exist_ok=True)
    handler = logging.handlers.RotatingFileHandler(
        str(path),
        maxBytes=OPS_LOG_MAX_BYTES,
        backupCount=OPS_LOG_BACKUP_COUNT,
        encoding="utf-8",
    )
    handler.setLevel(logging.DEBUG)
    handler.setFormatter(logging.Formatter(
        '%(asctime)s [%(levelname)-8s] [%(name)s] %(message)s',
        datefmt='%Y-%m-%d %H:%M:%S'
    ))
    # If the live file already exceeds the limit (e.g. app.log grown under an
    # older non-rotating writer), split immediately on startup.
    try:
        if path.is_file() and path.stat().st_size >= OPS_LOG_MAX_BYTES:
            handler.doRollover()
    except OSError:
        pass
    return handler


def setup_operation_logger(name, log_file):
    """Setup a separate logger for a specific operation type."""
    logger = logging.getLogger(name)
    logger.setLevel(logging.DEBUG)
    logger.propagate = False  # Don't propagate to root logger

    # Remove any existing handlers
    for handler in logger.handlers[:]:
        logger.removeHandler(handler)

    logger.addHandler(_make_ops_rotating_handler(log_file))

    # Also add console handler for ERROR and above
    console_handler = logging.StreamHandler()
    console_handler.setLevel(logging.ERROR)
    console_handler.setFormatter(logging.Formatter('%(levelname)s: %(message)s'))
    logger.addHandler(console_handler)

    return logger

# Configure root logger (for general Python/library logs)
root_logger = logging.getLogger()
root_logger.setLevel(logging.WARNING)  # Only WARNING and above for libraries

# Setup operation-specific loggers with unique names to avoid Flask naming conflicts
APP_LOGGER = setup_operation_logger('bulk_ui.app', LOG_FILES['app'])
SNAPSHOT_LOGGER = setup_operation_logger('bulk_ui.snapshots', LOG_FILES['snapshots'])
DISKOPS_LOGGER = setup_operation_logger('bulk_ui.diskops', LOG_FILES['diskops'])
RECOVERY_LOGGER = setup_operation_logger('bulk_ui.recovery', LOG_FILES['recovery'])
LOGS_FETCH_LOGGER = setup_operation_logger('bulk_ui.logs_fetch', LOG_FILES['logs_fetch'])
IPFIX_LOGGER = setup_operation_logger('bulk_ui.ipfix', LOG_FILES['ipfix'])

# Flask app.logger → same rotating app.log handler as APP_LOGGER (50 MiB × 3).
app.logger.handlers.clear()
app.logger.setLevel(logging.DEBUG)
app.logger.propagate = False  # avoid duplicate root/console noise; file handler owns app.log
for handler in APP_LOGGER.handlers:
    if isinstance(handler, logging.handlers.RotatingFileHandler):
        app.logger.addHandler(handler)
        break

# Log all HTTP requests and responses
@app.before_request
def log_request_info():
    app.logger.info(f">>> REQUEST: {request.method} {request.path} from {request.remote_addr}")
    if request.is_json:
        # Mask passwords in logs
        data = request.get_json()
        if data:
            masked_data = {k: '***' if 'password' in k.lower() else v for k, v in data.items()}
            app.logger.debug(f"    Request JSON: {json.dumps(masked_data, indent=2)}")
    if request.args:
        app.logger.debug(f"    Request Args: {dict(request.args)}")

@app.after_request
def log_response_info(response):
    app.logger.info(f"<<< RESPONSE: {request.method} {request.path} - Status: {response.status_code}")
    return response

app.logger.info("="*100)
app.logger.info("BULK SNAPSHOTS UI APPLICATION STARTED")
app.logger.info("Separate Log Files Configured:")
for log_name, log_path in LOG_FILES.items():
    app.logger.info(f"  - {log_name}: {log_path}")
app.logger.info(
    f"Ops log rotation: {OPS_LOG_MAX_BYTES // (1024 * 1024)} MiB per file, "
    f"keep {OPS_LOG_BACKUP_COUNT} backups (e.g. app.log → app.log.1 … .{OPS_LOG_BACKUP_COUNT})"
)
app.logger.info(f"Python Version: {os.sys.version}")
app.logger.info(f"Working Directory: {PROJECT_DIR}")
app.logger.info("="*100)
DATA_DIR = PROJECT_DIR / "data"
HISTORY_FILE = DATA_DIR / "run_history.jsonl"
CG_DATA_LOADER_TIMINGS_FILE = DATA_DIR / "cg_data_loader_step_timings.jsonl"
CG_MONITOR_CONFIG_FILE = DATA_DIR / "cg_monitor_configs.json"
CG_MONITOR_HISTORY_FILE = DATA_DIR / "cg_monitor_history.jsonl"
SCHEDULES_FILE = DATA_DIR / "schedules.json"
SCHEDULE_JOBS_FILE = DATA_DIR / "schedule_job_history.json"
DATA_DIR.mkdir(exist_ok=True)
CG_MONITOR_LOG_DIR = LOG_DIR / "cg_monitor"
CG_MONITOR_LOG_DIR.mkdir(parents=True, exist_ok=True)

runs_lock = threading.Lock()
# run_id -> dict
runs: dict[str, dict] = {}
# Backup cancel handles for recovery delete jobs (defensive against row mutation/reload edge cases)
_recovery_delete_cancel_events: dict[str, threading.Event] = {}

# Disk job progress snapshots updated on a tight loop; kept out of ``runs_lock`` so ``/api/job`` polls
# are not starved when many workers call the progress callback.
_disk_progress_hot: dict[str, dict] = {}
_disk_progress_hot_lock = threading.Lock()

# Track running log fetch jobs for abort functionality and job management
# log_job_id -> {
#   "process": subprocess.Popen,
#   "thread": threading.Thread,
#   "abort": threading.Event,
#   "pc_ip": str,
#   "bug_folder": str,
#   "status": str ("running", "completed", "failed", "aborted"),
#   "log_path": str,
#   "start_time": datetime,
#   "end_time": datetime | None,
#   "fluentd_namespaces": list[str],
#   "logbay_services": list[str],
#   "total_size_bytes": int,
#   "files_collected": list[dict],  # [{"name": str, "size_bytes": int, "type": "fluentd"|"logbay"}]
#   "filer_url": str | None
# }
_log_jobs: dict[str, dict] = {}
_log_jobs_lock = threading.Lock()

_cg_loader_lock = threading.Lock()
_cg_loader_process: subprocess.Popen | None = None
_cg_loader_thread: threading.Thread | None = None
_cg_loader_abort_event = threading.Event()

_cg_monitor_lock = threading.Lock()
_cg_monitor_running: dict[str, str] = {}
_cg_monitor_supervisor_started = False


def _set_disk_progress_hot(run_id: str, snap: dict) -> None:
    with _disk_progress_hot_lock:
        _disk_progress_hot[run_id] = snap


def _pop_disk_progress_hot(run_id: str) -> None:
    with _disk_progress_hot_lock:
        _disk_progress_hot.pop(run_id, None)


_snapshot_progress_hot: dict[str, dict] = {}
_snapshot_progress_hot_lock = threading.Lock()


def _set_snapshot_progress_hot(run_id: str, snap: dict) -> None:
    with _snapshot_progress_hot_lock:
        _snapshot_progress_hot[run_id] = dict(snap)


def _pop_snapshot_progress_hot(run_id: str) -> None:
    with _snapshot_progress_hot_lock:
        _snapshot_progress_hot.pop(run_id, None)


_power_progress_hot: dict[str, dict] = {}
_power_progress_hot_lock = threading.Lock()


def _set_power_progress_hot(run_id: str, snap: dict) -> None:
    with _power_progress_hot_lock:
        _power_progress_hot[run_id] = dict(snap)


def _pop_power_progress_hot(run_id: str) -> None:
    with _power_progress_hot_lock:
        _power_progress_hot.pop(run_id, None)


schedules_lock = threading.Lock()
# normalized_pc_host_key -> schedule record (see _persist_schedules)
schedules: dict[str, dict] = {}
schedule_jobs_lock = threading.Lock()
# schedule_job_id -> schedule job record (status/events/recent runs)
schedule_jobs: dict[str, dict] = {}

# Rows from index **VM inventory** - stored on disk as JSON files (one per PC)
INVENTORY_CACHE_DIR = os.path.join(os.path.dirname(__file__), "data", "inventory_cache")
os.makedirs(INVENTORY_CACHE_DIR, exist_ok=True)
inventory_cache_lock = threading.Lock()

PC_SCHEME = "https"
PC_PORT = 9440

# Curator: Prism Central vs PE CVM often use different ``nutanix`` passwords — split so discover + PE runs both work.
# Override without editing code: BULK_SNAP_CURATOR_PC_SSH_PASSWORD, BULK_SNAP_CURATOR_PE_SSH_PASSWORD, etc.
CURATOR_PC_SSH_USER = os.environ.get("BULK_SNAP_CURATOR_PC_SSH_USER", "nutanix")
CURATOR_PC_SSH_PASSWORD = os.environ.get("BULK_SNAP_CURATOR_PC_SSH_PASSWORD", "nutanix/4u")
CURATOR_PC_SSH_PORT = int(os.environ.get("BULK_SNAP_CURATOR_PC_SSH_PORT", "22"))

CURATOR_PE_SSH_USER = os.environ.get("BULK_SNAP_CURATOR_PE_SSH_USER", "nutanix")
CURATOR_PE_SSH_PASSWORD = os.environ.get("BULK_SNAP_CURATOR_PE_SSH_PASSWORD", "RDMCluster.123")
CURATOR_PE_SSH_PORT = int(os.environ.get("BULK_SNAP_CURATOR_PE_SSH_PORT", "22"))
# Same as mohan_helpers/*.sh: full path to ncli on PC CVM.
_CURATOR_REMOTE_MULTICLUSTER_STATE = (
    "source /etc/profile 2>/dev/null; "
    "/home/nutanix/prism/cli/ncli multicluster get-cluster-state"
)
# On PE CVMs after profile (adjust path in this constant if your cluster uses a different curator_cli location).
_CURATOR_REMOTE_CLI_GET_SCANS = "source /etc/profile 2>/dev/null; curator_cli get_last_successful_scans"
_CURATOR_REMOTE_CLI_GET_BG_TASK_QUEUE_INFO = "source /etc/profile 2>/dev/null; curator_cli get_bg_task_queue_info"
_CURATOR_REMOTE_CLI_START_CURATOR_TASK = "source /etc/profile 2>/dev/null;  curl " + "http://$(curator_cli get_master_location | grep Using | awk '{print $4}')/master/api/client/StartCuratorTasks?task_type=2"

# Poll get_bg_task_queue_info: stop early if queue shows task rows, or if table stays empty after this many polls (0 = abort on first empty table).
CURATOR_BG_QUEUE_MAX_POLLS = int(os.environ.get("BULK_SNAP_CURATOR_BG_MAX_POLLS", "60"))
CURATOR_BG_QUEUE_POLL_INTERVAL_SEC = int(os.environ.get("BULK_SNAP_CURATOR_BG_POLL_INTERVAL_SEC", "10"))
CURATOR_BG_QUEUE_EMPTY_ABORT_MIN_POLLS = int(os.environ.get("BULK_SNAP_CURATOR_BG_EMPTY_ABORT_MIN_POLLS", "5"))
# After StartCuratorTasks, wait before polling queue (set 0 for quick tests).
CURATOR_POST_START_SLEEP_SEC = int(os.environ.get("BULK_SNAP_CURATOR_POST_START_SLEEP_SEC", "300"))

curator_run_lock = threading.Lock()
curator_run_state: dict[str, Any] = {
    "status": "idle",
    "started_at": "",
    "finished_at": "",
    "pe_count": 0,
    "results": None,
    "message": "",
    "top_level_ok": None,
    # Progress tracking
    "current_pe_index": 0,
    "current_pe_ip": "",
    "completed_pes": 0,
    "pe_ips": [],
    # Per-PE detailed progress
    "pe_progress": {},  # {pe_ip: {"status": "...", "step": "...", "started_at": "...", "finished_at": "..."}}
}

CURATOR_LOG = logging.getLogger("bulk_snap.curator")

# ncli multicluster get-cluster-state — "Controller VM IP Address : [x]" or truncated "Controller VM IP Addre..."
_CURATOR_CONTROLLER_VM_IP_RE = re.compile(
    r"^\s*Controller VM IP[^:\r\n]*:\s*\[([^\]]*)\]\s*$",
    re.MULTILINE | re.IGNORECASE,
)


def _extract_controller_vm_ips_from_ncli_output(text: str) -> list[str]:
    """Collect unique PE CVM IPs from ncli multicluster get-cluster-state output (order preserved)."""
    seen: set[str] = set()
    order: list[str] = []
    for m in _CURATOR_CONTROLLER_VM_IP_RE.finditer(text or ""):
        inner = (m.group(1) or "").strip()
        if not inner:
            continue
        for part in re.split(r",\s*", inner):
            ip = part.strip()
            if not ip:
                continue
            if ip not in seen:
                seen.add(ip)
                order.append(ip)
    return order


def _curator_cli_bg_queue_has_task_rows(stdout: str) -> bool:
    """
    True if ``curator_cli get_bg_task_queue_info`` output includes at least one job data row
    (not only the header line and ``+---`` table frame).
    """
    for raw in (stdout or "").splitlines():
        line = raw.strip()
        if not line.startswith("|"):
            continue
        cells = [c.strip() for c in line.split("|")]
        cells = [c for c in cells if c]
        if len(cells) < 2:
            continue
        if cells[0] == "Job Name" and cells[1] == "Priority":
            continue
        return True
    return False


def _curator_cli_bg_queue_output_empty(stdout: str) -> bool:
    """No usable stdout, or only an empty queue table (no task rows)."""
    if not (stdout or "").strip():
        return True
    return not _curator_cli_bg_queue_has_task_rows(stdout)


def _ssh_host_for_socket(field: str) -> str:
    """Host string for TCP/SSH (no https://, no :9440). IPv6 without brackets."""
    s = (field or "").strip()
    if not s:
        return ""
    s = s.removeprefix("https://").removeprefix("http://")
    s = s.split("/")[0].strip()
    if not s.startswith("[") and s.count(":") == 1:
        host, port = s.rsplit(":", 1)
        if port.isdigit():
            s = host
    if len(s) >= 2 and s.startswith("[") and s.endswith("]"):
        s = s[1:-1]
    return s


def _nutanix_cvm_ssh_authenticate(transport, username: str, password: str) -> None:
    """
    Nutanix CVM keyboard-interactive logins: answer every prompt with the password (same as sshpass).
    """
    import paramiko

    def _interactive_handler(_title, _instructions, prompt_list) -> list[str]:
        if not prompt_list:
            return []
        return [password] * len(prompt_list)

    for _attempt in range(2):
        try:
            transport.auth_interactive(username, _interactive_handler)
        except paramiko.AuthenticationException:
            pass
        if transport.is_authenticated():
            return
        try:
            transport.auth_password(username, password)
        except paramiko.AuthenticationException:
            pass
        if transport.is_authenticated():
            return

    raise paramiko.AuthenticationException(
        "SSH authentication failed. Use the CVM Linux user (usually nutanix) and the same password "
        "that works with: ssh nutanix@<pc-ip> (not necessarily the Prism admin API password)."
    )


def _sshpass_ssh_run_remote(
    host: str,
    username: str,
    password: str,
    remote_cmd: str,
    *,
    port: int = 22,
    connect_timeout: float = 20.0,
    command_timeout: float = 120.0,
) -> tuple[int, str, str]:
    """
    Run ``remote_cmd`` on a host via ``sshpass`` + ``ssh -tt``.
    Returns (exit_code, stdout, stderr). On missing sshpass/ssh returns (-1, "", "sshpass or ssh not found").
    """
    if os.environ.get("BULK_SNAP_CURATOR_NO_SSHPASS", "").strip().lower() in ("1", "true", "yes"):
        return -1, "", "sshpass disabled by BULK_SNAP_CURATOR_NO_SSHPASS"
    if not shutil.which("sshpass") or not shutil.which("ssh"):
        return -1, "", "sshpass or ssh not found on this server"

    host = _ssh_host_for_socket(host)
    if not host:
        return -1, "", "Host/IP is empty"

    ct = int(max(5, min(120, connect_timeout)))
    cmd = [
        "sshpass",
        "-p",
        password,
        "ssh",
        "-tt",
        "-o",
        "StrictHostKeyChecking=no",
        "-o",
        "UserKnownHostsFile=/dev/null",
        "-o",
        "LogLevel=ERROR",
        "-o",
        "PreferredAuthentications=password,keyboard-interactive",
        "-o",
        f"ConnectTimeout={ct}",
        "-p",
        str(int(port)),
        f"{username}@{host}",
        remote_cmd,
    ]
    try:
        p = subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            timeout=float(connect_timeout) + float(command_timeout),
        )
    except subprocess.TimeoutExpired:
        return -1, "", "ssh command timed out"
    except OSError as e:
        return -1, "", f"Could not run ssh/sshpass: {e}"

    return p.returncode, (p.stdout or ""), (p.stderr or "")


def _ncli_multicluster_state_via_sshpass_ssh(
    host: str,
    username: str,
    password: str,
    *,
    port: int = 22,
    connect_timeout: float = 20.0,
    command_timeout: float = 120.0,
) -> tuple[str | None, str | None]:
    """
    ``sshpass`` + OpenSSH path for ncli multicluster state on PC CVM.
    Returns (None, None) if sshpass path is unavailable so caller can try Paramiko.
    """
    ec, out, err = _sshpass_ssh_run_remote(
        host,
        username,
        password,
        _CURATOR_REMOTE_MULTICLUSTER_STATE,
        port=port,
        connect_timeout=connect_timeout,
        command_timeout=command_timeout,
    )
    if ec == -1:
        if "not found" in err or "disabled" in err:
            return None, None
        if "Host/IP is empty" in err:
            return None, "Prism Central host/IP is empty."
        return None, err or "ssh/ncli failed before remote command ran."

    err = err.strip()
    out_s = (out or "").strip("\n")
    if ec != 0:
        tail = (err + "\n" + out_s)[-2500:].strip()
        return None, f"ssh/ncli exited {ec}. {tail}" if tail else f"ssh/ncli exited {ec}."
    if not out_s and err:
        return None, f"ncli produced no stdout. stderr: {err[:2000]}"
    return (out or ""), None


def _ncli_multicluster_state_via_ssh(
    host: str,
    username: str,
    password: str,
    *,
    port: int = 22,
    connect_timeout: float = 20.0,
    command_timeout: float = 120.0,
) -> tuple[str | None, str | None]:
    """
    Run ``ncli multicluster get-cluster-state`` on a Prism Central CVM via SSH.
    Prefers OpenSSH + sshpass when installed (matches working manual flows); otherwise Paramiko.
    """
    host_key = _ssh_host_for_socket(host)
    if not host_key:
        return None, "Prism Central host/IP is empty."

    out_ss, err_ss = _ncli_multicluster_state_via_sshpass_ssh(
        host,
        username,
        password,
        port=port,
        connect_timeout=connect_timeout,
        command_timeout=command_timeout,
    )
    if err_ss is not None:
        return None, err_ss
    if out_ss is not None:
        return out_ss, None

    try:
        import paramiko
    except ImportError:
        return None, "Neither sshpass+openssh nor paramiko is available (install sshpass or pip install paramiko)."

    sock = None
    transport = None
    channel = None
    try:
        sock = socket.create_connection((host_key, int(port)), timeout=float(connect_timeout))
        transport = paramiko.Transport(sock)
        transport.start_client(timeout=float(connect_timeout))
        _nutanix_cvm_ssh_authenticate(transport, username, password)

        cmd = _CURATOR_REMOTE_MULTICLUSTER_STATE
        channel = transport.open_session()
        channel.settimeout(max(5.0, float(command_timeout)))
        channel.exec_command(cmd)
        stdout = channel.makefile("rb", -1)
        stderr = channel.makefile_stderr("rb", -1)
        out_b = stdout.read() or b""
        err_b = stderr.read() or b""
        out = out_b.decode("utf-8", errors="replace")
        err = err_b.decode("utf-8", errors="replace").strip()
        if not out.strip() and err:
            return None, f"ncli produced no stdout. stderr: {err[:2000]}"
        if err and "not found" in err.lower() and "ncli" in err.lower():
            return None, f"ncli may be missing or not in PATH on the CVM. stderr: {err[:2000]}"
        return out, None
    except paramiko.AuthenticationException as e:
        msg = str(e).strip() or (
            "SSH authentication failed — use CVM user nutanix and the password that works from this host with ssh."
        )
        return None, msg
    except paramiko.SSHException as e:
        return None, f"SSH error: {e}"
    except OSError as e:
        return None, f"Could not reach {host_key}:{port} ({e}). Ensure this app’s host can SSH to the Prism Central CVM."
    except Exception as e:
        return None, f"Unexpected error: {e}"
    finally:
        try:
            if channel is not None:
                channel.close()
        except Exception:
            pass
        try:
            if transport is not None:
                transport.close()
        except Exception:
            pass
        try:
            if sock is not None:
                sock.close()
        except Exception:
            pass


def _pc_base_url(field: str) -> str:
    """Build https://<host>:9440 from UI text (IP, hostname, or pasted URL)."""
    s = (field or "").strip()
    if not s:
        return ""
    s = s.removeprefix("https://").removeprefix("http://")
    s = s.split("/")[0].strip()
    if not s:
        return ""
    # Drop trailing :port if IPv4 / hostname with numeric port (we force 9440).
    if not s.startswith("[") and s.count(":") == 1:
        host, port = s.rsplit(":", 1)
        if port.isdigit():
            s = host
    # Bare IPv6 literal → bracketed for URL
    if ":" in s and not s.startswith("["):
        if s.count(":") > 1:
            s = f"[{s}]"
    return f"{PC_SCHEME}://{s}:{PC_PORT}".rstrip("/")


def _pc_host_key(field: str) -> str:
    """Normalize PC IP/hostname from the form (one active schedule per host)."""
    s = (field or "").strip().lower()
    if not s:
        return ""
    s = s.removeprefix("https://").removeprefix("http://")
    s = s.split("/")[0].strip()
    if not s.startswith("[") and s.count(":") == 1:
        host, port = s.rsplit(":", 1)
        if port.isdigit():
            s = host
    if len(s) >= 2 and s.startswith("[") and s.endswith("]"):
        s = s[1:-1]
    return s


def _get_inventory_cache_file(pc_host_key: str) -> str:
    """Get the JSON file path for a given PC host key."""
    # Sanitize pc_host_key to make it filesystem-safe
    safe_key = pc_host_key.replace(":", "_").replace("/", "_").replace("\\", "_")
    return os.path.join(INVENTORY_CACHE_DIR, f"{safe_key}.json")


def _inventory_cache_store(rows: list, pc_host_key: str, duplicate_rows_skipped: int = 0) -> str:
    """
    Store inventory rows to a JSON file using PC IP as the filename.
    Returns the pc_host_key for consistency with existing code.
    """
    cache_file = _get_inventory_cache_file(pc_host_key)
    
    cache_data = {
        "rows": rows,
        "pc_host_key": pc_host_key,
        "timestamp": time.time(),
        "duplicate_rows_skipped": int(duplicate_rows_skipped or 0),
    }
    
    with inventory_cache_lock:
        try:
            with open(cache_file, "w") as f:
                json.dump(cache_data, f, indent=2)
            app.logger.info(f"Stored VM inventory cache for {pc_host_key}: {len(rows)} rows")
        except Exception as e:
            app.logger.error(f"Failed to write inventory cache to {cache_file}: {e}")
    
    return pc_host_key


def _inventory_cache_get(cache_id: str, pc_host_key: str) -> tuple[list | None, int, str | None]:
    """
    Load inventory rows from JSON file using PC IP as the filename.
    Returns (rows, duplicate_rows_skipped, error_message).
    """
    # Use pc_host_key as the cache key
    cache_key = pc_host_key if pc_host_key else (cache_id or "").strip()
    
    if not cache_key:
        return None, 0, None
    
    cache_file = _get_inventory_cache_file(cache_key)
    
    with inventory_cache_lock:
        try:
            if not os.path.exists(cache_file):
                return None, 0, None
            
            with open(cache_file, "r") as f:
                cache_data = json.load(f)
            
            rows = cache_data.get("rows", [])
            dup_rows = int(cache_data.get("duplicate_rows_skipped", 0))
            
            app.logger.info(f"Loaded VM inventory cache for {cache_key}: {len(rows)} rows")
            return rows, dup_rows, None
            
        except Exception as e:
            app.logger.error(f"Failed to read inventory cache from {cache_file}: {e}")
            return None, 0, None


def _parse_guest_min_memory_mib(mapping: dict) -> int:
    """
    Minimum configured RAM (MiB from Prism ``memory_size_bytes``) for guest disk eligibility.
    Eligible VMs must have ``memory_mib`` **strictly greater** than this. ``0`` disables the filter.
    Default **250** (i.e. only VMs with more than 250 MiB RAM).
    """
    raw = mapping.get("guest_min_memory_mib")
    if raw is None or raw == "":
        n = 250
    else:
        try:
            n = int(raw)
        except (TypeError, ValueError):
            n = 250
    return max(0, min(n, 1_000_000))


def _guest_ssh_parallel_from_payload(payload: dict) -> int:
    """Max concurrent guest SSH sessions for disk churn (default 10, clamped 1–500)."""
    raw = payload.get("guest_ssh_parallel")
    if raw is None or raw == "":
        n = 10
    else:
        try:
            n = int(raw)
        except (TypeError, ValueError):
            n = 10
    return max(1, min(n, 500))


def _truthy_payload(val: Any, default: bool = False) -> bool:
    if val is None or val == "":
        return default
    if isinstance(val, bool):
        return val
    s = str(val).strip().lower()
    return s in ("1", "true", "yes", "on")


def _float_payload(payload: dict, key: str, default: float) -> float:
    raw = payload.get(key)
    if raw is None or raw == "":
        return default
    try:
        return float(raw)
    except (TypeError, ValueError):
        return default


def _int_nonneg_payload(payload: dict, key: str, default: int) -> int:
    raw = payload.get(key)
    if raw is None or raw == "":
        return default
    try:
        return max(0, int(raw))
    except (TypeError, ValueError):
        return default


def _disk_cluster_fields_from_payload(payload: dict) -> dict[str, Any]:
    """Parallel clusters, PE Prism stats, adaptive SSH — guest disk jobs only."""
    try:
        pe_port = int(payload.get("pe_cvm_ssh_port") or CURATOR_PE_SSH_PORT)
    except (TypeError, ValueError):
        pe_port = CURATOR_PE_SSH_PORT
    try:
        raw_pp = payload.get("pe_prism_rest_port")
        if raw_pp is None or raw_pp == "":
            pe_prism_rest_port = int(os.environ.get("BULK_SNAP_PE_PRISM_REST_PORT", "9440") or "9440")
        else:
            pe_prism_rest_port = int(raw_pp)
    except (TypeError, ValueError):
        pe_prism_rest_port = 9440
    parallel = _truthy_payload(payload.get("parallel_clusters"))
    # PE CPU throttle is always enabled for disk jobs; payload flag is ignored. Memory is not used.
    return {
        "parallel_clusters": parallel,
        "vm_per_cluster": _int_nonneg_payload(payload, "vm_per_cluster", 0),
        "cluster_pe_top_monitor": True,
        "cluster_cpu_max_pct": _float_payload(payload, "cluster_cpu_max_pct", 85.0),
        "cluster_mem_max_pct": 0.0,
        "cluster_adaptive_ssh_parallel": _truthy_payload(payload.get("cluster_adaptive_ssh_parallel")),
        "cluster_adaptive_cpu_threshold_pct": _float_payload(
            payload, "cluster_adaptive_cpu_threshold_pct", 90.0
        ),
        "cluster_adaptive_ramp": (
            str(payload.get("cluster_adaptive_ramp") or "").strip() or "180/5,300/3"
        ),
        "cluster_adaptive_ssh_step": max(
            1, _int_nonneg_payload(payload, "cluster_adaptive_ssh_step", 2) or 2
        ),
        "cluster_adaptive_ssh_ceiling": _int_nonneg_payload(
            payload, "cluster_adaptive_ssh_ceiling", 0
        ),
        "cluster_adaptive_cpu_spike_delta_pct": _float_payload(
            payload, "cluster_adaptive_cpu_spike_delta_pct", 10.0
        ),
        "cluster_adaptive_overload_pause_sec": max(
            0.0, _float_payload(payload, "cluster_adaptive_overload_pause_sec", 10.0)
        ),
        "cluster_adaptive_cooldown_sec": max(
            0.0, _float_payload(payload, "cluster_adaptive_cooldown_sec", 300.0)
        ),
        "cluster_util_pause_sec": max(1.0, _float_payload(payload, "cluster_util_pause_sec", 30.0)),
        "cluster_util_max_retry_sec": max(
            1.0, _float_payload(payload, "cluster_util_max_retry_sec", 1800.0)
        ),
        "pe_cvm_ips_multiline": str(payload.get("pe_cvm_ips_multiline") or ""),
        "pe_cvm_ssh_user": (
            str(payload.get("pe_cvm_ssh_user") or "").strip() or CURATOR_PE_SSH_USER
        ),
        "pe_cvm_ssh_password": (
            str(payload.get("pe_cvm_ssh_password") or "").strip() or CURATOR_PE_SSH_PASSWORD
        ),
        "pe_cvm_ssh_port": max(1, min(pe_port, 65535)),
        "pe_prism_rest_port": max(1, min(pe_prism_rest_port, 65535)),
    }


def _resolve_pe_cvm_ips_multiline_for_pc(
    pc_ip: str, payload_multiline: str
) -> tuple[str, str | None]:
    """
    Use non-empty ``pe_cvm_ips_multiline`` from the client as-is; otherwise SSH to Prism Central
    CVM and run ``ncli multicluster get-cluster-state`` (same as ``/api/curator_pe_ips``).
    """
    if (payload_multiline or "").strip():
        return (payload_multiline or "").strip(), None
    host = (pc_ip or "").strip()
    if not host:
        return "", "pc_ip is required to discover PE CVM IPs (ncli on Prism Central)."
    raw, err = _ncli_multicluster_state_via_ssh(
        host,
        CURATOR_PC_SSH_USER,
        CURATOR_PC_SSH_PASSWORD,
        port=CURATOR_PC_SSH_PORT,
    )
    if err:
        return "", err
    ips = _extract_controller_vm_ips_from_ncli_output(raw or "")
    if not ips:
        return (
            "",
            "SSH and ncli on Prism Central succeeded but no Controller VM IP lines were found.",
        )
    return "\n".join(ips), None


def _merge_disk_cluster_with_resolved_pe(
    dclus: dict[str, Any], pc_ip: str
) -> tuple[dict[str, Any], str | None]:
    # Skip PE discovery if parallel_clusters or cluster_pe_top_monitor aren't enabled
    if not dclus.get("parallel_clusters") and not dclus.get("cluster_pe_top_monitor"):
        return dclus, None
    
    line, err = _resolve_pe_cvm_ips_multiline_for_pc(
        pc_ip, str(dclus.get("pe_cvm_ips_multiline") or "")
    )
    if err:
        return dclus, err
    out = dict(dclus)
    out["pe_cvm_ips_multiline"] = line
    return out, None


def _disk_run_limit_from_payload(payload: dict) -> str:
    raw = payload.get("disk_run_limit")
    if raw is not None and str(raw).strip() != "":
        return str(raw).strip()
    legacy = payload.get("disk_max_vms")
    if legacy is None or legacy == "":
        return ""
    try:
        n = int(legacy)
        return str(max(0, min(n, 1_000_000)))
    except (TypeError, ValueError):
        return ""


def _pc_slug_for_run_id(pc_host_display: str) -> str:
    """PC hostname/IP as a single log/URL-safe token (no slashes or spaces)."""
    key = _pc_host_key(pc_host_display)
    if not key:
        return "pc"
    parts: list[str] = []
    for c in key:
        if c.isalnum():
            parts.append(c)
        else:
            parts.append("-")
    slug = "".join(parts).strip("-")
    while "--" in slug:
        slug = slug.replace("--", "-")
    return (slug[:80] if len(slug) > 80 else slug) or "pc"


def _allocate_run_id_and_path(pc_label: str) -> tuple[str, Path]:
    """run_id = pc_slug_YYYYMMDDTHHMMSS_microseconds; extend if same host collides in one tick."""
    slug = _pc_slug_for_run_id(pc_label)
    with runs_lock:
        for n in range(100_000):
            now = dt.datetime.now(dt.timezone.utc)
            ts = now.strftime("%Y%m%dT%H%M%S_%f")
            rid = f"{slug}_{ts}"
            if n:
                rid = f"{rid}_{n}"
            path = _run_log_path(rid)
            legacy = _legacy_run_log_path(rid)
            log_dir = _run_log_dir(rid)
            if (
                rid not in runs
                and not path.is_file()
                and not legacy.is_file()
                and not log_dir.exists()
            ):
                return rid, path
        rid = f"{slug}_{uuid.uuid4().hex}"
        path = _run_log_path(rid)
        legacy = _legacy_run_log_path(rid)
        log_dir = _run_log_dir(rid)
        if (
            rid not in runs
            and not path.is_file()
            and not legacy.is_file()
            and not log_dir.exists()
        ):
            return rid, path
    raise RuntimeError("Could not allocate a unique run_id for log file.")


def _nc_fqdn_from_pc_ip(pc_ip: str) -> str:
    """Build NC FQDN from PC IP using nconprem-<ip>.ccpnx.com."""
    ip = str(pc_ip or "").strip()
    if not ip:
        return ""
    try:
        socket.inet_aton(ip)
    except OSError:
        return ""
    return f"nconprem-{ip.replace('.', '-')}.ccpnx.com"


def _extract_ip_from_nc_fqdn(nc_fqdn: str) -> str:
    """Parse nconprem-10-53-56-44.ccpnx.com -> 10.53.56.44."""
    host = str(nc_fqdn or "").strip().lower()
    m = re.search(r"nconprem-(\d+)-(\d+)-(\d+)-(\d+)\.", host)
    if not m:
        return ""
    candidate = ".".join(m.groups())
    try:
        socket.inet_aton(candidate)
    except OSError:
        return ""
    return candidate


def _resolve_pc_ip(pc_ip: str, nc_fqdn: str | None = None) -> str:
    """Prefer explicit pc_ip, fallback to extracting from NC FQDN."""
    direct_ip = str(pc_ip or "").strip()
    if direct_ip:
        try:
            socket.inet_aton(direct_ip)
            return direct_ip
        except OSError:
            return ""
    return _extract_ip_from_nc_fqdn(nc_fqdn or "")


def _emit_cg_loader_status(msg_type: str, message: str) -> None:
    socketio.emit(
        "cg_loader_status",
        {
            "type": str(msg_type or "info"),
            "message": str(message or ""),
            "timestamp": dt.datetime.now(dt.timezone.utc).isoformat(),
        },
    )


def _render_cg_loader_script(
    script_content: str,
    *,
    iterations: int,
    sleep_duration: int,
    backfill_hours: int,
    wait_after_completion: int,
) -> str:
    """Update top-level constants in the loader shell script before remote execution."""
    rendered = str(script_content or "")
    replacements = {
        "ITERATIONS": int(iterations),
        "SLEEP_DURATION": int(sleep_duration),
        "BACKFILL_HOURS": int(backfill_hours),
        "WAIT_AFTER_COMPLETION": int(wait_after_completion),
    }
    for key, value in replacements.items():
        rendered = re.sub(
            rf"(?m)^{re.escape(key)}=\d+\s*$",
            f"{key}={value}",
            rendered,
        )
    return rendered


def _read_stream_lines(stream, msg_type: str) -> None:
    """Forward stream lines to Socket.IO as they arrive."""
    if stream is None:
        return
    for raw_line in iter(stream.readline, ""):
        line = raw_line.rstrip("\n")
        if line:
            _emit_cg_loader_status(msg_type, line)


def run_data_loader_background(
    pc_ip: str,
    username: str,
    password: str,
    iterations: int,
    sleep_duration: int,
    backfill_hours: int,
    wait_after_completion: int,
    ncm_username: str = "",
    ncm_password: str = "",
    ncm_base_url: str = "",
) -> None:
    """Execute cg_data_loader_script.sh remotely and stream live logs."""
    global _cg_loader_process, _cg_loader_thread
    del ncm_username, ncm_password, ncm_base_url
    proc: subprocess.Popen | None = None
    try:
        _emit_cg_loader_status("info", f"Starting CG data-loader on {pc_ip} as {username}")
        script_body = CG_STREAM_DATA_LOADER_SCRIPT_PATH.read_text(encoding="utf-8")
        rendered_script = _render_cg_loader_script(
            script_body,
            iterations=int(iterations),
            sleep_duration=int(sleep_duration),
            backfill_hours=int(backfill_hours),
            wait_after_completion=int(wait_after_completion),
        )
        cmd = [
            "sshpass",
            "-p",
            password,
            "ssh",
            *CG_SSH_OPTIONS,
            f"{username}@{pc_ip}",
            "bash -s",
        ]
        proc = subprocess.Popen(
            cmd,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            bufsize=1,
        )
        with _cg_loader_lock:
            _cg_loader_process = proc
        if proc.stdin is not None:
            proc.stdin.write(rendered_script)
            proc.stdin.close()

        out_thread = threading.Thread(target=_read_stream_lines, args=(proc.stdout, "stdout"), daemon=True)
        err_thread = threading.Thread(target=_read_stream_lines, args=(proc.stderr, "stderr"), daemon=True)
        out_thread.start()
        err_thread.start()

        exit_code = proc.wait()
        out_thread.join(timeout=2)
        err_thread.join(timeout=2)
        if _cg_loader_abort_event.is_set():
            return
        if exit_code == 0:
            _emit_cg_loader_status("success", "CG data-loader completed successfully")
        else:
            _emit_cg_loader_status("error", f"CG data-loader failed with exit code {exit_code}")
    except FileNotFoundError as e:
        if "sshpass" in str(e):
            _emit_cg_loader_status("error", "sshpass is not installed on server running Flask.")
        else:
            _emit_cg_loader_status("error", f"Required binary missing: {e}")
    except Exception as e:
        APP_LOGGER.exception("CG data-loader stream run failed")
        _emit_cg_loader_status("error", f"Failed to run CG data-loader: {e}")
    finally:
        with _cg_loader_lock:
            _cg_loader_process = None
            _cg_loader_thread = None
            _cg_loader_abort_event.clear()


def _update_cg_summary_from_line(summary: dict, line: str) -> dict:
    """Best-effort parser for live CG downloader logs."""
    s = dict(summary or {})
    if not isinstance(s.get("download_status_codes"), dict):
        s["download_status_codes"] = {}
    if not isinstance(s.get("status_status_codes"), dict):
        s["status_status_codes"] = {}
    if not isinstance(s.get("_download_ms_samples"), list):
        s["_download_ms_samples"] = []
    if not isinstance(s.get("_status_ms_samples"), list):
        s["_status_ms_samples"] = []
    if not isinstance(s.get("_download_duration_sec_samples"), list):
        s["_download_duration_sec_samples"] = []

    def _push_sample(key: str, value: float, max_items: int = 5000) -> None:
        arr = s.get(key)
        if not isinstance(arr, list):
            arr = []
        arr.append(float(value))
        if len(arr) > max_items:
            arr = arr[-max_items:]
        s[key] = arr

    def _avg(arr: list[float]) -> float:
        return float(sum(arr) / len(arr)) if arr else 0.0

    def _p90(arr: list[float]) -> float:
        if not arr:
            return 0.0
        xs = sorted(float(x) for x in arr)
        idx = int(0.9 * (len(xs) - 1))
        return float(xs[idx])
    cur_section = str(s.get("_parse_section") or "")

    m = re.search(r"Fetched cluster list:\s*(\d+)\s+clusters", line)
    if m:
        s["cluster_count"] = int(m.group(1))
    m = re.search(r"Total tasks to process:\s*(\d+)", line)
    if m:
        s["total_tasks"] = int(m.group(1))
    m = re.search(r"Total reports to process:\s*(\d+)", line)
    if m:
        s["total_tasks"] = int(m.group(1))
    m = re.search(r"BATCH\s+(\d+)\s+-\s+Processing\s+(\d+)\s+reports\s+\(Completed:\s*(\d+)/(\d+)\)", line)
    if m:
        s["current_batch"] = int(m.group(1))
        s["current_batch_size"] = int(m.group(2))
        s["completed_count"] = int(m.group(3))
        s["total_tasks"] = int(m.group(4))
    m = re.search(r"\[REPORT\s+(\d+)/(\d+)\]", line)
    if m:
        s["current_report"] = int(m.group(1))
        s["total_tasks"] = int(m.group(2))
    m = re.search(r"Downloaded:\s*(\d+)", line)
    if m:
        s["successful_downloads"] = max(int(s.get("successful_downloads") or 0), int(m.group(1)))
    m = re.search(r"Total Completed:\s*(\d+)", line)
    if m:
        s["completed_count"] = int(m.group(1))
    m = re.search(r"Total Successful Downloads:\s*(\d+)", line)
    if m:
        s["successful_downloads"] = int(m.group(1))
    m = re.search(r"Total Batches:\s*(\d+)", line)
    if m:
        s["total_batches"] = int(m.group(1))
    m = re.search(r"Batch Retries:\s*(\d+)", line)
    if m:
        s["batch_retries"] = int(m.group(1))
    m = re.search(r"Rate Limit Hits\s*\(429\):\s*(\d+)", line)
    if m:
        s["rate_limit_hits"] = int(m.group(1))
    m = re.search(r"Total Download Attempts:\s*(\d+)", line)
    if m:
        s["total_attempts"] = int(m.group(1))
    m = re.search(r"✓\s*Successful:\s*(\d+)", line)
    if m:
        s["successful_downloads"] = int(m.group(1))
    m = re.search(r"✗\s*Failed:\s*(\d+)", line)
    if m:
        s["failed_downloads"] = int(m.group(1))
    m = re.search(r"Download API Calls:\s*(\d+)", line)
    if m:
        s["download_api_calls"] = int(m.group(1))
    m = re.search(r"Status (?:Check )?API Calls:\s*(\d+)", line)
    if m:
        s["status_api_calls"] = int(m.group(1))

    if "DOWNLOAD API METRICS" in line:
        cur_section = "download_api"
    elif "STATUS CHECK API METRICS" in line:
        cur_section = "status_api"
    elif "DOWNLOAD DURATION METRICS" in line:
        cur_section = "download_duration"
    elif "Download API Status Codes:" in line:
        cur_section = "download_codes"
    elif "Status Check API Status Codes:" in line:
        cur_section = "status_codes"

    m = re.search(r"^\s*Count:\s*(\d+)\s*\|\s*Avg:\s*([0-9.]+)\s*\|\s*P90:\s*([0-9.]+)", line)
    if m:
        if cur_section == "download_api":
            s["download_api_calls"] = int(m.group(1))
            s["download_api_avg_ms"] = float(m.group(2))
            s["download_api_p90_ms"] = float(m.group(3))
        elif cur_section == "status_api":
            s["status_api_calls"] = int(m.group(1))
            s["status_api_avg_ms"] = float(m.group(2))
            s["status_api_p90_ms"] = float(m.group(3))

    if cur_section == "download_duration":
        m = re.search(r"^\s*Avg:\s*([0-9.]+)", line)
        if m:
            s["download_duration_avg_sec"] = float(m.group(1))
        m = re.search(r"^\s*P90:\s*([0-9.]+)", line)
        if m:
            s["download_duration_p90_sec"] = float(m.group(1))

    m = re.search(r"^\s*[✓✗⚠]?\s*(\d+):\s*(\d+)", line)
    if m and cur_section in ("download_codes", "status_codes"):
        code = str(m.group(1))
        count = int(m.group(2))
        if cur_section == "download_codes":
            dsc = dict(s.get("download_status_codes") or {})
            dsc[code] = count
            s["download_status_codes"] = dsc
        else:
            ssc = dict(s.get("status_status_codes") or {})
            ssc[code] = count
            s["status_status_codes"] = ssc

    m = re.search(r"\[DOWNLOAD\].*Response:\s*(\d+)", line)
    if m:
        code = str(m.group(1))
        s["download_api_calls"] = int(s.get("download_api_calls") or 0) + 1
        dsc = dict(s.get("download_status_codes") or {})
        dsc[code] = int(dsc.get(code) or 0) + 1
        s["download_status_codes"] = dsc
        mt = re.search(r"Time:\s*([0-9.]+)ms", line)
        if mt:
            _push_sample("_download_ms_samples", float(mt.group(1)))
            d_arr = s.get("_download_ms_samples") or []
            s["download_api_avg_ms"] = _avg(d_arr)
            s["download_api_p90_ms"] = _p90(d_arr)
    m = re.search(r"\[STATUS\].*Response:\s*(\d+)", line)
    if m:
        code = str(m.group(1))
        s["status_api_calls"] = int(s.get("status_api_calls") or 0) + 1
        ssc = dict(s.get("status_status_codes") or {})
        ssc[code] = int(ssc.get(code) or 0) + 1
        s["status_status_codes"] = ssc
        mt = re.search(r"Time:\s*([0-9.]+)ms", line)
        if mt:
            _push_sample("_status_ms_samples", float(mt.group(1)))
            st_arr = s.get("_status_ms_samples") or []
            s["status_api_avg_ms"] = _avg(st_arr)
            s["status_api_p90_ms"] = _p90(st_arr)

    m = re.search(r"download took\s*([0-9.]+)s", line)
    if m:
        _push_sample("_download_duration_sec_samples", float(m.group(1)))
        dur_arr = s.get("_download_duration_sec_samples") or []
        s["download_duration_avg_sec"] = _avg(dur_arr)
        s["download_duration_p90_sec"] = _p90(dur_arr)

    s["last_log_line"] = line[-500:]
    s["last_update_at"] = dt.datetime.now(dt.timezone.utc).isoformat()
    s["_parse_section"] = cur_section
    return s


def _enqueue_cg_reports_run(mode: str, batch_size: int, retry_sleep: int, max_retries: int, pc_ip: str) -> str:
    """Start Cost Governance reports downloader as a background run."""
    if not CG_REPORTS_SCRIPT_PATH.is_file():
        raise FileNotFoundError(f"CG script not found: {CG_REPORTS_SCRIPT_PATH}")

    run_id, log_path = _allocate_run_id_and_path(pc_ip or "cg-reports")
    queued_at = dt.datetime.now(dt.timezone.utc).isoformat()
    cancel_ev = threading.Event()
    nc_fqdn = _nc_fqdn_from_pc_ip(pc_ip)
    if not nc_fqdn:
        raise ValueError("Invalid pc_ip; could not derive NC FQDN.")
    ncm_base_url = f"https://ncm.services.{nc_fqdn}"
    job_details = {
        "pc_ip": pc_ip,
        "nc_fqdn": nc_fqdn,
        "ncm_base_url": ncm_base_url,
        "mode": mode,
        "batch_size": int(batch_size),
        "retry_sleep": int(retry_sleep),
        "max_retries": int(max_retries),
        "script_path": str(CG_REPORTS_SCRIPT_PATH),
    }
    with runs_lock:
        runs[run_id] = {
            "status": "queued",
            "log_path": str(log_path),
            "error": "",
            "base_url": "",
            "pc_host": pc_ip,
            "pc_host_key": _pc_host_key(pc_ip),
            "queued_at": queued_at,
            "cancel_event": cancel_ev,
            "job_kind": "cg_reports",
            "job_details": job_details,
            "summary": {
                "mode": mode,
                "pc_ip": pc_ip,
                "nc_fqdn": nc_fqdn,
                "total_tasks": 0,
                "completed_count": 0,
                "successful_downloads": 0,
                "failed_downloads": 0,
                "rate_limit_hits": 0,
                "total_batches": 0,
                "batch_retries": 0,
                "download_api_calls": 0,
                "status_api_calls": 0,
                "download_api_avg_ms": 0.0,
                "download_api_p90_ms": 0.0,
                "status_api_avg_ms": 0.0,
                "status_api_p90_ms": 0.0,
                "download_duration_avg_sec": 0.0,
                "download_duration_p90_sec": 0.0,
                "download_status_codes": {},
                "status_status_codes": {},
            },
        }

    def _worker() -> None:
        with runs_lock:
            if run_id in runs:
                runs[run_id]["status"] = "running"
                runs[run_id]["running_started_at"] = dt.datetime.now(dt.timezone.utc).isoformat()

        cmd = [sys.executable, str(CG_REPORTS_SCRIPT_PATH), "--pc-ip", pc_ip, "--nc-fqdn", nc_fqdn, "--ncm-base-url", ncm_base_url]
        if mode == "parallel":
            cmd.extend(
                [
                    "--parallel",
                    "--batch-size",
                    str(int(batch_size)),
                    "--retry-sleep",
                    str(int(retry_sleep)),
                    "--max-retries",
                    str(int(max_retries)),
                ]
            )

        start_ts = dt.datetime.now(dt.timezone.utc)
        exit_code = 1
        proc: subprocess.Popen | None = None
        try:
            env = dict(os.environ)
            env["PYTHONUNBUFFERED"] = "1"
            with open(log_path, "w", encoding="utf-8") as log_fh:
                log_fh.write(f"{start_ts.isoformat()} [INFO] Starting CG reports job: {' '.join(cmd)}\n")
                log_fh.flush()
                proc = subprocess.Popen(
                    cmd,
                    cwd=str(CG_REPORTS_SCRIPT_PATH.parent),
                    stdout=subprocess.PIPE,
                    stderr=subprocess.STDOUT,
                    text=True,
                    bufsize=1,
                    env=env,
                )
                with runs_lock:
                    if run_id in runs:
                        runs[run_id]["process"] = proc

                if proc.stdout is not None:
                    while True:
                        line = proc.stdout.readline()
                        if line:
                            line = line.rstrip("\n")
                            log_fh.write(f"{line}\n")
                            log_fh.flush()
                            with runs_lock:
                                row = runs.get(run_id)
                                if row is not None:
                                    row["summary"] = _update_cg_summary_from_line(row.get("summary") or {}, line)
                        elif proc.poll() is not None:
                            break

                        if cancel_ev.is_set() and proc.poll() is None:
                            log_fh.write(f"{dt.datetime.now(dt.timezone.utc).isoformat()} [INFO] Cancel requested; stopping process\n")
                            log_fh.flush()
                            proc.terminate()
                            try:
                                proc.wait(timeout=8)
                            except subprocess.TimeoutExpired:
                                proc.kill()
                            break
                exit_code = proc.wait(timeout=5)
        except Exception as e:
            APP_LOGGER.exception("CG reports job failed")
            with runs_lock:
                if run_id in runs:
                    runs[run_id]["status"] = "error"
                    runs[run_id]["error"] = str(e)
                    runs[run_id]["finished_at"] = dt.datetime.now(dt.timezone.utc).isoformat()
            return
        finally:
            duration_sec = max(0.0, (dt.datetime.now(dt.timezone.utc) - start_ts).total_seconds())
            finished_at = dt.datetime.now(dt.timezone.utc).isoformat()
            with runs_lock:
                row = runs.get(run_id)
                if row is not None:
                    if cancel_ev.is_set():
                        row["status"] = "aborted"
                        row["error"] = "Cancelled by user."
                    elif exit_code == 0:
                        row["status"] = "complete"
                    else:
                        row["status"] = "error"
                        if not row.get("error"):
                            row["error"] = f"CG reports script exited with code {exit_code}"
                    row["finished_at"] = finished_at
                    row["timing"] = {"duration_sec": float(duration_sec), "n_vms": int(row.get("summary", {}).get("total_tasks") or 0)}
                    row.pop("process", None)
                    row.pop("thread", None)
                    row.pop("cancel_event", None)
                    final_summary = dict(row.get("summary") or {})
                else:
                    final_summary = {}

            hist = {
                "run_id": run_id,
                "job_kind": "cg_reports",
                "pc_host": pc_ip,
                "pc_host_key": _pc_host_key(pc_ip),
                "at": finished_at,
                "duration_sec": float(duration_sec),
                "n_vms": int(final_summary.get("total_tasks") or 0),
                "succeeded": int(final_summary.get("successful_downloads") or 0),
                "failed": int(final_summary.get("failed_downloads") or 0),
                "cg_mode": mode,
                "total_batches": int(final_summary.get("total_batches") or 0),
                "rate_limit_hits": int(final_summary.get("rate_limit_hits") or 0),
                "nc_fqdn": nc_fqdn,
            }
            append_record(HISTORY_FILE, hist)

    t = threading.Thread(target=_worker, daemon=True, name=f"cg-reports-{run_id[:10]}")
    with runs_lock:
        if run_id in runs:
            runs[run_id]["thread"] = t
    t.start()
    return run_id


def _update_cg_data_loader_summary_from_line(summary: dict, line: str) -> dict:
    """Best-effort parser for trigger_data_loader.sh live logs."""
    s = dict(summary or {})
    clean_line = re.sub(r"\x1b\[[0-9;]*[A-Za-z]", "", str(line or ""))

    m = re.search(r"Successful:\s*(\d+)", clean_line)
    if m:
        s["successful_iterations"] = int(m.group(1))
    m = re.search(r"Failed:\s*(\d+)", clean_line)
    if m:
        s["failed_iterations"] = int(m.group(1))
    m = re.search(r"Total Iterations:\s*(\d+)", clean_line)
    if m:
        s["iterations"] = int(m.group(1))
    m = re.search(r"CG namespace live log file:\s*(.+)$", clean_line)
    if m:
        p = str(m.group(1) or "").strip()
        if p:
            arr = list(s.get("cg_live_log_paths") or [])
            if p not in arr:
                arr.append(p)
            s["cg_live_log_paths"] = arr

    def _phase_from_line(txt: str) -> str:
        rules = [
            ("setting up kubeconfig", "Setup kubeconfig"),
            ("validating prerequisites on pc", "Validate prerequisites"),
            ("checking prerequisites", "Validate prerequisites"),
            ("querying backfill status", "Backfill status query"),
            ("updating backfill status", "Backfill status update"),
            ("creating job:", "Create job"),
            ("monitoring data loader job", "Monitor data-loader"),
            ("monitoring iteration", "Monitor data-loader"),
            ("running post-completion checks", "Post completion checks"),
            ("monitoring post-completion workflows", "Post-completion workflows"),
            ("watching downstream pods", "Post-completion workflows"),
            ("wait after completion", "Wait after completion"),
            ("waiting downstream pods", "Wait after completion"),
            ("script completed successfully", "Completed"),
            ("all data loader jobs completed successfully", "Completed"),
        ]
        low = txt.lower()
        for needle, phase in rules:
            if needle in low:
                return phase
        return ""

    def _parse_ts(txt: str) -> dt.datetime | None:
        m_dt = re.search(r"(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})", txt)
        if not m_dt:
            return None
        try:
            return dt.datetime.strptime(m_dt.group(1), "%Y-%m-%d %H:%M:%S").replace(tzinfo=dt.timezone.utc)
        except ValueError:
            return None

    ts = _parse_ts(clean_line)
    phase = _phase_from_line(clean_line)

    # Iteration-level timing (each "Iteration X of N" run duration)
    iter_runs = dict(s.get("iteration_run_durations_sec") or {})
    iter_trigger = dict(s.get("iteration_trigger_sec") or {})
    iter_state = dict(s.get("_iteration_timing_state") or {})
    current_iter = int(iter_state.get("current_iteration") or 0)
    current_iter_started = str(iter_state.get("started_at") or "").strip()
    iter_header = re.search(r"Iteration\s+(\d+)\s+of\s+(\d+)", clean_line)
    if iter_header:
        new_iter = int(iter_header.group(1))
        s["current_iteration"] = new_iter
        s["iterations"] = int(iter_header.group(2))
        if ts:
            if current_iter and current_iter_started and current_iter != new_iter:
                try:
                    t0 = dt.datetime.fromisoformat(current_iter_started.replace("Z", "+00:00"))
                    iter_runs[str(current_iter)] = max(0.0, (ts - t0).total_seconds())
                except (TypeError, ValueError):
                    pass
            if current_iter != new_iter:
                iter_state["current_iteration"] = new_iter
                iter_state["started_at"] = ts.isoformat()
        elif current_iter != new_iter:
            # Some script lines print "Iteration X of N" without timestamp.
            # Mark iteration change and anchor start on the first later line with timestamp.
            iter_state["current_iteration"] = new_iter
            iter_state["started_at"] = ""
        current_iter = int(iter_state.get("current_iteration") or new_iter)
        current_iter_started = str(iter_state.get("started_at") or "").strip()

    if ts and current_iter and not current_iter_started:
        iter_state["started_at"] = ts.isoformat()
        current_iter_started = str(iter_state.get("started_at") or "").strip()

    trig = re.search(r"Iteration\s+(\d+)\s+job\s+triggered\s+in\s+(\d+)\s+seconds", clean_line, flags=re.I)
    if trig:
        iter_trigger[str(int(trig.group(1)))] = int(trig.group(2))

    if ts and "All data loader jobs completed successfully" in clean_line:
        if current_iter and current_iter_started:
            try:
                t0 = dt.datetime.fromisoformat(current_iter_started.replace("Z", "+00:00"))
                iter_runs[str(current_iter)] = max(0.0, (ts - t0).total_seconds())
            except (TypeError, ValueError):
                pass
        iter_state["current_iteration"] = 0
        iter_state["started_at"] = ""

    if iter_runs:
        s["iteration_run_durations_sec"] = iter_runs
    if iter_trigger:
        s["iteration_trigger_sec"] = iter_trigger
    s["_iteration_timing_state"] = iter_state
    step_durations = dict(s.get("step_durations_sec") or {})
    timing_state = dict(s.get("_timing_state") or {})
    current_phase = str(timing_state.get("current_phase") or "").strip()
    current_phase_started = timing_state.get("phase_started_at")
    if ts:
        timing_state["last_ts"] = ts.isoformat()
    if phase and ts:
        if current_phase and current_phase_started and current_phase != phase:
            try:
                start_dt = dt.datetime.fromisoformat(str(current_phase_started).replace("Z", "+00:00"))
                elapsed = max(0.0, (ts - start_dt).total_seconds())
                step_durations[current_phase] = float(step_durations.get(current_phase, 0.0)) + elapsed
            except (ValueError, TypeError):
                pass
        if current_phase != phase:
            timing_state["current_phase"] = phase
            timing_state["phase_started_at"] = ts.isoformat()

    if step_durations:
        s["step_durations_sec"] = step_durations
    s["_timing_state"] = timing_state

    if "All iterations completed successfully" in clean_line:
        s["status_text"] = "All iterations completed successfully"
    elif "iteration(s) failed" in clean_line:
        s["status_text"] = clean_line.strip()

    s["last_log_line"] = clean_line[-500:]
    s["last_update_at"] = dt.datetime.now(dt.timezone.utc).isoformat()
    return s


def _finalize_cg_data_loader_summary(summary: dict, finished_at_iso: str) -> dict:
    """Close in-progress timing phase and remove parser-private fields."""
    s = dict(summary or {})
    step_durations = dict(s.get("step_durations_sec") or {})
    timing_state = dict(s.get("_timing_state") or {})
    current_phase = str(timing_state.get("current_phase") or "").strip()
    started_iso = str(timing_state.get("phase_started_at") or "").strip()
    last_ts_iso = str(timing_state.get("last_ts") or "").strip()
    end_iso = last_ts_iso or finished_at_iso
    if current_phase and started_iso and end_iso:
        try:
            t0 = dt.datetime.fromisoformat(started_iso.replace("Z", "+00:00"))
            t1 = dt.datetime.fromisoformat(end_iso.replace("Z", "+00:00"))
            elapsed = max(0.0, (t1 - t0).total_seconds())
            step_durations[current_phase] = float(step_durations.get(current_phase, 0.0)) + elapsed
        except (TypeError, ValueError):
            pass
    if step_durations:
        s["step_durations_sec"] = {k: round(float(v), 2) for k, v in step_durations.items() if float(v) > 0}

    iter_runs = dict(s.get("iteration_run_durations_sec") or {})
    iter_state = dict(s.get("_iteration_timing_state") or {})
    current_iter = int(iter_state.get("current_iteration") or 0)
    started_iso_i = str(iter_state.get("started_at") or "").strip()
    if current_iter and started_iso_i:
        try:
            t0 = dt.datetime.fromisoformat(started_iso_i.replace("Z", "+00:00"))
            t1 = dt.datetime.fromisoformat((last_ts_iso or finished_at_iso).replace("Z", "+00:00"))
            iter_runs[str(current_iter)] = max(0.0, (t1 - t0).total_seconds())
        except (TypeError, ValueError):
            pass
    if iter_runs:
        s["iteration_run_durations_sec"] = {k: round(float(v), 2) for k, v in iter_runs.items() if float(v) >= 0}
        s["iteration_run_timings"] = [
            {"iteration": int(k), "duration_sec": round(float(v), 2)}
            for k, v in sorted(
                ((k, v) for k, v in s["iteration_run_durations_sec"].items()),
                key=lambda kv: int(str(kv[0]) or 0),
            )
        ]
    s.pop("_timing_state", None)
    s.pop("_iteration_timing_state", None)
    return s


def _derive_cg_data_loader_timing_summary_from_log_text(log_text: str) -> dict:
    """Parse an existing CG data-loader run log and derive step timings."""
    summary: dict[str, Any] = {}
    for raw_line in str(log_text or "").splitlines():
        summary = _update_cg_data_loader_summary_from_line(summary, raw_line)
    return _finalize_cg_data_loader_summary(summary, dt.datetime.now(dt.timezone.utc).isoformat())


def _extract_cg_live_log_paths(summary: dict | None) -> list[Path]:
    paths: list[Path] = []
    if not isinstance(summary, dict):
        return paths
    for raw in (summary.get("cg_live_log_paths") or []):
        p = Path(str(raw or "").strip())
        if not p:
            continue
        if not p.is_absolute():
            p = (PROJECT_DIR / p).resolve()
        else:
            p = p.resolve()
        try:
            p.relative_to(PROJECT_DIR)
        except ValueError:
            continue
        if p.is_file() and p not in paths:
            paths.append(p)
    return paths


def _has_cg_data_loader_timing_record(run_id: str) -> bool:
    rid = str(run_id or "").strip()
    if not rid:
        return False
    try:
        for rec in load_records(CG_DATA_LOADER_TIMINGS_FILE, max_lines=5000):
            if str(rec.get("run_id") or "").strip() == rid:
                return True
    except Exception:
        return False
    return False


def _cg_monitor_load_configs() -> list[dict]:
    if not CG_MONITOR_CONFIG_FILE.is_file():
        return []
    try:
        data = json.loads(CG_MONITOR_CONFIG_FILE.read_text(encoding="utf-8"))
    except Exception:
        return []
    if not isinstance(data, list):
        return []
    out: list[dict] = []
    for row in data:
        if isinstance(row, dict):
            out.append(dict(row))
    return out


def _cg_monitor_save_configs(rows: list[dict]) -> None:
    payload = json.dumps(rows, ensure_ascii=False, indent=2, sort_keys=True)
    CG_MONITOR_CONFIG_FILE.write_text(payload + "\n", encoding="utf-8")


def _cg_monitor_cfg_id(pc_ip: str) -> str:
    return f"cgmon-{str(pc_ip or '').strip().replace('.', '-')}"


def _cg_monitor_parse_summary_counts(log_text: str) -> dict[str, Any]:
    txt = str(log_text or "")
    m = re.search(r"PASS=(\d+)\s+WARN=(\d+)\s+CRITICAL=(\d+)\s+FAIL=(\d+)", txt)
    counts = {
        "pass": int(m.group(1)) if m else 0,
        "warn": int(m.group(2)) if m else 0,
        "critical": int(m.group(3)) if m else 0,
        "fail": int(m.group(4)) if m else 0,
    }
    overall = ""
    m2 = re.search(r"OVERALL:\s+([A-Z_]+)", txt)
    if m2:
        overall = str(m2.group(1) or "").strip()
    counts["overall"] = overall
    return counts


def _cg_monitor_kubeconfig_for_pc(pc_ip: str, pc_user: str = "", pc_password: str = "") -> Path | None:
    """Get kubeconfig path for PC, auto-fetching if not present."""
    kubeconfig_dir = PROJECT_DIR / "kubeconfigs"
    kubeconfig_path = kubeconfig_dir / f"{pc_ip}_kubeconfig"
    
    if kubeconfig_path.exists():
        return kubeconfig_path

    # Global fallback: fetch kubeconfig from PC via mspctl and cache project-local.
    user = (pc_user or CURATOR_PC_SSH_USER or "").strip()
    password = str(pc_password or CURATOR_PC_SSH_PASSWORD or "")
    if not (pc_ip and user and password):
        return None
    cache_dir = PROJECT_DIR / "kubeconfigs"
    cache_dir.mkdir(parents=True, exist_ok=True)
    cached = cache_dir / f"{pc_ip}_kubeconfig"
    cmd = [
        "sshpass",
        "-p",
        password,
        "ssh",
        *CG_SSH_OPTIONS,
        f"{user}@{pc_ip}",
        "/usr/local/nutanix/cluster/bin/mspctl cls kubeconfig nc",
    ]
    try:
        res = subprocess.run(cmd, capture_output=True, text=True, timeout=30, check=False)
        txt = (res.stdout or "").strip()
        if res.returncode == 0 and txt and ("apiVersion:" in txt or "clusters:" in txt):
            cached.write_text(txt + "\n", encoding="utf-8")
            return cached
    except Exception:
        return None
    return None


def _cg_monitor_prometheus_url_from_pc(pc_ip: str, pc_user: str = "", pc_password: str = "") -> str:
    """Resolve Prometheus endpoint as NC cluster IP + NodePort via PC mspctl."""
    user = (pc_user or CURATOR_PC_SSH_USER or "").strip()
    password = str(pc_password or CURATOR_PC_SSH_PASSWORD or "")
    if not (pc_ip and user and password):
        return ""
    remote_cmd = (
        "set -o pipefail; "
        "nc_ip=$( /usr/local/nutanix/cluster/bin/mspctl cls ssh nc --cmd "
        "\"hostname -I | awk '{print \\$1}'\" 2>/dev/null | tr -s ' ' '\\n' | grep -m1 -E '^[0-9]+\\.[0-9]+\\.[0-9]+\\.[0-9]+$' ); "
        "np=$( /usr/local/nutanix/cluster/bin/mspctl cls ssh nc --cmd "
        "\"kubectl get svc -n ntnx-system prometheus-automation -o jsonpath='{.spec.ports[?(@.port==9090)].nodePort}'\" 2>/dev/null | grep -m1 -E '[0-9]{4,5}' ); "
        "if [ -z \"$np\" ]; then "
        "np=$( /usr/local/nutanix/cluster/bin/mspctl cls ssh nc --cmd "
        "\"kubectl get svc -n ntnx-system prometheus-k8s-nodeport-exposed -o jsonpath='{.spec.ports[?(@.port==9090)].nodePort}'\" 2>/dev/null | grep -m1 -E '[0-9]{4,5}' ); "
        "fi; "
        "if [ -n \"$nc_ip\" ] && [ -n \"$np\" ]; then echo \"https://$nc_ip:$np\"; fi"
    )
    cmd = [
        "sshpass",
        "-p",
        password,
        "ssh",
        *CG_SSH_OPTIONS,
        f"{user}@{pc_ip}",
        remote_cmd,
    ]
    try:
        res = subprocess.run(cmd, capture_output=True, text=True, timeout=45, check=False)
        line = str(res.stdout or "").strip().splitlines()
        if not line:
            return ""
        cand = line[-1].strip()
        if re.match(r"^https?://\d+\.\d+\.\d+\.\d+:\d{2,5}$", cand):
            return cand
    except Exception:
        return ""
    return ""


def _cg_monitor_run_once(cfg: dict) -> None:
    cfg_id = str(cfg.get("id") or "")
    pc_ip = str(cfg.get("pc_ip") or "")
    started = dt.datetime.now(dt.timezone.utc)
    run_id = f"{cfg_id}_{started.strftime('%Y%m%dT%H%M%S_%f')}"
    log_path = CG_MONITOR_LOG_DIR / f"{run_id}.log"

    kubeconfig_path = _cg_monitor_kubeconfig_for_pc(
        pc_ip,
        pc_user=str(cfg.get("pc_user") or ""),
        pc_password=str(cfg.get("pc_password") or ""),
    )
    script_path = PROJECT_DIR / "monitor" / "scripts" / "cg_daily_health_checks.sh"

    env = dict(os.environ)
    env["CG_NAMESPACE"] = "ncm-cg"
    env["KUBECONFIG_PATH"] = str(kubeconfig_path) if kubeconfig_path is not None else ""
    env["NCM_BASE_URL"] = str(cfg.get("ncm_base_url") or f"https://{pc_ip}:9440")
    token = str(cfg.get("ncm_token") or "")
    if token:
        env["NCM_TOKEN"] = token
    prom_url = str(cfg.get("prometheus_base_url") or "").strip()
    if not prom_url:
        prom_url = _cg_monitor_prometheus_url_from_pc(
            pc_ip,
            pc_user=str(cfg.get("pc_user") or ""),
            pc_password=str(cfg.get("pc_password") or ""),
        )
    if prom_url:
        env["PROMETHEUS_BASE_URL"] = prom_url
    prom_token = str(cfg.get("prometheus_token") or "")
    if prom_token:
        env["PROMETHEUS_TOKEN"] = prom_token
    prom_window = str(cfg.get("prom_query_window") or "15m").strip() or "15m"
    env["PROM_QUERY_WINDOW"] = prom_window
    env["PROM_NS_LABEL"] = str(cfg.get("prom_namespace_label") or "ncm-cg").strip() or "ncm-cg"

    status = "error"
    error = ""
    log_text = ""
    try:
        if not script_path.is_file():
            raise FileNotFoundError(f"Monitor script missing: {script_path}")
        with open(log_path, "w", encoding="utf-8") as fh:
            fh.write(f"{started.isoformat()} [INFO] Starting CG monitor check for {pc_ip}\n")
            if kubeconfig_path is None:
                fh.write(f"{started.isoformat()} [ERROR] Could not resolve kubeconfig (local or via PC mspctl).\n")
            else:
                fh.write(f"{started.isoformat()} [INFO] Resolved kubeconfig: {kubeconfig_path}\n")
            if prom_url:
                fh.write(f"{started.isoformat()} [INFO] Resolved Prometheus URL: {prom_url}\n")
            else:
                fh.write(f"{started.isoformat()} [WARN] Could not auto-resolve Prometheus URL from PC.\n")
            fh.flush()
            proc = subprocess.run(
                ["bash", str(script_path)],
                cwd=str(PROJECT_DIR / "monitor"),
                env=env,
                stdout=fh,
                stderr=subprocess.STDOUT,
                text=True,
                check=False,
                timeout=600,
            )
            if proc.returncode == 0:
                status = "complete"
            else:
                status = "error"
                error = f"Monitor script exited with code {proc.returncode}"
        try:
            log_text = log_path.read_text(encoding="utf-8", errors="replace")
        except OSError:
            log_text = ""
    except subprocess.TimeoutExpired:
        status = "error"
        error = "Monitor script timed out after 600 seconds"
    except Exception as e:
        status = "error"
        error = str(e)

    finished = dt.datetime.now(dt.timezone.utc)
    summary_counts = _cg_monitor_parse_summary_counts(log_text)
    prev_runs = [
        r
        for r in load_records(CG_MONITOR_HISTORY_FILE, max_lines=2000)
        if isinstance(r, dict) and str((r or {}).get("cfg_id") or "") == cfg_id
    ]
    prev = prev_runs[0] if prev_runs else None
    trend = {}
    if isinstance(prev, dict):
        trend = {
            "prev_run_id": str(prev.get("id") or ""),
            "prev_overall": str(prev.get("overall") or ""),
            "overall_changed": str(prev.get("overall") or "") != str(summary_counts.get("overall") or ""),
            "delta_warn": int(summary_counts.get("warn") or 0) - int(prev.get("warn") or 0),
            "delta_critical": int(summary_counts.get("critical") or 0) - int(prev.get("critical") or 0),
            "delta_fail": int(summary_counts.get("fail") or 0) - int(prev.get("fail") or 0),
        }
        try:
            with open(log_path, "a", encoding="utf-8") as fh:
                fh.write("\n============================================================\n")
                fh.write("TREND VS PREVIOUS RUN\n")
                fh.write("============================================================\n")
                fh.write(
                    f"Current overall={summary_counts.get('overall') or '-'} | Previous overall={trend.get('prev_overall') or '-'}\n"
                )
                fh.write(
                    f"delta_warn={trend.get('delta_warn')} delta_critical={trend.get('delta_critical')} delta_fail={trend.get('delta_fail')}\n"
                )
        except OSError:
            pass
    append_record(
        CG_MONITOR_HISTORY_FILE,
        {
            "id": run_id,
            "cfg_id": cfg_id,
            "pc_ip": pc_ip,
            "status": status,
            "error": error,
            "started_at": started.isoformat(),
            "finished_at": finished.isoformat(),
            "duration_sec": max(0.0, (finished - started).total_seconds()),
            "log_path": str(log_path),
            "download_url": f"/download/cg_monitor/{run_id}",
            "pass": int(summary_counts.get("pass") or 0),
            "warn": int(summary_counts.get("warn") or 0),
            "critical": int(summary_counts.get("critical") or 0),
            "fail": int(summary_counts.get("fail") or 0),
            "overall": str(summary_counts.get("overall") or ""),
            "trend": trend,
        },
    )
    with _cg_monitor_lock:
        _cg_monitor_running.pop(cfg_id, None)


def _cg_monitor_supervisor_loop() -> None:
    while True:
        now = dt.datetime.now(dt.timezone.utc)
        try:
            with _cg_monitor_lock:
                rows = _cg_monitor_load_configs()
                changed = False
                for row in rows:
                    if not isinstance(row, dict):
                        continue
                    if not bool(row.get("enabled", True)):
                        continue
                    cfg_id = str(row.get("id") or "")
                    if not cfg_id or cfg_id in _cg_monitor_running:
                        continue
                    next_run_at = str(row.get("next_run_at") or "")
                    due = True
                    if next_run_at:
                        try:
                            due = dt.datetime.fromisoformat(next_run_at.replace("Z", "+00:00")) <= now
                        except Exception:
                            due = True
                    if not due:
                        continue
                    freq = max(5, int(row.get("frequency_minutes") or 60))
                    row["last_started_at"] = now.isoformat()
                    row["next_run_at"] = (now + dt.timedelta(minutes=freq)).isoformat()
                    _cg_monitor_running[cfg_id] = now.isoformat()
                    threading.Thread(target=_cg_monitor_run_once, args=(dict(row),), daemon=True, name=f"cgmon-{cfg_id[:18]}").start()
                    changed = True
                if changed:
                    _cg_monitor_save_configs(rows)
        except Exception:
            APP_LOGGER.exception("CG monitor supervisor loop error")
        time.sleep(20)


def _ensure_cg_monitor_supervisor() -> None:
    global _cg_monitor_supervisor_started
    with _cg_monitor_lock:
        if _cg_monitor_supervisor_started:
            return
        t = threading.Thread(target=_cg_monitor_supervisor_loop, daemon=True, name="cg-monitor-supervisor")
        t.start()
        _cg_monitor_supervisor_started = True


def _enqueue_cg_data_loader_run(
    pc_ip: str,
    *,
    pc_user: str = "",
    pc_password: str = "",
    iterations: int = 2,
    sleep_duration: int = 10800,
    backfill_hours: int = 8,
    wait_after_completion: int = 300,
    log_check_interval: int = 15,
    collect_cg_namespace_logs_per_iteration: bool = True,
) -> str:
    """Start trigger_data_loader.sh as a background run."""
    if not CG_DATA_LOADER_SCRIPT_PATH.is_file():
        raise FileNotFoundError(f"CG data-loader script not found: {CG_DATA_LOADER_SCRIPT_PATH}")

    run_id, log_path = _allocate_run_id_and_path(pc_ip or "cg-data-loader")
    cg_live_dir = (CG_LIVE_LOG_DIR / run_id).resolve()
    queued_at = dt.datetime.now(dt.timezone.utc).isoformat()
    cancel_ev = threading.Event()
    nc_fqdn = _nc_fqdn_from_pc_ip(pc_ip)
    if not nc_fqdn:
        raise ValueError("Invalid pc_ip; could not derive NC FQDN.")

    job_details = {
        "pc_ip": pc_ip,
        "nc_fqdn": nc_fqdn,
        "script_path": str(CG_DATA_LOADER_SCRIPT_PATH),
        "pc_user": (pc_user or CURATOR_PC_SSH_USER),
        "iterations": int(iterations),
        "sleep_duration": int(sleep_duration),
        "backfill_hours": int(backfill_hours),
        "wait_after_completion": int(wait_after_completion),
        "log_check_interval": int(log_check_interval),
        "collect_cg_namespace_logs_per_iteration": bool(collect_cg_namespace_logs_per_iteration),
        "cg_live_log_dir": str(cg_live_dir),
    }
    with runs_lock:
        runs[run_id] = {
            "status": "queued",
            "log_path": str(log_path),
            "error": "",
            "base_url": "",
            "pc_host": pc_ip,
            "pc_host_key": _pc_host_key(pc_ip),
            "queued_at": queued_at,
            "cancel_event": cancel_ev,
            "job_kind": "cg_data_loader",
            "job_details": job_details,
            "summary": {
                "pc_ip": pc_ip,
                "iterations": int(iterations),
                "current_iteration": 0,
                "successful_iterations": 0,
                "failed_iterations": 0,
                "status_text": "",
                "collect_cg_namespace_logs_per_iteration": bool(collect_cg_namespace_logs_per_iteration),
            },
        }

    def _worker() -> None:
        with runs_lock:
            if run_id in runs:
                runs[run_id]["status"] = "running"
                runs[run_id]["running_started_at"] = dt.datetime.now(dt.timezone.utc).isoformat()

        cmd = [
            "bash",
            str(CG_DATA_LOADER_SCRIPT_PATH),
            str(pc_ip),
            str(pc_user or CURATOR_PC_SSH_USER),
        ]
        start_ts = dt.datetime.now(dt.timezone.utc)
        exit_code = 1
        proc: subprocess.Popen | None = None
        try:
            env = dict(os.environ)
            env["PYTHONUNBUFFERED"] = "1"
            env["PC_IP"] = str(pc_ip)
            env["PC_USER"] = str(pc_user or CURATOR_PC_SSH_USER)
            env["PC_PASSWORD"] = str(pc_password or CURATOR_PC_SSH_PASSWORD)
            env["ITERATIONS"] = str(int(iterations))
            env["SLEEP_DURATION"] = str(int(sleep_duration))
            env["BACKFILL_HOURS"] = str(int(backfill_hours))
            env["WAIT_AFTER_COMPLETION"] = str(int(wait_after_completion))
            env["LOG_CHECK_INTERVAL"] = str(int(log_check_interval))
            env["COLLECT_CG_NAMESPACE_LOGS_PER_ITERATION"] = "1" if collect_cg_namespace_logs_per_iteration else "0"
            env["CG_NAMESPACE_LOG_TAIL_LINES"] = "120"
            env["CG_NAMESPACE_LIVE_MAX_SECONDS"] = "28800"
            env["CG_RUN_ID"] = run_id
            env["CG_NAMESPACE_LIVE_LOG_DIR"] = str(cg_live_dir)
            with open(log_path, "w", encoding="utf-8") as log_fh:
                log_fh.write(f"{start_ts.isoformat()} [INFO] Starting CG data-loader job: {' '.join(cmd)}\n")
                log_fh.flush()
                proc = subprocess.Popen(
                    cmd,
                    cwd=str(CG_DATA_LOADER_SCRIPT_PATH.parent),
                    stdout=subprocess.PIPE,
                    stderr=subprocess.STDOUT,
                    text=True,
                    bufsize=1,
                    env=env,
                )
                with runs_lock:
                    if run_id in runs:
                        runs[run_id]["process"] = proc

                if proc.stdout is not None:
                    while True:
                        line = proc.stdout.readline()
                        if line:
                            line = line.rstrip("\n")
                            log_fh.write(f"{line}\n")
                            log_fh.flush()
                            with runs_lock:
                                row = runs.get(run_id)
                                if row is not None:
                                    row["summary"] = _update_cg_data_loader_summary_from_line(row.get("summary") or {}, line)
                        elif proc.poll() is not None:
                            break

                        if cancel_ev.is_set() and proc.poll() is None:
                            log_fh.write(f"{dt.datetime.now(dt.timezone.utc).isoformat()} [INFO] Cancel requested; stopping process\n")
                            log_fh.flush()
                            proc.terminate()
                            try:
                                proc.wait(timeout=8)
                            except subprocess.TimeoutExpired:
                                proc.kill()
                            break
                exit_code = proc.wait(timeout=5)
        except Exception as e:
            APP_LOGGER.exception("CG data-loader job failed")
            with runs_lock:
                if run_id in runs:
                    runs[run_id]["status"] = "error"
                    runs[run_id]["error"] = str(e)
                    runs[run_id]["finished_at"] = dt.datetime.now(dt.timezone.utc).isoformat()
            return
        finally:
            duration_sec = max(0.0, (dt.datetime.now(dt.timezone.utc) - start_ts).total_seconds())
            finished_at = dt.datetime.now(dt.timezone.utc).isoformat()
            with runs_lock:
                row = runs.get(run_id)
                if row is not None:
                    if cancel_ev.is_set():
                        row["status"] = "aborted"
                        row["error"] = "Cancelled by user."
                    elif exit_code == 0:
                        row["status"] = "complete"
                    else:
                        row["status"] = "error"
                        if not row.get("error"):
                            row["error"] = f"CG data-loader script exited with code {exit_code}"
                    row["finished_at"] = finished_at
                    row["timing"] = {"duration_sec": float(duration_sec), "n_vms": int(row.get("summary", {}).get("iterations") or 0)}
                    row.pop("process", None)
                    row.pop("thread", None)
                    row.pop("cancel_event", None)
                    final_summary = _finalize_cg_data_loader_summary(dict(row.get("summary") or {}), finished_at)
                    row["summary"] = final_summary
                else:
                    final_summary = {}

            hist = {
                "run_id": run_id,
                "job_kind": "cg_data_loader",
                "pc_host": pc_ip,
                "pc_host_key": _pc_host_key(pc_ip),
                "at": finished_at,
                "duration_sec": float(duration_sec),
                "n_vms": int(final_summary.get("iterations") or 0),
                "succeeded": int(final_summary.get("successful_iterations") or 0),
                "failed": int(final_summary.get("failed_iterations") or 0),
            }
            append_record(HISTORY_FILE, hist)
            append_record(
                CG_DATA_LOADER_TIMINGS_FILE,
                {
                    "run_id": run_id,
                    "pc_host": pc_ip,
                    "at": finished_at,
                    "duration_sec": float(duration_sec),
                    "step_durations_sec": final_summary.get("step_durations_sec") or {},
                    "iteration_run_durations_sec": final_summary.get("iteration_run_durations_sec") or {},
                    "iteration_run_timings": final_summary.get("iteration_run_timings") or [],
                    "iterations": int(final_summary.get("iterations") or 0),
                    "successful_iterations": int(final_summary.get("successful_iterations") or 0),
                    "failed_iterations": int(final_summary.get("failed_iterations") or 0),
                },
            )

    t = threading.Thread(target=_worker, daemon=True, name=f"cg-dataloader-{run_id[:10]}")
    with runs_lock:
        if run_id in runs:
            runs[run_id]["thread"] = t
    t.start()
    return run_id


def _cfg_to_dict(cfg: SnapshotConfig) -> dict:
    return {
        "base_url": cfg.base_url,
        "pc_user": cfg.pc_user,
        "pc_password": cfg.pc_password,
        "batch_size": cfg.batch_size,
        "recovery_point_type": cfg.recovery_point_type,
        "expiration_days": cfg.expiration_days,
        "poll_interval": cfg.poll_interval,
        "task_timeout_sec": cfg.task_timeout_sec,
        "task_soft_timeout_sec": cfg.task_soft_timeout_sec,
        "group_member_page": cfg.group_member_page,
        "sleep_before_task_poll_sec": cfg.sleep_before_task_poll_sec,
        "snapshot_trigger_mode": cfg.snapshot_trigger_mode,
        "force_snapshot": bool(getattr(cfg, "force_snapshot", False)),
        "snapshot_run_limit": str(getattr(cfg, "snapshot_run_limit", "") or ""),
        "skip_substrings": list(cfg.skip_substrings),
        "skip_regex_patterns": list(cfg.skip_regex_patterns),
        "target_vm_uuids": list(cfg.target_vm_uuids),
    }


def _cfg_from_dict(d: dict) -> SnapshotConfig:
    return SnapshotConfig(
        base_url=d["base_url"],
        pc_user=d["pc_user"],
        pc_password=d["pc_password"],
        batch_size=int(d["batch_size"]),
        recovery_point_type=d["recovery_point_type"],
        expiration_days=int(d["expiration_days"]),
        poll_interval=float(d["poll_interval"]),
        task_timeout_sec=int(d["task_timeout_sec"]),
        task_soft_timeout_sec=int(d.get("task_soft_timeout_sec") or 120),
        group_member_page=int(d["group_member_page"]),
        sleep_before_task_poll_sec=float(d["sleep_before_task_poll_sec"]),
        snapshot_trigger_mode=d["snapshot_trigger_mode"],
        force_snapshot=bool(d.get("force_snapshot", False)),
        snapshot_run_limit=str(d.get("snapshot_run_limit") or "").strip(),
        skip_substrings=tuple(d.get("skip_substrings") or ()),
        skip_regex_patterns=tuple(d.get("skip_regex_patterns") or ()),
        target_vm_uuids=tuple(d.get("target_vm_uuids") or ()),
    )


def _disk_cfg_to_dict(cfg: DiskOpConfig) -> dict:
    return {
        "base_url": cfg.base_url,
        "pc_user": cfg.pc_user,
        "pc_password": cfg.pc_password,
        "group_member_page": int(cfg.group_member_page),
        "skip_substrings": list(cfg.skip_substrings),
        "skip_regex_patterns": list(cfg.skip_regex_patterns),
        "random_seed": cfg.random_seed,
        "mode": cfg.mode,
        "guest_ssh_user": cfg.guest_ssh_user,
        "guest_ssh_password": cfg.guest_ssh_password,
        "guest_ssh_port": int(cfg.guest_ssh_port),
        "guest_ssh_connect_timeout": float(cfg.guest_ssh_connect_timeout),
        "guest_ssh_command_timeout": float(cfg.guest_ssh_command_timeout),
        "guest_target_file": cfg.guest_target_file,
        "guest_delete_glob": cfg.guest_delete_glob,
        "guest_dd_bs": cfg.guest_dd_bs,
        "create_count_mib": int(cfg.create_count_mib),
        "churn_count_mib": int(cfg.churn_count_mib),
        "disk_run_limit": cfg.disk_run_limit,
        "guest_min_memory_mib": int(cfg.guest_min_memory_mib),
        "guest_ssh_parallel": int(cfg.guest_ssh_parallel),
        "parallel_clusters": bool(cfg.parallel_clusters),
        "vm_per_cluster": int(cfg.vm_per_cluster),
        "cluster_pe_top_monitor": bool(cfg.cluster_pe_top_monitor),
        "cluster_cpu_max_pct": float(cfg.cluster_cpu_max_pct),
        "cluster_mem_max_pct": float(cfg.cluster_mem_max_pct),
        "cluster_adaptive_ssh_parallel": bool(cfg.cluster_adaptive_ssh_parallel),
        "cluster_adaptive_cpu_threshold_pct": float(cfg.cluster_adaptive_cpu_threshold_pct),
        "cluster_adaptive_ramp": cfg.cluster_adaptive_ramp,
        "cluster_adaptive_ssh_step": int(cfg.cluster_adaptive_ssh_step),
        "cluster_adaptive_ssh_ceiling": int(cfg.cluster_adaptive_ssh_ceiling),
        "cluster_adaptive_cpu_spike_delta_pct": float(cfg.cluster_adaptive_cpu_spike_delta_pct),
        "cluster_adaptive_overload_pause_sec": float(cfg.cluster_adaptive_overload_pause_sec),
        "cluster_adaptive_cooldown_sec": float(cfg.cluster_adaptive_cooldown_sec),
        "cluster_util_pause_sec": float(cfg.cluster_util_pause_sec),
        "cluster_util_max_retry_sec": float(cfg.cluster_util_max_retry_sec),
        "pe_cvm_ips_multiline": cfg.pe_cvm_ips_multiline,
        "pe_prism_rest_port": int(cfg.pe_prism_rest_port),
        "pe_cvm_ssh_user": cfg.pe_cvm_ssh_user,
        "pe_cvm_ssh_password": cfg.pe_cvm_ssh_password,
        "pe_cvm_ssh_port": int(cfg.pe_cvm_ssh_port),
    }


def _disk_cfg_from_dict(d: dict) -> DiskOpConfig:
    return DiskOpConfig(
        base_url=str(d.get("base_url") or "").strip(),
        pc_user=str(d.get("pc_user") or "").strip(),
        pc_password=str(d.get("pc_password") or ""),
        group_member_page=int(d.get("group_member_page") or 500),
        skip_substrings=tuple(d.get("skip_substrings") or ()),
        skip_regex_patterns=tuple(d.get("skip_regex_patterns") or ()),
        random_seed=d.get("random_seed"),
        mode=str(d.get("mode") or "update").strip() or "update",
        guest_ssh_user=str(d.get("guest_ssh_user") or "root").strip() or "root",
        guest_ssh_password=str(d.get("guest_ssh_password") or ""),
        guest_ssh_port=int(d.get("guest_ssh_port") or 22),
        guest_ssh_connect_timeout=float(d.get("guest_ssh_connect_timeout") or 30.0),
        guest_ssh_command_timeout=float(d.get("guest_ssh_command_timeout") or 7200.0),
        guest_target_file=str(d.get("guest_target_file") or "/root/dummy_snapshot_data_1.img"),
        guest_delete_glob=str(d.get("guest_delete_glob") or "/root/dummy_snapshot_data_*.img"),
        guest_dd_bs=str(d.get("guest_dd_bs") or "1M").strip() or "1M",
        create_count_mib=max(1, int(d.get("create_count_mib") or 1024)),
        churn_count_mib=max(1, int(d.get("churn_count_mib") or 500)),
        disk_run_limit=str(d.get("disk_run_limit") or "").strip(),
        guest_min_memory_mib=max(0, int(d.get("guest_min_memory_mib") or 250)),
        guest_ssh_parallel=max(1, int(d.get("guest_ssh_parallel") or 10)),
        parallel_clusters=bool(d.get("parallel_clusters")),
        vm_per_cluster=max(0, int(d.get("vm_per_cluster") or 0)),
        cluster_pe_top_monitor=bool(d.get("cluster_pe_top_monitor", True)),
        cluster_cpu_max_pct=float(d.get("cluster_cpu_max_pct") or 85.0),
        cluster_mem_max_pct=float(d.get("cluster_mem_max_pct") or 0.0),
        cluster_adaptive_ssh_parallel=bool(d.get("cluster_adaptive_ssh_parallel")),
        cluster_adaptive_cpu_threshold_pct=float(d.get("cluster_adaptive_cpu_threshold_pct") or 90.0),
        cluster_adaptive_ramp=str(d.get("cluster_adaptive_ramp") or "180/5,300/3"),
        cluster_adaptive_ssh_step=int(d.get("cluster_adaptive_ssh_step") or 2),
        cluster_adaptive_ssh_ceiling=int(d.get("cluster_adaptive_ssh_ceiling") or 0),
        cluster_adaptive_cpu_spike_delta_pct=float(d.get("cluster_adaptive_cpu_spike_delta_pct") or 10.0),
        cluster_adaptive_overload_pause_sec=float(d.get("cluster_adaptive_overload_pause_sec") or 10.0),
        cluster_adaptive_cooldown_sec=float(d.get("cluster_adaptive_cooldown_sec") or 300.0),
        cluster_util_pause_sec=float(d.get("cluster_util_pause_sec") or 30.0),
        cluster_util_max_retry_sec=float(d.get("cluster_util_max_retry_sec") or 1800.0),
        pe_cvm_ips_multiline=str(d.get("pe_cvm_ips_multiline") or ""),
        pe_prism_rest_port=int(d.get("pe_prism_rest_port") or 9440),
        pe_cvm_ssh_user=str(d.get("pe_cvm_ssh_user") or ""),
        pe_cvm_ssh_password=str(d.get("pe_cvm_ssh_password") or ""),
        pe_cvm_ssh_port=int(d.get("pe_cvm_ssh_port") or 22),
    )


def _load_schedules_from_disk() -> None:
    global schedules
    if not SCHEDULES_FILE.is_file():
        schedules = {}
        return
    try:
        data = json.loads(SCHEDULES_FILE.read_text(encoding="utf-8"))
        schedules = data if isinstance(data, dict) else {}
    except (OSError, json.JSONDecodeError):
        schedules = {}


def _persist_schedules() -> None:
    with schedules_lock:
        blob = json.dumps(schedules, indent=2)
    tmp = SCHEDULES_FILE.with_suffix(".json.tmp")
    tmp.write_text(blob, encoding="utf-8")
    tmp.replace(SCHEDULES_FILE)


def _load_schedule_jobs_from_disk() -> None:
    global schedule_jobs
    if not SCHEDULE_JOBS_FILE.is_file():
        schedule_jobs = {}
        return
    try:
        data = json.loads(SCHEDULE_JOBS_FILE.read_text(encoding="utf-8"))
        schedule_jobs = data if isinstance(data, dict) else {}
    except (OSError, json.JSONDecodeError):
        schedule_jobs = {}


def _persist_schedule_jobs() -> None:
    with schedule_jobs_lock:
        blob = json.dumps(schedule_jobs, indent=2)
    tmp = SCHEDULE_JOBS_FILE.with_suffix(".json.tmp")
    tmp.write_text(blob, encoding="utf-8")
    tmp.replace(SCHEDULE_JOBS_FILE)


def _append_schedule_job_event(schedule_job_id: str, event_type: str, message: str, **extra: Any) -> None:
    sjid = str(schedule_job_id or "").strip()
    if not sjid:
        return
    now_iso = dt.datetime.now(dt.timezone.utc).isoformat()
    with schedule_jobs_lock:
        rec = schedule_jobs.get(sjid)
        if not rec:
            return
        events = rec.setdefault("events", [])
        events.append(
            {
                "ts": now_iso,
                "type": str(event_type),
                "message": str(message),
                **extra,
            }
        )
        if len(events) > 400:
            rec["events"] = events[-400:]
    _persist_schedule_jobs()


def _in_progress_runs_for_pc(host_key: str) -> list[dict]:
    """Queued or running snapshot jobs for this Prism host (for schedule list + cancel UX)."""
    rows: list[dict] = []
    with runs_lock:
        for rid, info in runs.items():
            ik = info.get("pc_host_key") or _pc_host_key(info.get("pc_host") or "")
            if ik != host_key:
                continue
            st = str(info.get("status") or "")
            if st not in ("queued", "running"):
                continue
            try:
                job_url = url_for("job_status", run_id=rid)
            except RuntimeError:
                job_url = f"/job/{rid}"
            rows.append({"run_id": rid, "status": st, "job_url": job_url})
    return rows


def _active_disk_job_for_pc_key(pc_host_key: str) -> dict | None:
    """If a guest disk job is queued or running for this Prism host, return its run row."""
    key = (pc_host_key or "").strip().lower()
    if not key:
        return None
    with runs_lock:
        for rid, info in runs.items():
            if info.get("job_kind") != "disk":
                continue
            ik = str(info.get("pc_host_key") or "").strip().lower()
            if not ik:
                ik = _pc_host_key(str(info.get("pc_host") or ""))
            if ik != key:
                continue
            st = str(info.get("status") or "").lower()
            if st not in ("queued", "running"):
                continue
            try:
                ju = url_for("job_status", run_id=rid)
            except RuntimeError:
                ju = f"/job/{rid}"
            return {
                "run_id": rid,
                "status": st,
                "job_url": ju,
                "pc_host": str(info.get("pc_host") or ""),
            }
    return None


def _schedule_summaries() -> list[dict]:
    """Rows for index template (no passwords). Browser formats next_run_utc locally."""
    out: list[dict] = []
    with schedules_lock:
        items = list(schedules.items())
    for key, rec in items:
        pc = rec.get("pc_ip") or key
        kind = rec.get("kind") or "?"
        job_type = rec.get("job_type") or "snapshot"
        nr = (rec.get("next_run_utc") or "").strip()
        schedule_job_id = str(rec.get("schedule_job_id") or "").strip()
        extra = ""
        if kind == "recurring":
            cron_expr = str(rec.get("schedule_cron_expr") or "").strip()
            if cron_expr:
                extra = f"cron: {cron_expr}"
            else:
                extra = f"every {int(rec.get('recurring_interval_minutes') or 60)} min"
        elif kind == "for_loop":
            extra = (
                f"{int(rec.get('remaining_runs') or 0)} remaining"
                f" / {int(rec.get('requested_runs') or 0)} requested"
            )
        recent_jobs = []
        if schedule_job_id:
            with schedule_jobs_lock:
                sj = schedule_jobs.get(schedule_job_id) or {}
                recent_jobs = list(sj.get("recent_jobs") or [])[-5:]
                recent_jobs.reverse()
        out.append(
            {
                "pc_ip": pc,
                "pc_host_key": key,
                "kind": kind,
                "job_type": job_type,
                "next_run_utc": nr,
                "detail": extra,
                "in_progress": _in_progress_runs_for_pc(key),
                "schedule_job_id": schedule_job_id,
                "schedule_job_url": (f"/schedule_job/{schedule_job_id}" if schedule_job_id else ""),
                "recent_jobs": recent_jobs,
                "_sort": nr,
            }
        )
    out.sort(key=lambda r: r["_sort"])
    for row in out:
        row.pop("_sort", None)
    return out


def _interval_from_cron_expr(expr: str) -> int | None:
    """
    Best-effort parser for minute-based cron patterns.
    Supports:
      - */N * * * *
      - 0/N * * * *
      - N * * * * (run at minute N each hour -> 60 min cadence)
    Returns interval minutes when parseable, otherwise None.
    """
    raw = str(expr or "").strip()
    if not raw:
        return None
    parts = raw.split()
    if len(parts) != 5:
        return None
    minute = parts[0].strip()
    if minute.startswith("*/") or minute.startswith("0/"):
        try:
            step = int(minute.split("/", 1)[1])
        except (TypeError, ValueError):
            return None
        return max(1, min(step, 7 * 24 * 60))
    if minute.isdigit():
        return 60
    return None


def _enqueue_snapshot_run(cfg: SnapshotConfig, pc_host_display: str = "") -> str:
    """Start a background job; return run_id (log file run_<pc>_<utc_ts>.log)."""
    disp = (pc_host_display or "").strip()
    if not disp:
        host = urlparse(cfg.base_url).hostname
        disp = host or ""
    pc_for_name = disp or (urlparse(cfg.base_url).hostname or "pc")
    run_id, log_path = _allocate_run_id_and_path(pc_for_name)
    host_key = _pc_host_key(disp) or _pc_host_key(urlparse(cfg.base_url).hostname or "")
    queued_at = dt.datetime.now(dt.timezone.utc).isoformat()
    cancel_ev = threading.Event()
    with runs_lock:
        runs[run_id] = {
            "status": "queued",
            "log_path": str(log_path),
            "error": "",
            "base_url": cfg.base_url.rstrip("/"),
            "pc_host": disp,
            "pc_host_key": host_key,
            "queued_at": queued_at,
            "cancel_event": cancel_ev,
        }
    t = threading.Thread(
        target=_job,
        args=(run_id, cfg, log_path),
        daemon=True,
    )
    t.start()
    return run_id


def _scheduler_loop() -> None:
    utc = dt.timezone.utc
    log = logging.getLogger("bulk_snap.scheduler")
    while True:
        time.sleep(20)
        try:
            now = dt.datetime.now(utc)
            due_keys: list[str] = []
            with schedules_lock:
                for key, rec in list(schedules.items()):
                    nr_s = rec.get("next_run_utc")
                    if not nr_s:
                        continue
                    try:
                        nr = dt.datetime.fromisoformat(nr_s.replace("Z", "+00:00"))
                        if nr.tzinfo is None:
                            nr = nr.replace(tzinfo=utc)
                    except (TypeError, ValueError):
                        continue
                    if nr <= now:
                        due_keys.append(key)

            for key in due_keys:
                cfg_payload = None
                disk_cfg_payload = None
                pc_disp = ""
                schedule_kind = ""
                schedule_job_type = "snapshot"
                schedule_job_id = ""
                with schedules_lock:
                    cur = schedules.get(key)
                    if not cur:
                        continue
                    nr_s = cur.get("next_run_utc")
                    if not nr_s:
                        continue
                    try:
                        nr = dt.datetime.fromisoformat(nr_s.replace("Z", "+00:00"))
                        if nr.tzinfo is None:
                            nr = nr.replace(tzinfo=utc)
                    except (TypeError, ValueError):
                        continue
                    if nr > dt.datetime.now(utc):
                        continue
                    cfg_payload = cur.get("cfg")
                    disk_cfg_payload = cur.get("disk_cfg")
                    pc_disp = str(cur.get("pc_ip") or "")
                    schedule_kind = str(cur.get("kind") or "")
                    schedule_job_type = str(cur.get("job_type") or "snapshot")
                    schedule_job_id = str(cur.get("schedule_job_id") or "")
                    if schedule_kind == "one_time":
                        del schedules[key]
                    elif schedule_kind == "for_loop":
                        # For-loop state is updated only after successful enqueue.
                        pass
                    else:
                        interval = int(cur.get("recurring_interval_minutes") or 60)
                        interval = max(1, interval)
                        cur["next_run_utc"] = (
                            dt.datetime.now(utc) + dt.timedelta(minutes=interval)
                        ).isoformat()

                if cfg_payload:
                    _persist_schedules()
                    try:
                        # Never overlap scheduled runs for the same PC host.
                        # If one is already active, keep the schedule and retry soon.
                        if _in_progress_runs_for_pc(key):
                            _append_schedule_job_event(
                                schedule_job_id,
                                "loop_skipped_in_progress",
                                "Previous scheduled run is still active; waiting.",
                            )
                            if schedule_kind == "one_time":
                                with schedules_lock:
                                    if key in schedules:
                                        schedules[key]["next_run_utc"] = (
                                            dt.datetime.now(utc) + dt.timedelta(minutes=1)
                                        ).isoformat()
                                _persist_schedules()
                            continue
                        cfg = _cfg_from_dict(cfg_payload)
                        if schedule_job_type == "disk":
                            if not isinstance(disk_cfg_payload, dict):
                                raise RuntimeError("Scheduled disk job is missing disk_cfg.")
                            dcfg = _disk_cfg_from_dict(disk_cfg_payload)
                            run_id = _enqueue_disk_run(dcfg, pc_disp)
                        elif schedule_job_type == "full_pipeline":
                            if not isinstance(disk_cfg_payload, dict):
                                raise RuntimeError("Scheduled full pipeline is missing disk_cfg.")
                            dcfg = _disk_cfg_from_dict(disk_cfg_payload)
                            run_id = _enqueue_full_pipeline_run(cfg, dcfg, pc_disp)
                        else:
                            run_id = _enqueue_snapshot_run(cfg, pc_disp)
                        _append_schedule_job_event(
                            schedule_job_id,
                            "job_launched",
                            f"Launched {schedule_job_type} run {run_id}.",
                            run_id=run_id,
                            job_url=f"/job/{run_id}",
                        )
                        if schedule_job_id:
                            with schedule_jobs_lock:
                                sj = schedule_jobs.get(schedule_job_id)
                                if sj is not None:
                                    rj = sj.setdefault("recent_jobs", [])
                                    rj.append({"run_id": run_id, "job_url": f"/job/{run_id}"})
                                    if len(rj) > 20:
                                        sj["recent_jobs"] = rj[-20:]
                                    if schedule_kind == "one_time":
                                        sj["status"] = "completed"
                                    else:
                                        sj["status"] = "active"
                            _persist_schedule_jobs()
                        if schedule_kind == "for_loop":
                            schedule_job_changed = False
                            with schedules_lock:
                                cur2 = schedules.get(key)
                                if cur2:
                                    rem = int(cur2.get("remaining_runs") or 0)
                                    if rem <= 1:
                                        schedules.pop(key, None)
                                        _append_schedule_job_event(
                                            schedule_job_id,
                                            "loop_finished",
                                            "All requested loops were queued.",
                                        )
                                        with schedule_jobs_lock:
                                            sj = schedule_jobs.get(schedule_job_id)
                                            if sj is not None:
                                                sj["remaining_runs"] = 0
                                                sj["status"] = "completed"
                                                schedule_job_changed = True
                                        _persist_schedule_jobs()
                                    else:
                                        cur2["remaining_runs"] = rem - 1
                                        with schedule_jobs_lock:
                                            sj = schedule_jobs.get(schedule_job_id)
                                            if sj is not None:
                                                sj["remaining_runs"] = rem - 1
                                                schedule_job_changed = True
                                        interval = int(cur2.get("recurring_interval_minutes") or 60)
                                        interval = max(1, interval)
                                        cur2["next_run_utc"] = (
                                            dt.datetime.now(utc) + dt.timedelta(minutes=interval)
                                        ).isoformat()
                            _persist_schedules()
                            if schedule_job_changed:
                                _persist_schedule_jobs()
                    except Exception:
                        _append_schedule_job_event(
                            schedule_job_id,
                            "launch_failed",
                            f"Failed to launch scheduled run for host {key}.",
                        )
                        log.exception("Scheduled run failed to start for %s", key)
        except Exception:
            log.exception("Scheduler loop error")


def _parse_lines(text: str) -> tuple[str, ...]:
    out = []
    for line in (text or "").replace(",", "\n").splitlines():
        s = line.strip()
        if s:
            out.append(s)
    return tuple(out)


def _validate_regexes(patterns: tuple[str, ...]):
    for p in patterns:
        try:
            re.compile(p, re.IGNORECASE)
        except re.error as e:
            return f"Invalid regex {p!r}: {e}"
    return None


def _job(run_id: str, cfg: SnapshotConfig, log_path: Path) -> None:
    logger = logging.getLogger(f"snapshots.{run_id}")
    logger.setLevel(logging.DEBUG)
    logger.handlers.clear()
    logger.propagate = False
    
    # Per-job log file
    fh = logging.FileHandler(log_path, encoding="utf-8")
    fh.setFormatter(
        logging.Formatter("%(asctime)s %(levelname)s %(message)s")
    )
    logger.addHandler(fh)
    
    # Also log to consolidated snapshots.log
    for handler in SNAPSHOT_LOGGER.handlers:
        if isinstance(handler, logging.handlers.RotatingFileHandler):
            logger.addHandler(handler)

    with runs_lock:
        cancel_ev = runs[run_id].get("cancel_event")
        if not isinstance(cancel_ev, threading.Event):
            cancel_ev = threading.Event()
            runs[run_id]["cancel_event"] = cancel_ev

    try:
        with runs_lock:
            runs[run_id]["status"] = "running"
            runs[run_id]["error"] = ""
            runs[run_id]["running_started_at"] = dt.datetime.now(
                dt.timezone.utc
            ).isoformat()

        def _on_snapshot_progress(snap: dict) -> None:
            _set_snapshot_progress_hot(run_id, snap)

        try:
            result = run_snapshots(
                cfg, logger, cancel_ev, progress_callback=_on_snapshot_progress
            )
        except RunCancelled:
            finished_at = dt.datetime.now(dt.timezone.utc).isoformat()
            logger.info("Run cancelled by user.")
            with runs_lock:
                runs[run_id]["status"] = "aborted"
                runs[run_id]["error"] = "Cancelled by user."
                runs[run_id]["finished_at"] = finished_at
            return

        finished_at = dt.datetime.now(dt.timezone.utc).isoformat()
        with runs_lock:
            pc_h = runs[run_id].get("pc_host", "")
            pc_k = runs[run_id].get("pc_host_key", "") or _pc_host_key(pc_h)
        rec = {
            "run_id": run_id,
            "pc_host": pc_h,
            "pc_host_key": pc_k,
            "at": finished_at,
            "duration_sec": float(result["duration_sec"]),
            "n_vms": int(result["n_vms"]),
            "snapshot_trigger_mode": cfg.snapshot_trigger_mode,
            "batch_size": cfg.batch_size,
            "recovery_point_type": cfg.recovery_point_type,
            "succeeded": int(result["succeeded"]),
            "failed": int(result["failed"]),
            "other": int(result["other"]),
            "ignored": int(result["ignored"]),
            "rp_random_crash": int(result.get("rp_random_crash") or 0),
            "rp_random_app": int(result.get("rp_random_app") or 0),
        }
        append_record(HISTORY_FILE, rec)
        summary = {
            "n_vms": int(result["n_vms"]),
            "duration_sec": float(result["duration_sec"]),
            "succeeded": int(result["succeeded"]),
            "failed": int(result["failed"]),
            "other": int(result["other"]),
            "ignored": int(result["ignored"]),
            "recovery_point_type": cfg.recovery_point_type,
            "snapshot_trigger_mode": cfg.snapshot_trigger_mode,
            "batch_size": cfg.batch_size,
            "rp_random_crash": int(result.get("rp_random_crash") or 0),
            "rp_random_app": int(result.get("rp_random_app") or 0),
        }
        with runs_lock:
            runs[run_id]["status"] = "complete"
            runs[run_id]["finished_at"] = finished_at
            runs[run_id]["timing"] = {
                "duration_sec": result["duration_sec"],
                "n_vms": result["n_vms"],
            }
            runs[run_id]["summary"] = summary
            runs[run_id]["snapshot_progress"] = {
                "overall_done": int(result["n_vms"]),
                "overall_total": int(result["n_vms"]),
            }
    except Exception as e:
        logger.exception("Run failed")
        with runs_lock:
            runs[run_id]["status"] = "error"
            runs[run_id]["error"] = str(e)
            runs[run_id]["finished_at"] = dt.datetime.now(dt.timezone.utc).isoformat()
    finally:
        _pop_snapshot_progress_hot(run_id)
        with runs_lock:
            if run_id in runs:
                runs[run_id].pop("cancel_event", None)


def _enqueue_disk_run(
    dcfg: DiskOpConfig,
    pc_host_display: str = "",
    *,
    inventory_rows: list | None = None,
    duplicate_inventory_rows: int = 0,
    inventory_from_cache: bool = False,
) -> str:
    """Background guest disk SSH batch; returns run_id."""
    disp = (pc_host_display or "").strip()
    if not disp:
        host = urlparse(dcfg.base_url).hostname
        disp = host or ""
    pc_for_name = disp or (urlparse(dcfg.base_url).hostname or "pc")
    run_id, log_path = _allocate_run_id_and_path(f"{pc_for_name}_disk")
    host_key = _pc_host_key(disp) or _pc_host_key(urlparse(dcfg.base_url).hostname or "")
    queued_at = dt.datetime.now(dt.timezone.utc).isoformat()
    cancel_ev = threading.Event()
    with runs_lock:
        runs[run_id] = {
            "status": "queued",
            "log_path": str(log_path),
            "error": "",
            "base_url": dcfg.base_url.rstrip("/"),
            "pc_host": disp,
            "pc_host_key": host_key,
            "queued_at": queued_at,
            "cancel_event": cancel_ev,
            "job_kind": "disk",
            "disk_op_mode": str(getattr(dcfg, "mode", "") or ""),
            "disk_progress": None,
            "pe_cvm_ips_multiline": dcfg.pe_cvm_ips_multiline,
        }
    t = threading.Thread(
        target=_disk_job,
        args=(run_id, dcfg, log_path),
        kwargs={
            "inventory_rows": inventory_rows,
            "duplicate_inventory_rows": duplicate_inventory_rows,
            "inventory_from_cache": inventory_from_cache,
        },
        daemon=True,
    )
    t.start()
    return run_id


def _disk_job(
    run_id: str,
    dcfg: DiskOpConfig,
    log_path: Path,
    *,
    inventory_rows: list | None = None,
    duplicate_inventory_rows: int = 0,
    inventory_from_cache: bool = False,
) -> None:
    logger = logging.getLogger(f"diskops.{run_id}")
    logger.setLevel(logging.DEBUG)
    logger.handlers.clear()
    logger.propagate = False
    
    # Per-job log file
    fh = logging.FileHandler(log_path, encoding="utf-8")
    fh.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(message)s"))
    logger.addHandler(fh)
    
    # Also log to consolidated diskops.log
    for handler in DISKOPS_LOGGER.handlers:
        if isinstance(handler, logging.handlers.RotatingFileHandler):
            logger.addHandler(handler)

    with runs_lock:
        cancel_ev = runs[run_id].get("cancel_event")
        if not isinstance(cancel_ev, threading.Event):
            cancel_ev = threading.Event()
            runs[run_id]["cancel_event"] = cancel_ev

    try:
        with runs_lock:
            runs[run_id]["status"] = "running"
            runs[run_id]["error"] = ""
            runs[run_id]["running_started_at"] = dt.datetime.now(
                dt.timezone.utc
            ).isoformat()

        def _on_disk_progress(snap: dict) -> None:
            _set_disk_progress_hot(run_id, snap)

        try:
            result = run_disk_ops(
                dcfg,
                logger,
                cancel_ev,
                rows=inventory_rows,
                duplicate_inventory_rows=duplicate_inventory_rows,
                from_cache=inventory_from_cache,
                progress_callback=_on_disk_progress,
            )
        except RunCancelled:
            finished_at = dt.datetime.now(dt.timezone.utc).isoformat()
            logger.info("Disk job cancelled by user.")
            with _disk_progress_hot_lock:
                last_dp = _disk_progress_hot.get(run_id)
            with runs_lock:
                runs[run_id]["status"] = "aborted"
                runs[run_id]["error"] = "Cancelled by user."
                runs[run_id]["finished_at"] = finished_at
                if last_dp is not None:
                    runs[run_id]["disk_progress"] = last_dp
            return

        finished_at = dt.datetime.now(dt.timezone.utc).isoformat()
        summary = {
            "job_kind": "disk",
            "n_vms": int(result["n_vms"]),
            "eligible_for_guest_ssh": int(result.get("eligible_for_guest_ssh") or 0),
            "planned_guest_ssh_runs": int(result.get("planned_guest_ssh_runs") or 0),
            "target_vm_uuids": list(result.get("target_vm_uuids") or []),
            "disk_run_limit": str(result.get("disk_run_limit") or ""),
            "skipped_powered_off": int(result.get("skipped_powered_off") or 0),
            "skipped_below_min_memory": int(result.get("skipped_below_min_memory") or 0),
            "guest_min_memory_mib": int(dcfg.guest_min_memory_mib or 0),
            "guest_ssh_parallel": int(result.get("guest_ssh_parallel") or 10),
            "duration_sec": float(result["duration_sec"]),
            "succeeded": int(result["succeeded"]),
            "failed": int(result["failed"]),
            "other": int(result["other"]),
            "ignored": int(result["ignored"]),
            "disk_op_mode": str(result.get("mode") or ""),
            "guest_ssh_failure_count_by_category": result.get("guest_ssh_failure_count_by_category")
            or {},
            "parallel_clusters": bool(result.get("parallel_clusters")),
            "vm_per_cluster": int(result.get("vm_per_cluster") or 0),
            "cluster_pe_top_monitor": bool(result.get("cluster_pe_top_monitor")),
            "cluster_adaptive_ssh_parallel": bool(result.get("cluster_adaptive_ssh_parallel")),
        }
        dp_final = result.get("disk_progress") or {}
        vmc = (dp_final.get("vm_activity") or {}).get("completed") or []
        with runs_lock:
            rrow = runs.get(run_id, {})
            pc_h_rec = str(rrow.get("pc_host", "") or "")
            pc_k_rec = str(rrow.get("pc_host_key", "") or "") or _pc_host_key(pc_h_rec)
        hist_rec = {
            "job_kind": "disk",
            "run_id": run_id,
            "pc_host": pc_h_rec,
            "pc_host_key": pc_k_rec,
            "at": finished_at,
            "duration_sec": float(result["duration_sec"]),
            "n_vms": int(result["n_vms"]),
            "succeeded": int(result["succeeded"]),
            "failed": int(result["failed"]),
            "disk_op_mode": str(result.get("mode") or ""),
            "parallel_clusters": bool(result.get("parallel_clusters")),
            "guest_ssh_parallel": int(result.get("guest_ssh_parallel") or 0),
            "median_wall_sec_per_vm": _median_disk_vm_wall_sec(vmc),
            "metrics_timeline": dp_final.get("metrics_timeline"),
        }
        append_record(HISTORY_FILE, hist_rec)
        with runs_lock:
            runs[run_id]["status"] = "complete"
            runs[run_id]["finished_at"] = finished_at
            runs[run_id]["timing"] = {
                "duration_sec": result["duration_sec"],
                "n_vms": result["n_vms"],
            }
            runs[run_id]["summary"] = summary
            runs[run_id]["disk_progress"] = result.get("disk_progress")
    except Exception as e:
        logger.exception("Disk job failed")
        with runs_lock:
            runs[run_id]["status"] = "error"
            runs[run_id]["error"] = str(e)
            runs[run_id]["finished_at"] = dt.datetime.now(dt.timezone.utc).isoformat()
    finally:
        _pop_disk_progress_hot(run_id)
        with runs_lock:
            if run_id in runs:
                runs[run_id].pop("cancel_event", None)


def _wait_for_run_terminal_state(
    run_id: str,
    *,
    poll_sec: float = 2.0,
    cancel_event: threading.Event | None = None,
) -> tuple[str, dict]:
    while True:
        if cancel_event is not None and cancel_event.is_set():
            return "aborted", {}
        with runs_lock:
            info = runs.get(run_id) or {}
            status = str(info.get("status") or "").strip().lower()
            if status in ("complete", "error", "aborted"):
                return status, dict(info)
        time.sleep(max(0.5, poll_sec))


def _request_cancel_for_run(run_id: str) -> None:
    with runs_lock:
        info = runs.get(run_id) or {}
        ev = info.get("cancel_event")
        if isinstance(ev, threading.Event):
            ev.set()


def _enqueue_full_pipeline_run(
    snap_cfg: SnapshotConfig,
    disk_cfg: DiskOpConfig,
    pc_host_display: str = "",
) -> str:
    label = (pc_host_display or disk_cfg.base_url or "pc").strip() or "pc"
    run_id, log_path = _allocate_run_id_and_path(label + "-pipeline")
    log_path.parent.mkdir(parents=True, exist_ok=True)
    log_path.touch(exist_ok=True)
    cancel_ev = threading.Event()
    with runs_lock:
        runs[run_id] = {
            "status": "queued",
            "error": "",
            "log_path": str(log_path),
            "queued_at": dt.datetime.now(dt.timezone.utc).isoformat(),
            "cfg": _cfg_to_dict(snap_cfg),
            "disk_cfg": _disk_cfg_to_dict(disk_cfg),
            "pc_host": pc_host_display,
            "pc_host_key": _pc_host_key(pc_host_display or disk_cfg.base_url),
            "job_kind": "pipeline",
            "cancel_event": cancel_ev,
            "pipeline_progress": {"stage": "queued", "disk_run_id": "", "snapshot_run_id": ""},
        }

    def _pipeline_job() -> None:
        logger = logging.getLogger(f"bulk_snap.pipeline.{run_id}")
        logger.handlers.clear()
        logger.setLevel(logging.INFO)
        logger.propagate = False
        fh = logging.FileHandler(log_path, encoding="utf-8")
        fh.setFormatter(
            logging.Formatter("%(asctime)s.%(msecs)03d %(levelname)s %(message)s", "%Y-%m-%d %H:%M:%S")
        )
        logger.addHandler(fh)
        started = dt.datetime.now(dt.timezone.utc)
        try:
            with runs_lock:
                runs[run_id]["status"] = "running"
                runs[run_id]["running_started_at"] = started.isoformat()
            logger.info("Scheduled full pipeline started for %s", pc_host_display or "pc")

            disk_run_id = _enqueue_disk_run(disk_cfg, pc_host_display)
            logger.info("Disk stage launched: %s", disk_run_id)
            with runs_lock:
                runs[run_id]["pipeline_progress"]["stage"] = "disk_running"
                runs[run_id]["pipeline_progress"]["disk_run_id"] = disk_run_id
            d_status, d_info = _wait_for_run_terminal_state(disk_run_id, cancel_event=cancel_ev)
            if cancel_ev.is_set():
                _request_cancel_for_run(disk_run_id)
                raise RunCancelled("Cancelled during disk stage.")
            if d_status != "complete":
                raise RuntimeError(f"Disk stage finished with status={d_status}.")

            d_summary = d_info.get("summary") if isinstance(d_info, dict) else {}
            target_vm_uuids = tuple((d_summary or {}).get("target_vm_uuids") or ())
            snap_cfg2 = _cfg_from_dict(_cfg_to_dict(snap_cfg))
            if target_vm_uuids:
                snap_cfg2.target_vm_uuids = target_vm_uuids
                logger.info("Snapshot stage constrained to %d VM(s) from disk stage.", len(target_vm_uuids))
            else:
                logger.warning("Disk summary did not include target VM UUIDs; snapshot uses default selection.")

            if cancel_ev.is_set():
                raise RunCancelled("Cancelled by user.")
            snap_run_id = _enqueue_snapshot_run(snap_cfg2, pc_host_display)
            logger.info("Snapshot stage launched: %s", snap_run_id)
            with runs_lock:
                runs[run_id]["pipeline_progress"]["stage"] = "snapshot_running"
                runs[run_id]["pipeline_progress"]["snapshot_run_id"] = snap_run_id
            s_status, _s_info = _wait_for_run_terminal_state(snap_run_id, cancel_event=cancel_ev)
            if cancel_ev.is_set():
                _request_cancel_for_run(snap_run_id)
                raise RunCancelled("Cancelled during snapshot stage.")
            if s_status != "complete":
                raise RuntimeError(f"Snapshot stage finished with status={s_status}.")

            finished = dt.datetime.now(dt.timezone.utc)
            with runs_lock:
                runs[run_id]["status"] = "complete"
                runs[run_id]["finished_at"] = finished.isoformat()
                runs[run_id]["pipeline_progress"]["stage"] = "complete"
                runs[run_id]["summary"] = {
                    "disk_run_id": disk_run_id,
                    "snapshot_run_id": snap_run_id,
                    "disk_job_url": f"/job/{disk_run_id}",
                    "snapshot_job_url": f"/job/{snap_run_id}",
                }
            logger.info("Scheduled full pipeline completed.")
        except RunCancelled as e:
            finished = dt.datetime.now(dt.timezone.utc)
            with runs_lock:
                runs[run_id]["status"] = "aborted"
                runs[run_id]["error"] = str(e)
                runs[run_id]["finished_at"] = finished.isoformat()
                runs[run_id]["pipeline_progress"]["stage"] = "aborted"
            logger.info("Scheduled full pipeline aborted: %s", e)
        except Exception as e:
            finished = dt.datetime.now(dt.timezone.utc)
            with runs_lock:
                runs[run_id]["status"] = "error"
                runs[run_id]["error"] = str(e)
                runs[run_id]["finished_at"] = finished.isoformat()
                runs[run_id]["pipeline_progress"]["stage"] = "error"
            logger.exception("Scheduled full pipeline failed.")
        finally:
            for h in list(logger.handlers):
                try:
                    h.flush()
                    h.close()
                except Exception:
                    pass
                logger.removeHandler(h)
            with runs_lock:
                runs[run_id].pop("thread", None)
                runs[run_id].pop("cancel_event", None)

    t = threading.Thread(target=_pipeline_job, daemon=True, name=f"pipeline-{run_id[:10]}")
    with runs_lock:
        runs[run_id]["thread"] = t
    t.start()
    return run_id


def _get_run_info(run_id: str):
    """In-memory run row, or minimal row if log file still on disk (after restart)."""
    with runs_lock:
        mem = runs.get(run_id)
        if mem:
            out = dict(mem)
        else:
            out = None
    if out is not None:
        with _disk_progress_hot_lock:
            hot = _disk_progress_hot.get(run_id)
        if hot is not None:
            out["disk_progress"] = hot
        with _snapshot_progress_hot_lock:
            shot = _snapshot_progress_hot.get(run_id)
        if shot is not None:
            out["snapshot_progress"] = shot
        with _power_progress_hot_lock:
            power = _power_progress_hot.get(run_id)
        if power is not None:
            out["power_progress"] = power
        return out
    # Check SC jobs history file for completed SC jobs (survives server restart)
    try:
        _sc_hist = globals().get("SC_JOBS_HISTORY_FILE")
        if _sc_hist and Path(_sc_hist).is_file():
            for rec in load_records(Path(_sc_hist), max_lines=500):
                if rec.get("run_id") == run_id:
                    rec = dict(rec)
                    # Lazy-load analysis_result from disk (not stored in JSONL to keep file small)
                    _summ = rec.get("summary") or {}
                    if _summ and "analysis_result" not in _summ:
                        _json_out = _summ.get("output_json") or _summ.get("json_output")
                        if not _json_out and _summ.get("output_dir"):
                            _p_cand = Path(_summ["output_dir"]) / "sc_pipeline_analysis.json"
                            if _p_cand.is_file():
                                _json_out = str(_p_cand)
                            else:
                                _json_out = str(Path(_summ["output_dir"]) / "network_receiver_analysis.json")
                        if _json_out and Path(_json_out).is_file():
                            try:
                                _summ["analysis_result"] = json.loads(
                                    Path(_json_out).read_text(encoding="utf-8")
                                )
                            except Exception:
                                pass
                    return rec
    except Exception:
        pass
    path = _run_log_path(run_id)
    if not path.is_file():
        path = _legacy_run_log_path(run_id)
    if path.is_file():
        jk = ""
        summ = None
        if run_id.startswith(("sc-pl_", "sc_pl_")):
            jk = "sc_pipeline_analyzer"
            out_dir = RUN_LOG_DIR / run_id
            json_file = out_dir / "sc_pipeline_analysis.json"
            summ = {"output_dir": str(out_dir), "output_json": str(json_file)}
            if json_file.is_file():
                try:
                    summ["analysis_result"] = json.loads(json_file.read_text(encoding="utf-8"))
                except Exception:
                    pass
        elif run_id.startswith(("sc-na_", "sc_na_")):
            jk = "sc_network_analyzer"
            out_dir = RUN_LOG_DIR / run_id
            json_file = out_dir / "network_receiver_analysis.json"
            summ = {"output_dir": str(out_dir), "output_json": str(json_file)}
            if json_file.is_file():
                try:
                    summ["analysis_result"] = json.loads(json_file.read_text(encoding="utf-8"))
                except Exception:
                    pass
        return {
            "status": "complete",
            "log_path": str(path),
            "error": "",
            "base_url": "",
            "pc_host": "",
            "pc_host_key": "",
            "queued_at": "",
            "finished_at": "",
            "job_kind": jk,
            "summary": summ,
        }
    return None


def _median_disk_vm_wall_sec(completed: list) -> float | None:
    vals: list[float] = []
    for r in completed or []:
        if not isinstance(r, dict):
            continue
        try:
            vals.append(float(r.get("seconds")))
        except (TypeError, ValueError):
            continue
    if not vals:
        return None
    s = sorted(vals)
    n = len(s)
    m = n // 2
    if n % 2:
        return float(s[m])
    return float(s[m - 1] + s[m]) / 2.0


def _summary_from_history_rec(rec: dict) -> dict:
    if str(rec.get("job_kind") or "") == "disk":
        return {
            "job_kind": "disk",
            "n_vms": int(rec.get("n_vms", 0)),
            "duration_sec": float(rec.get("duration_sec", 0)),
            "succeeded": int(rec.get("succeeded", 0)),
            "failed": int(rec.get("failed", 0)),
            "disk_op_mode": str(rec.get("disk_op_mode") or ""),
            "parallel_clusters": bool(rec.get("parallel_clusters")),
            "guest_ssh_parallel": int(rec.get("guest_ssh_parallel") or 0),
            "median_wall_sec_per_vm": rec.get("median_wall_sec_per_vm"),
        }
    if str(rec.get("job_kind") or "") == "cg_reports":
        return {
            "job_kind": "cg_reports",
            "total_tasks": int(rec.get("n_vms", 0)),
            "successful_downloads": int(rec.get("succeeded", 0)),
            "failed_downloads": int(rec.get("failed", 0)),
            "mode": str(rec.get("cg_mode") or ""),
            "total_batches": int(rec.get("total_batches", 0)),
            "rate_limit_hits": int(rec.get("rate_limit_hits", 0)),
            "duration_sec": float(rec.get("duration_sec", 0)),
            "nc_fqdn": str(rec.get("nc_fqdn") or ""),
        }
    if str(rec.get("job_kind") or "") == "cg_data_loader":
        return {
            "job_kind": "cg_data_loader",
            "iterations": int(rec.get("n_vms", 0)),
            "successful_iterations": int(rec.get("succeeded", 0)),
            "failed_iterations": int(rec.get("failed", 0)),
            "duration_sec": float(rec.get("duration_sec", 0)),
        }
    return {
        "n_vms": int(rec.get("n_vms", 0)),
        "duration_sec": float(rec.get("duration_sec", 0)),
        "succeeded": int(rec.get("succeeded", 0)),
        "failed": int(rec.get("failed", 0)),
        "other": int(rec.get("other", 0)),
        "ignored": int(rec.get("ignored", 0)),
        "recovery_point_type": str(rec.get("recovery_point_type") or ""),
        "snapshot_trigger_mode": str(rec.get("snapshot_trigger_mode") or ""),
        "batch_size": int(rec.get("batch_size", 0)),
        "rp_random_crash": int(rec.get("rp_random_crash") or 0),
        "rp_random_app": int(rec.get("rp_random_app") or 0),
    }


def _index_recent_runs(limit: int = 10) -> list[dict[str, Any]]:
    """Newest-first rows for the index status dashboard (no secrets)."""
    # Load completed snapshot/disk/pipeline/recovery-delete/etc jobs from history.
    rows = load_records(HISTORY_FILE, max_lines=400)
    
    # Load completed log collection jobs.
    log_jobs = load_records(LOG_JOBS_HISTORY_FILE, max_lines=100)
    
    # Merge with in-memory log jobs (for currently running jobs).
    with _log_jobs_lock:
        for job_id, job_info in _log_jobs.items():
            # Add to history view if not already present on disk.
            if not any(r.get("job_id") == job_id for r in log_jobs):
                log_jobs.append(job_info.copy())
    
    # Combine all jobs
    all_jobs = []
    seen_run_ids: set[str] = set()

    # Include currently active non-log jobs from in-memory runs.
    with runs_lock:
        active_runs = list(runs.items())
    for run_id, info in active_runs:
        status = str(info.get("status") or "").strip().lower()
        if status not in ("queued", "running"):
            continue
        started_at = str(
            info.get("running_started_at")
            or info.get("queued_at")
            or ""
        )
        pc_host = str(info.get("pc_host") or "")
        job_kind = str(info.get("job_kind") or "snapshot").strip() or "snapshot"
        all_jobs.append(
            {
                "run_id": str(run_id),
                "job_kind": job_kind,
                "at": started_at,
                "started_at_utc": started_at,
                "finished_at_utc": "",
                "pc_host": pc_host,
                "succeeded": None,
                "failed": None,
                "duration_sec": None,
                "status": status,
                "sort_time": started_at,
            }
        )
        seen_run_ids.add(str(run_id))
    
    # Process completed non-log jobs from run history.
    for r in rows:
        rid = str(r.get("run_id") or "")
        if rid and rid in seen_run_ids:
            continue
        jk = str(r.get("job_kind") or "").strip() or "snapshot"
        finished_at = str(r.get("at") or "")
        all_jobs.append(
            {
                "run_id": rid,
                "job_kind": jk,
                "at": finished_at,
                "started_at_utc": "",
                "finished_at_utc": finished_at,
                "pc_host": str(r.get("pc_host") or ""),
                "succeeded": r.get("succeeded"),
                "failed": r.get("failed"),
                "duration_sec": r.get("duration_sec"),
                "status": "completed",  # Historical jobs are always completed
                "sort_time": finished_at,
            }
        )
    
    # Process log collection jobs (completed + active from _log_jobs merge above).
    for job in log_jobs:
        status = job.get("status", "running")
        started_at = str(job.get("start_time") or "")
        finished_at = str(job.get("end_time") or "")
        all_jobs.append(
            {
                "run_id": job.get("job_id", ""),
                "job_kind": "logs",
                "at": started_at,
                "started_at_utc": started_at,
                "finished_at_utc": finished_at,
                "pc_host": job.get("pc_ip", ""),
                "succeeded": 1 if status == "completed" else 0,
                "failed": 1 if status == "failed" else 0,
                "duration_sec": job.get("duration_sec"),
                "status": status,
                "sort_time": started_at,
            }
        )
    
    # Sort by time (newest first) and take the most recent ones
    all_jobs.sort(key=lambda x: x.get("sort_time", ""), reverse=True)
    return all_jobs[:limit]


@app.context_processor
def _inject_active_schedules():
    out = {
        "active_schedules": _schedule_summaries(),
        "RANDOM_CRASH_OR_APP": RANDOM_CRASH_OR_APP,
    }
    # History tail only for pages that render index.html (skip on /job/… etc.)
    ep = getattr(request, "endpoint", None)
    if ep in ("index", "start"):
        out["recent_runs"] = _index_recent_runs(5)
    else:
        out["recent_runs"] = []
    return out


@app.route("/")
def index():
    return render_template("index.html", success=request.args.get("success"))


@app.route("/cancel_schedule", methods=["POST"])
def cancel_schedule():
    pc_ip = request.form.get("pc_ip") or ""
    key = _pc_host_key(pc_ip)
    abort_jobs = request.form.get("abort_in_progress") == "1"
    if key:
        schedule_job_id = ""
        with schedules_lock:
            cur = schedules.get(key) or {}
            schedule_job_id = str(cur.get("schedule_job_id") or "")
        if abort_jobs:
            with runs_lock:
                for _rid, info in list(runs.items()):
                    ik = info.get("pc_host_key") or _pc_host_key(info.get("pc_host") or "")
                    if ik != key:
                        continue
                    if info.get("status") not in ("queued", "running"):
                        continue
                    ev = info.get("cancel_event")
                    if isinstance(ev, threading.Event):
                        ev.set()
        with schedules_lock:
            schedules.pop(key, None)
        _persist_schedules()
        if schedule_job_id:
            _append_schedule_job_event(
                schedule_job_id,
                "schedule_cancelled",
                "Schedule cancelled from UI.",
            )
            with schedule_jobs_lock:
                if schedule_job_id in schedule_jobs:
                    schedule_jobs[schedule_job_id]["status"] = "cancelled"
            _persist_schedule_jobs()
    msg = (
        "Schedule removed and abort requested for in-progress job(s)."
        if abort_jobs
        else "Schedule removed."
    )
    return redirect(url_for("index", success=msg))


@app.route("/schedule_job/<schedule_job_id>")
def schedule_job_status(schedule_job_id: str):
    return render_template("schedule_job.html", schedule_job_id=schedule_job_id)


@app.route("/api/schedule_job/<schedule_job_id>")
def api_schedule_job(schedule_job_id: str):
    sid = str(schedule_job_id or "").strip()
    if not sid:
        return jsonify({"ok": False, "message": "Missing schedule job id."}), 400
    with schedule_jobs_lock:
        rec = dict(schedule_jobs.get(sid) or {})
    if not rec:
        return jsonify({"ok": False, "message": "Schedule job not found."}), 404
    with schedules_lock:
        for _key, srec in schedules.items():
            if str(srec.get("schedule_job_id") or "") == sid:
                rec["next_run_utc"] = srec.get("next_run_utc") or rec.get("next_run_utc")
                rec["remaining_runs"] = int(srec.get("remaining_runs") or rec.get("remaining_runs") or 0)
                rec["requested_runs"] = int(srec.get("requested_runs") or rec.get("requested_runs") or 0)
                rec["status"] = "active"
                break
        else:
            # No longer present in active schedules.
            if rec.get("status") == "active":
                rec["status"] = "completed"
                with schedule_jobs_lock:
                    if sid in schedule_jobs:
                        schedule_jobs[sid]["status"] = "completed"
                _persist_schedule_jobs()
    rec["ok"] = True
    return jsonify(rec)


@app.route("/start", methods=["POST"])
def start():
    pc_ip = request.form.get("pc_ip") or ""
    base_url = _pc_base_url(pc_ip)
    pc_user = (request.form.get("pc_user") or "").strip()
    pc_password = request.form.get("pc_password") or ""

    if not base_url or not pc_user:
        return render_template(
            "index.html",
            error="PC IP / hostname and username are required.",
        ), 400

    skip_subs = _parse_lines(request.form.get("skip_substrings", ""))
    skip_rx = _parse_lines(request.form.get("skip_regexes", ""))
    err = _validate_regexes(skip_rx)
    if err:
        return render_template("index.html", error=err), 400

    try:
        batch_size = int(request.form.get("batch_size") or 5)
        expiration_days = int(request.form.get("expiration_days") or 30)
        task_timeout_sec = int(request.form.get("task_timeout_sec") or 300)
        task_soft_timeout_sec = int(request.form.get("task_soft_timeout_sec") or 120)
        group_member_page = int(request.form.get("group_member_page") or 500)
    except ValueError:
        return render_template(
            "index.html",
            error="Batch size, expiration days, task timeout, task soft timeout, and group page must be integers.",
        ), 400

    try:
        poll_interval = float(request.form.get("poll_interval") or 4)
        sleep_before = float(request.form.get("sleep_before_task_poll_sec") or 0)
    except ValueError:
        return render_template(
            "index.html",
            error="Poll interval and pre-poll sleep must be numbers.",
        ), 400

    snap_mode = (request.form.get("snapshot_trigger_mode") or "series").lower()
    if snap_mode not in ("series", "parallel"):
        return render_template(
            "index.html",
            error="Snapshot trigger mode must be series or parallel.",
        ), 400

    rpt = (request.form.get("recovery_point_type") or "CRASH_CONSISTENT").strip()
    if rpt not in (
        "CRASH_CONSISTENT",
        "APPLICATION_CONSISTENT",
        RANDOM_CRASH_OR_APP,
    ):
        return render_template(
            "index.html",
            error="Invalid recovery point type.",
        ), 400

    force_snapshot = str(request.form.get("force_snapshot") or "").strip().lower() in ("1", "true", "on", "yes")
    snapshot_run_limit = _disk_run_limit_from_payload(request.form)

    cfg = SnapshotConfig(
        base_url=base_url.rstrip("/"),
        pc_user=pc_user,
        pc_password=pc_password,
        batch_size=max(1, batch_size),
        snapshot_trigger_mode=snap_mode,
        recovery_point_type=rpt,
        expiration_days=max(1, expiration_days),
        poll_interval=max(0.5, poll_interval),
        task_timeout_sec=max(60, task_timeout_sec),
        task_soft_timeout_sec=max(1, task_soft_timeout_sec),
        group_member_page=max(1, group_member_page),
        sleep_before_task_poll_sec=max(0.0, sleep_before),
        force_snapshot=force_snapshot,
        snapshot_run_limit=snapshot_run_limit,
        skip_substrings=skip_subs,
        skip_regex_patterns=skip_rx,
    )
    target_vm_uuids = tuple(
        u.strip() for u in request.form.getlist("target_vm_uuids") if str(u).strip()
    )
    # Force snapshot must not be constrained by mirrored disk-preview UUID list.
    if force_snapshot:
        if target_vm_uuids:
            APP_LOGGER.info(
                "Force snapshot enabled; ignoring %d target_vm_uuids from form mirror.",
                len(target_vm_uuids),
            )
    elif target_vm_uuids:
        cfg.target_vm_uuids = target_vm_uuids

    if request.form.get("schedule_enabled") == "1":
        host_key = _pc_host_key(pc_ip)
        if not host_key:
            return (
                render_template(
                    "index.html",
                    error="Prism Central address is required for a schedule.",
                ),
                400,
            )
        utc = dt.timezone.utc
        now = dt.datetime.now(utc)
        stale_schedule_removed = False
        existing_schedule_conflict = False
        with schedules_lock:
            existing = schedules.get(host_key)
            if existing:
                kind = str(existing.get("kind") or "").strip().lower()
                next_run_raw = str(existing.get("next_run_utc") or "").strip()
                next_run_dt = None
                if next_run_raw:
                    try:
                        next_run_dt = dt.datetime.fromisoformat(next_run_raw.replace("Z", "+00:00"))
                        if next_run_dt.tzinfo is None:
                            next_run_dt = next_run_dt.replace(tzinfo=utc)
                        else:
                            next_run_dt = next_run_dt.astimezone(utc)
                    except (TypeError, ValueError):
                        next_run_dt = None
                # Auto-clean stale schedules so users don't get blocked by old records.
                if kind == "one_time" and (
                    (next_run_dt is not None and next_run_dt <= now) or next_run_dt is None
                ):
                    schedules.pop(host_key, None)
                    stale_schedule_removed = True
                elif kind == "recurring" and not next_run_raw:
                    schedules.pop(host_key, None)
                    stale_schedule_removed = True
            existing_schedule_conflict = host_key in schedules
        if stale_schedule_removed:
            _persist_schedules()
        active_runs = _in_progress_runs_for_pc(host_key)
        active_run_conflict = bool(active_runs)
        # Keep behavior: existing schedule records alone do not block; active run does.
        if active_run_conflict:
            run_hint = ""
            if active_runs:
                first = active_runs[0]
                run_hint = f" Active run: {first.get('run_id', '')}."
            return (
                render_template(
                    "index.html",
                    error=(
                        "An active run is already in progress for this Prism Central host."
                        + run_hint
                        + " Wait for it to finish or abort it from the job page, then save schedule."
                    ),
                    error_schedule_conflict=True,
                ),
                400,
            )
        sk_raw = str(request.form.get("schedule_kind") or "").strip()
        schedule_job_type = str(request.form.get("schedule_job_type") or "snapshot").strip().lower()
        if schedule_job_type not in ("snapshot", "disk", "full_pipeline"):
            schedule_job_type = "snapshot"
        sk_norm = sk_raw.lower().replace("-", "_").replace(" ", "_")
        one_time_raw = str(request.form.get("schedule_one_time_utc") or "").strip()
        recurring_raw = str(request.form.get("recurring_interval_minutes") or "").strip()
        cron_raw = str(request.form.get("schedule_cron_expr") or "").strip()
        if sk_norm in ("", "one_time", "onetime", "one_time_(utc)"):
            sk = "one_time"
        elif sk_norm in ("for_loop", "forloop", "loop"):
            sk = "for_loop"
        elif sk_norm in ("recurring", "repeat", "interval"):
            sk = "recurring"
        else:
            # Graceful fallback: infer from fields instead of rejecting the request.
            # Prefer recurring if one-time value is missing/stale.
            has_one_time = bool(one_time_raw)
            has_recurring = bool(recurring_raw or cron_raw)
            one_time_in_future = False
            if has_one_time:
                try:
                    _ot = dt.datetime.fromisoformat(one_time_raw.replace("Z", "+00:00"))
                    if _ot.tzinfo is None:
                        _ot = _ot.replace(tzinfo=utc)
                    else:
                        _ot = _ot.astimezone(utc)
                    one_time_in_future = _ot > now
                except (TypeError, ValueError):
                    one_time_in_future = False
            if has_recurring and not one_time_in_future:
                sk = "recurring"
            elif one_time_in_future:
                sk = "one_time"
            else:
                sk = "recurring"
        if sk not in ("one_time", "recurring", "for_loop"):
            return (
                render_template("index.html", error="Schedule type must be one-time, for-loop, or recurring."),
                400,
            )
        if sk == "one_time":
            utc_raw = (request.form.get("schedule_one_time_utc") or "").strip()
            if not utc_raw:
                return (
                    render_template(
                        "index.html",
                        error=(
                            "Choose a one-time run time, or turn off scheduling "
                            "to start immediately."
                        ),
                    ),
                    400,
                )
            try:
                run_at = dt.datetime.fromisoformat(utc_raw.replace("Z", "+00:00"))
                if run_at.tzinfo is None:
                    run_at = run_at.replace(tzinfo=utc)
                else:
                    run_at = run_at.astimezone(utc)
            except (TypeError, ValueError):
                return (
                    render_template("index.html", error="Invalid one-time schedule timestamp."),
                    400,
                )
            if run_at <= now:
                return (
                    render_template(
                        "index.html",
                        error="One-time schedule must be in the future.",
                    ),
                    400,
                )
            next_run = run_at
            interval_minutes = None
        elif sk == "recurring":
            cron_expr = str(request.form.get("schedule_cron_expr") or "").strip()
            parsed_from_cron = _interval_from_cron_expr(cron_expr)
            if parsed_from_cron is not None:
                interval_minutes = parsed_from_cron
            else:
                try:
                    interval_minutes = int(request.form.get("recurring_interval_minutes") or 60)
                except ValueError:
                    interval_minutes = 60
            interval_minutes = max(1, min(interval_minutes, 7 * 24 * 60))
            next_run = now + dt.timedelta(minutes=interval_minutes)
            requested_runs = None
            remaining_runs = None
        else:  # for_loop
            try:
                loop_count = int(request.form.get("schedule_loop_count") or 1)
            except ValueError:
                loop_count = 1
            loop_count = max(1, min(loop_count, 1000))
            try:
                interval_minutes = int(request.form.get("recurring_interval_minutes") or 60)
            except ValueError:
                interval_minutes = 60
            interval_minutes = max(1, min(interval_minutes, 7 * 24 * 60))
            next_run = now
            requested_runs = loop_count
            remaining_runs = loop_count

        disk_cfg_dict: dict | None = None
        if schedule_job_type in ("disk", "full_pipeline"):
            try:
                mode = str(request.form.get("disk_op_mode") or "update").strip().lower()
                if mode not in _DISK_OP_MODES:
                    mode = "update"
                guest_ssh_password = str(request.form.get("guest_ssh_password") or "")
                if not guest_ssh_password.strip():
                    return (
                        render_template(
                            "index.html",
                            error="guest_ssh_password is required for scheduled disk/full-pipeline jobs.",
                        ),
                        400,
                    )
                group_member_page = int(request.form.get("group_member_page") or 500)
                guest_ssh_port = int(request.form.get("guest_ssh_port") or 22)
                guest_ssh_connect_timeout = float(request.form.get("guest_ssh_connect_timeout") or 30)
                guest_ssh_command_timeout = float(request.form.get("guest_ssh_command_timeout") or 7200)
                create_count_mib = int(request.form.get("create_count_mib") or 1024)
                churn_count_mib = int(request.form.get("churn_count_mib") or 500)
                guest_dd_bs = normalize_guest_dd_bs(str(request.form.get("guest_dd_bs") or ""))
            except (TypeError, ValueError) as e:
                return render_template("index.html", error=f"Invalid disk schedule config: {e}"), 400

            dclus = _disk_cluster_fields_from_payload(request.form)
            dclus, pe_err = _merge_disk_cluster_with_resolved_pe(dclus, pc_ip)
            if pe_err:
                return render_template("index.html", error=pe_err), 400
            dcfg = DiskOpConfig(
                base_url=base_url,
                pc_user=pc_user,
                pc_password=pc_password,
                mode=mode,
                group_member_page=max(1, min(group_member_page, 2000)),
                skip_substrings=skip_subs,
                skip_regex_patterns=skip_rx,
                random_seed=None,
                guest_ssh_user=str(request.form.get("guest_ssh_user") or "root").strip() or "root",
                guest_ssh_password=guest_ssh_password,
                guest_ssh_port=max(1, min(guest_ssh_port, 65535)),
                guest_ssh_connect_timeout=max(5.0, guest_ssh_connect_timeout),
                guest_ssh_command_timeout=max(60.0, guest_ssh_command_timeout),
                guest_target_file=str(request.form.get("guest_target_file") or "").strip() or "/root/dummy_snapshot_data_1.img",
                guest_delete_glob=str(request.form.get("guest_delete_glob") or "").strip() or "/root/dummy_snapshot_data_*.img",
                guest_dd_bs=guest_dd_bs,
                create_count_mib=max(1, create_count_mib),
                churn_count_mib=max(1, churn_count_mib),
                disk_run_limit=_disk_run_limit_from_payload(request.form),
                guest_min_memory_mib=_parse_guest_min_memory_mib(request.form),
                guest_ssh_parallel=_guest_ssh_parallel_from_payload(request.form),
                **dclus,
            )
            disk_cfg_dict = _disk_cfg_to_dict(dcfg)

        rec = {
            "schedule_job_id": f"schedule_{int(time.time())}_{uuid.uuid4().hex[:6]}",
            "schedule_id": str(uuid.uuid4()),
            "kind": sk,
            "job_type": schedule_job_type,
            "pc_ip": pc_ip.strip(),
            "next_run_utc": next_run.isoformat(),
            "recurring_interval_minutes": interval_minutes,
            "cfg": _cfg_to_dict(cfg),
        }
        if disk_cfg_dict is not None:
            rec["disk_cfg"] = disk_cfg_dict
        if sk == "recurring":
            rec["schedule_cron_expr"] = cron_raw
        if sk == "for_loop":
            rec["requested_runs"] = int(requested_runs or 0)
            rec["remaining_runs"] = int(remaining_runs or 0)
        schedule_job_id = str(rec.get("schedule_job_id") or "")
        with schedule_jobs_lock:
            schedule_jobs[schedule_job_id] = {
                "schedule_job_id": schedule_job_id,
                "pc_ip": pc_ip.strip(),
                "kind": sk,
                "job_type": schedule_job_type,
                "status": "active",
                "created_at": dt.datetime.now(dt.timezone.utc).isoformat(),
                "next_run_utc": rec.get("next_run_utc"),
                "requested_runs": int(rec.get("requested_runs") or 0),
                "remaining_runs": int(rec.get("remaining_runs") or 0),
                "schedule_cron_expr": str(rec.get("schedule_cron_expr") or ""),
                "recent_jobs": [],
                "events": [
                    {
                        "ts": dt.datetime.now(dt.timezone.utc).isoformat(),
                        "type": "schedule_saved",
                        "message": f"Schedule saved for {pc_ip.strip()} as {sk} ({schedule_job_type}).",
                    }
                ],
            }
        _persist_schedule_jobs()
        with schedules_lock:
            schedules[host_key] = rec
        _persist_schedules()
        return render_template(
            "index.html",
            success=(
                "Schedule saved. Snapshots will run automatically at the chosen time "
                "(check the list below)."
            ),
            success_schedule_job_url=f"/schedule_job/{schedule_job_id}",
        )

    run_id = _enqueue_snapshot_run(cfg, pc_ip.strip())
    return redirect(url_for("job_status", run_id=run_id))


@app.route("/api/start_snapshot_run", methods=["POST"])
def api_start_snapshot_run():
    """
    Start an immediate snapshot run from JSON (same parameters as the snapshot portion of the main form).
    Used by the unified pipeline button. Schedules are not supported here — use POST /start with the form.
    """
    p = request.get_json(silent=True) or {}
    pc_ip = str(p.get("pc_ip") or "").strip()
    base_url = _pc_base_url(pc_ip)
    pc_user = str(p.get("pc_user") or "").strip()
    pc_password = str(p.get("pc_password") or "")
    if not base_url or not pc_user:
        return jsonify({"ok": False, "message": "pc_ip and pc_user are required."}), 400

    skip_subs = _parse_lines(str(p.get("skip_substrings") or ""))
    skip_rx = _parse_lines(str(p.get("skip_regexes") or ""))
    err = _validate_regexes(skip_rx)
    if err:
        return jsonify({"ok": False, "message": err}), 400

    try:
        batch_size = int(p.get("batch_size") or 5)
        expiration_days = int(p.get("expiration_days") or 30)
        task_timeout_sec = int(p.get("task_timeout_sec") or 300)
        task_soft_timeout_sec = int(p.get("task_soft_timeout_sec") or 120)
        group_member_page = int(p.get("group_member_page") or 500)
    except (TypeError, ValueError):
        return jsonify({"ok": False, "message": "batch_size, expiration_days, task_timeout_sec, task_soft_timeout_sec, group_member_page must be integers."}), 400

    try:
        poll_interval = float(p.get("poll_interval") or 4)
        sleep_before = float(p.get("sleep_before_task_poll_sec") or 0)
    except (TypeError, ValueError):
        return jsonify({"ok": False, "message": "poll_interval and sleep_before_task_poll_sec must be numbers."}), 400

    snap_mode = str(p.get("snapshot_trigger_mode") or "series").lower()
    if snap_mode not in ("series", "parallel"):
        return jsonify({"ok": False, "message": "snapshot_trigger_mode must be series or parallel."}), 400

    rpt = str(p.get("recovery_point_type") or "CRASH_CONSISTENT").strip()
    if rpt not in ("CRASH_CONSISTENT", "APPLICATION_CONSISTENT", RANDOM_CRASH_OR_APP):
        return jsonify({"ok": False, "message": "Invalid recovery_point_type."}), 400

    force_snapshot = bool(p.get("force_snapshot"))
    snapshot_run_limit = _disk_run_limit_from_payload(p)

    cfg = SnapshotConfig(
        base_url=base_url.rstrip("/"),
        pc_user=pc_user,
        pc_password=pc_password,
        batch_size=max(1, batch_size),
        snapshot_trigger_mode=snap_mode,
        recovery_point_type=rpt,
        expiration_days=max(1, expiration_days),
        poll_interval=max(0.5, poll_interval),
        task_timeout_sec=max(60, task_timeout_sec),
        task_soft_timeout_sec=max(1, task_soft_timeout_sec),
        group_member_page=max(1, group_member_page),
        sleep_before_task_poll_sec=max(0.0, sleep_before),
        force_snapshot=force_snapshot,
        snapshot_run_limit=snapshot_run_limit,
        skip_substrings=skip_subs,
        skip_regex_patterns=skip_rx,
    )
    run_id = _enqueue_snapshot_run(cfg, pc_ip.strip())
    return jsonify({"ok": True, "run_id": run_id, "job_url": url_for("job_status", run_id=run_id)})


_JOB_API_LOG_MAX_COMPLETE = 500_000
_JOB_API_LOG_MAX_RUNNING = 180_000
_JOB_API_LOG_MAX_RUNNING_DISK = 96_000


def _read_log_text_for_job_api(
    path: Path,
    *,
    status: str,
    job_kind: str = "",
    disk_log_for_console: bool = False,
) -> tuple[str, bool]:
    """
    Body of ``log`` for ``/api/job``. While status is *running*, return only a tail so polls
    stay small (less I/O) and overlap less on the console when ``threaded=True``.
    """
    if job_kind == "disk" and not disk_log_for_console:
        # Disk jobs surface per-VM lines via ``disk_progress.vm_activity`` only; full log is download.
        return "", False
    if job_kind == "power":
        # Power jobs surface per-VM lines via ``power_progress.vm_activity`` only; full log is download.
        return "", False
    running = status == "running"
    if running and job_kind == "disk":
        max_bytes = _JOB_API_LOG_MAX_RUNNING_DISK
    elif running:
        max_bytes = _JOB_API_LOG_MAX_RUNNING
    else:
        max_bytes = _JOB_API_LOG_MAX_COMPLETE
    parts = _list_run_log_parts(path)
    if not parts and path.is_file():
        parts = [path]
    if not parts:
        return "", False
    try:
        # Read newest parts first until max_bytes.
        chunks: list[bytes] = []
        total = 0
        for part in reversed(parts):
            try:
                size = part.stat().st_size
            except OSError:
                continue
            with open(part, "rb") as f:
                if total + size <= max_bytes:
                    raw = f.read()
                else:
                    need = max(0, max_bytes - total)
                    f.seek(max(0, size - need))
                    raw = f.read()
            chunks.append(raw)
            total += len(raw)
            if total >= max_bytes:
                break
        raw = b"".join(reversed(chunks))
        text = raw.decode("utf-8", errors="replace")
        truncated = total >= max_bytes
        if (truncated or len(parts) > 1) and raw:
            nl = text.find("\n")
            if nl != -1:
                text = text[nl + 1 :]
            part_note = f" ({len(parts)} log parts)" if len(parts) > 1 else ""
            if truncated:
                prefix = (
                    f"...[live tail while running{part_note} — use Download for the full log]\n"
                    if running
                    else f"...[truncated{part_note}]\n"
                )
                text = prefix + text
            elif len(parts) > 1 and not running:
                text = f"[combined {len(parts)} log parts]\n" + text
        return text, truncated
    except OSError:
        return "(could not read log file)", False


def _elapsed_running_seconds(info: dict) -> int | None:
    if info.get("status") != "running":
        return None
    rs = info.get("running_started_at")
    if not rs:
        return None
    try:
        t0 = dt.datetime.fromisoformat(str(rs).replace("Z", "+00:00"))
        if t0.tzinfo is None:
            t0 = t0.replace(tzinfo=dt.timezone.utc)
        return max(0, int((dt.datetime.now(dt.timezone.utc) - t0).total_seconds()))
    except (TypeError, ValueError):
        return None


def _fmt_bytes_short(n: int | float | None) -> str:
    if n is None:
        return "—"
    try:
        n = float(n)
    except (TypeError, ValueError):
        return "—"
    if n < 1024:
        return f"{int(n)} B"
    for unit, div in (("KiB", 1024), ("MiB", 1024**2), ("GiB", 1024**3)):
        if n < div * 1024 or unit == "GiB":
            return f"{n / div:.1f} {unit}"
    return f"{n:.0f} B"


def _read_proc_rss_bytes(pid: int) -> int | None:
    try:
        with open(f"/proc/{pid}/status", encoding="utf-8") as fh:
            for line in fh:
                if line.startswith("VmRSS:"):
                    return int(line.split()[1]) * 1024
    except (OSError, ValueError, IndexError):
        return None
    return None


def _read_proc_cpu_jiffies(pid: int) -> int | None:
    """Return utime+stime jiffies for *pid* from /proc/<pid>/stat."""
    try:
        with open(f"/proc/{pid}/stat", encoding="utf-8") as fh:
            raw = fh.read()
        # comm may contain spaces/parens — split after last ')'
        rparen = raw.rfind(")")
        if rparen < 0:
            return None
        fields = raw[rparen + 2 :].split()
        # fields[11]=utime, fields[12]=stime (0-based after comm)
        return int(fields[11]) + int(fields[12])
    except (OSError, ValueError, IndexError):
        return None


def _child_pids(pid: int) -> list[int]:
    kids: list[int] = []
    try:
        for name in os.listdir(f"/proc/{pid}/task"):
            try:
                with open(f"/proc/{pid}/task/{name}/children", encoding="utf-8") as fh:
                    kids.extend(int(x) for x in fh.read().split() if x.isdigit())
            except (OSError, ValueError):
                continue
    except OSError:
        pass
    return kids


def _host_mem_available_bytes() -> int | None:
    try:
        with open("/proc/meminfo", encoding="utf-8") as fh:
            for line in fh:
                if line.startswith("MemAvailable:"):
                    return int(line.split()[1]) * 1024
    except (OSError, ValueError, IndexError):
        return None
    return None


def _job_process_resources(run_id: str, info: dict) -> dict:
    """Live RSS/CPU for the job subprocess (and direct children).

    CPU%% is computed from /proc jiffies between polls; sample state is stored
    on the in-memory run row.
    """
    out: dict[str, Any] = {
        "pid": None,
        "rss_bytes": None,
        "rss_human": None,
        "cpu_pct": None,
        "host_mem_available_bytes": _host_mem_available_bytes(),
        "host_mem_available_human": None,
    }
    avail = out["host_mem_available_bytes"]
    if avail is not None:
        out["host_mem_available_human"] = _fmt_bytes_short(avail)

    if info.get("status") != "running":
        # Prefer last sample recorded while running
        last = info.get("process_resources") if isinstance(info.get("process_resources"), dict) else None
        if last:
            out.update({k: last.get(k) for k in ("pid", "rss_bytes", "rss_human", "cpu_pct") if k in last})
        return out

    proc = info.get("process")
    if proc is None or not hasattr(proc, "pid"):
        return out
    try:
        if proc.poll() is not None:
            return out
        pid = int(proc.pid)
    except (TypeError, ValueError, OSError):
        return out

    pids = [pid] + _child_pids(pid)
    rss_total = 0
    cpu_jiffies = 0
    have_cpu = False
    for p in pids:
        r = _read_proc_rss_bytes(p)
        if r is not None:
            rss_total += r
        c = _read_proc_cpu_jiffies(p)
        if c is not None:
            cpu_jiffies += c
            have_cpu = True

    out["pid"] = pid
    out["rss_bytes"] = rss_total if rss_total > 0 else None
    out["rss_human"] = _fmt_bytes_short(out["rss_bytes"])

    now = time.monotonic()
    cpu_pct: float | None = None
    with runs_lock:
        row = runs.get(run_id)
        prev = None
        if isinstance(row, dict):
            prev = row.get("_cpu_sample")
        if have_cpu and isinstance(prev, dict) and prev.get("jiffies") is not None:
            try:
                dt_sec = now - float(prev["t"])
                dj = cpu_jiffies - int(prev["jiffies"])
                if dt_sec > 0.05 and dj >= 0:
                    try:
                        clk = int(os.sysconf("SC_CLK_TCK")) or 100
                    except (ValueError, OSError, AttributeError, TypeError):
                        clk = 100
                    cpu_pct = round((dj / clk) / dt_sec * 100.0, 1)
            except (TypeError, ValueError, ZeroDivisionError):
                cpu_pct = None
        if isinstance(row, dict) and have_cpu:
            row["_cpu_sample"] = {"t": now, "jiffies": cpu_jiffies}
            # Keep a public snapshot for finished-state display
            snap = {
                "pid": pid,
                "rss_bytes": out["rss_bytes"],
                "rss_human": out["rss_human"],
                "cpu_pct": cpu_pct,
                "host_mem_available_bytes": out["host_mem_available_bytes"],
                "host_mem_available_human": out["host_mem_available_human"],
                "sampled_at": dt.datetime.now(dt.timezone.utc).isoformat(),
            }
            row["process_resources"] = snap

    out["cpu_pct"] = cpu_pct
    return out


@app.route("/job/<run_id>")
def job_status(run_id: str):
    info = _get_run_info(run_id)
    if not info:
        # Try normalizing: if underscores were used instead of hyphens in the
        # SC job prefix (e.g. sc_na_ → sc-na_), redirect to the canonical form.
        canonical = run_id.replace("sc_na_", "sc-na_", 1).replace("sc_sec_", "sc-sec_", 1).replace("sc_pl_", "sc-pl_", 1)
        if canonical != run_id:
            info = _get_run_info(canonical)
            if info:
                return redirect(url_for("job_status", run_id=canonical), code=301)
        abort(404)
    job_details = info.get("job_details")
    if not isinstance(job_details, dict):
        job_details = {}
    summary = info.get("summary")
    if not isinstance(summary, dict):
        summary = {}
    requested_pc_ip = str(
        info.get("pc_host")
        or job_details.get("pc_ip")
        or summary.get("pc_ip")
        or ""
    ).strip()
    if not requested_pc_ip:
        requested_pc_ip = urlparse(str(info.get("base_url") or "")).hostname or ""
    return render_template(
        "job.html",
        run_id=run_id,
        info=info,
        requested_pc_ip=requested_pc_ip,
        api_url=url_for("api_job", run_id=run_id),
        cancel_api_url=url_for("api_job_cancel", run_id=run_id),
    )


@app.route("/api/job/<run_id>")
def api_job(run_id: str):
    info = _get_run_info(run_id)
    if not info:
        return jsonify({"error": "not found"}), 404
    st = info.get("status", "")
    path = Path(info["log_path"])
    jk = str(info.get("job_kind") or "")
    console_q = request.args.get("console") == "1"
    disk_log_for_console = bool(console_q and jk == "disk")
    text, log_truncated = _read_log_text_for_job_api(
        path,
        status=st,
        job_kind=jk,
        disk_log_for_console=disk_log_for_console,
    )

    skipped_vms_summary = {}
    if jk == "ipfix" and st in {"complete", "error", "aborted"}:
        full_log_text = path.read_text(encoding="utf-8", errors="replace") if path.is_file() else ""
        skipped_vms_summary = _parse_skipped_vms_from_log(full_log_text)

    summ = info.get("summary")
    if jk == "cg_data_loader" and isinstance(summ, dict):
        step_durations = summ.get("step_durations_sec")
        iter_durations = summ.get("iteration_run_durations_sec")
        if (not step_durations or not iter_durations):
            src_text = text if (text and st in {"complete", "error", "aborted"}) else ""
            if not src_text and path.is_file():
                try:
                    src_text = path.read_text(encoding="utf-8", errors="replace")
                except OSError:
                    src_text = ""
            derived = _derive_cg_data_loader_timing_summary_from_log_text(src_text) if src_text else {}
            if derived.get("step_durations_sec"):
                merged = dict(summ)
                for k, v in derived.items():
                    if k in (
                        "step_durations_sec",
                        "iteration_run_durations_sec",
                        "iteration_run_timings",
                        "iteration_trigger_sec",
                        "status_text",
                        "iterations",
                        "current_iteration",
                        "successful_iterations",
                        "failed_iterations",
                    ):
                        if v not in (None, "", {}):
                            merged[k] = v
                summ = merged
                with runs_lock:
                    row = runs.get(run_id)
                    if isinstance(row, dict):
                        row["summary"] = merged
                if not _has_cg_data_loader_timing_record(run_id):
                    append_record(
                        CG_DATA_LOADER_TIMINGS_FILE,
                        {
                            "run_id": run_id,
                            "pc_host": info.get("pc_host"),
                            "at": info.get("finished_at") or dt.datetime.now(dt.timezone.utc).isoformat(),
                            "duration_sec": float((info.get("timing") or {}).get("duration_sec") or 0.0),
                            "step_durations_sec": merged.get("step_durations_sec") or {},
                            "iteration_run_durations_sec": merged.get("iteration_run_durations_sec") or {},
                            "iteration_run_timings": merged.get("iteration_run_timings") or [],
                            "iterations": int(merged.get("iterations") or 0),
                            "successful_iterations": int(merged.get("successful_iterations") or 0),
                            "failed_iterations": int(merged.get("failed_iterations") or 0),
                        },
                    )
    disk_mode = str(info.get("disk_op_mode") or "")
    if not disk_mode and isinstance(summ, dict):
        disk_mode = str(summ.get("disk_op_mode") or "")
    process_resources = _job_process_resources(run_id, info)
    return jsonify(
        {
            "run_id": run_id,
            "status": st,
            "error": info.get("error", ""),
            "log": text,
            "log_truncated": log_truncated,
            "elapsed_running_sec": _elapsed_running_seconds(info),
            "queued_at": info.get("queued_at", ""),
            "running_started_at": info.get("running_started_at") or "",
            "finished_at": info.get("finished_at") or "",
            "job_kind": jk,
            "disk_op_mode": disk_mode,
            "log_path": str(info.get("log_path") or ""),
            "job_details": info.get("job_details"),
            "summary": summ,
            "skipped_vms_summary": skipped_vms_summary,
            "disk_progress": info.get("disk_progress"),
            "snapshot_progress": info.get("snapshot_progress"),
            "power_progress": info.get("power_progress"),
            "pipeline_progress": info.get("pipeline_progress"),
            "ipfix_live_stats": info.get("ipfix_live_stats") if jk in ("ipfix", "ipfix_multi") else None,
            "process_resources": process_resources,
            "warning": info.get("warning") or "",
            "sc_pipeline_logs_url": url_for("api_sc_pipeline_parsed_logs", run_id=run_id) if jk == "sc_pipeline_analyzer" else None,
            "cg_live_logs": [
                {
                    "path": str(p),
                    "download_url": url_for("download_cg_live_log", run_id=run_id, file_idx=i),
                }
                for i, p in enumerate(_extract_cg_live_log_paths(summ), start=1)
            ],
        }
    )


@app.route("/download/cg_live/<run_id>/<int:file_idx>")
def download_cg_live_log(run_id: str, file_idx: int):
    info = _get_run_info(run_id)
    if not info:
        abort(404)
    paths = _extract_cg_live_log_paths(info.get("summary"))
    if file_idx < 1 or file_idx > len(paths):
        abort(404)
    p = paths[file_idx - 1]
    return send_file(str(p), as_attachment=True, download_name=p.name)


@app.route("/api/job/<run_id>/cancel", methods=["POST"])
def api_job_cancel(run_id: str):
    with runs_lock:
        info = runs.get(run_id)
        if not info:
            return jsonify({"ok": False, "message": "Run not found (only active session jobs can be cancelled)."}), 404
        ev = info.get("cancel_event")
        if not isinstance(ev, threading.Event):
            ev = _recovery_delete_cancel_events.get(run_id)
        if isinstance(ev, threading.Event):
            ev.set()
        else:
            st = str(info.get("status") or "").lower()
            if st in ("complete", "error", "aborted"):
                return jsonify({"ok": False, "message": f"Run already finished ({st})."}), 400
            return jsonify({"ok": False, "message": "This run cannot be cancelled."}), 400
    return jsonify({"ok": True, "message": "Cancel requested."})


@app.route("/download/<run_id>")
def download(run_id: str):
    info = _get_run_info(run_id)
    if not info:
        abort(404)
    path = Path(info["log_path"])
    parts = _list_run_log_parts(path)
    if not parts and path.is_file():
        parts = [path]
    if not parts:
        abort(404)
    if len(parts) == 1:
        return send_file(
            parts[0],
            as_attachment=True,
            download_name=f"bulk_snapshots_{run_id}.log",
            mimetype="text/plain",
        )
    # Multi-part rotated logs → zip of file_1.log, file_2.log, …
    import io
    import zipfile

    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        for part in parts:
            zf.write(part, arcname=part.name)
    buf.seek(0)
    return send_file(
        buf,
        as_attachment=True,
        download_name=f"bulk_snapshots_{run_id}_logs.zip",
        mimetype="application/zip",
    )


@app.route("/api/runs_for_pc")
def api_runs_for_pc():
    """Completed runs from JSONL + live session rows for this Prism Central host."""
    pc_ip = (request.args.get("pc_ip") or "").strip()
    key = _pc_host_key(pc_ip)
    if not key:
        return jsonify({"ok": False, "message": "pc_ip is required"}), 400

    by_id: dict[str, dict] = {}
    with runs_lock:
        snapshot = [(rid, dict(info)) for rid, info in runs.items()]

    for rid, info in snapshot:
        ik = info.get("pc_host_key") or _pc_host_key(info.get("pc_host") or "")
        if ik != key:
            continue
        queued = info.get("queued_at") or ""
        sort_at = info.get("finished_at") or queued
        by_id[rid] = {
            "run_id": rid,
            "source": "session",
            "status": info.get("status", ""),
            "at_utc": queued,
            "finished_at_utc": info.get("finished_at") or "",
            "job_url": url_for("job_status", run_id=rid),
            "summary": info.get("summary"),
            "error": info.get("error") or "",
            "sort_at": sort_at,
        }

    for rec in load_records(HISTORY_FILE, max_lines=8000):
        rid = rec.get("run_id")
        if not rid:
            continue
        rec_key = rec.get("pc_host_key") or _pc_host_key(rec.get("pc_host") or "")
        if rec_key != key:
            continue
        if rid in by_id:
            continue
        at = rec.get("at") or ""
        by_id[str(rid)] = {
            "run_id": str(rid),
            "source": "history",
            "status": "complete",
            "at_utc": at,
            "finished_at_utc": at,
            "job_url": url_for("job_status", run_id=str(rid)),
            "summary": _summary_from_history_rec(rec),
            "error": "",
            "sort_at": at,
        }

    rows = sorted(by_id.values(), key=lambda r: r.get("sort_at") or "", reverse=True)
    for r in rows:
        r.pop("sort_at", None)
    return jsonify(
        {
            "ok": True,
            "pc_ip": pc_ip,
            "pc_host_key": key,
            "runs": rows[:200],
        }
    )


def _fmt_duration(sec: float) -> str:
    if sec < 90:
        return f"{sec:.0f} s"
    m = sec / 60.0
    if m < 120:
        return f"{m:.1f} min"
    return f"{m / 60.0:.1f} h"


def _history_rpt(r: dict) -> str:
    return str(r.get("recovery_point_type") or "CRASH_CONSISTENT")


def _rates_from_records(subset: list) -> list[float]:
    rates: list[float] = []
    for r in subset:
        n = int(r.get("n_vms", 0))
        d = float(r.get("duration_sec", 0))
        if n > 0 and d > 0:
            rates.append(d / n)
    return rates


@app.route("/api/estimate")
def api_estimate():
    mode = (request.args.get("snapshot_trigger_mode") or "series").lower()
    if mode not in ("series", "parallel"):
        mode = "series"
    try:
        batch_size = int(request.args.get("batch_size") or 5)
    except ValueError:
        batch_size = 5
    rpt = (request.args.get("recovery_point_type") or "CRASH_CONSISTENT").strip()
    if rpt not in (
        "CRASH_CONSISTENT",
        "APPLICATION_CONSISTENT",
        "RANDOM_CRASH_OR_APP",
    ):
        rpt = "CRASH_CONSISTENT"

    records = [
        r
        for r in load_records(HISTORY_FILE, max_lines=2000)
        if str(r.get("job_kind") or "") != "disk"
    ]
    if not records:
        return jsonify(
            {
                "ok": False,
                "message": "No completed runs on this server yet. After a successful run, median time per VM is shown here.",
            }
        )

    # Prefer tighter config match first: (trigger, batch, recovery type) down to all runs.
    tiers: list[tuple[str, list]] = [
        (
            "exact_triple",
            [
                r
                for r in records
                if r.get("snapshot_trigger_mode") == mode
                and int(r.get("batch_size", -1)) == batch_size
                and _history_rpt(r) == rpt
            ],
        ),
        (
            "trigger_and_batch",
            [
                r
                for r in records
                if r.get("snapshot_trigger_mode") == mode
                and int(r.get("batch_size", -1)) == batch_size
            ],
        ),
        (
            "trigger_and_recovery_type",
            [
                r
                for r in records
                if r.get("snapshot_trigger_mode") == mode and _history_rpt(r) == rpt
            ],
        ),
        (
            "batch_and_recovery_type",
            [
                r
                for r in records
                if int(r.get("batch_size", -1)) == batch_size and _history_rpt(r) == rpt
            ],
        ),
        (
            "trigger_only",
            [r for r in records if r.get("snapshot_trigger_mode") == mode],
        ),
        (
            "recovery_type_only",
            [r for r in records if _history_rpt(r) == rpt],
        ),
        ("all_runs", list(records)),
    ]

    match_kind = "all_runs"
    rates: list[float] = []
    for label, subset in tiers:
        rates_try = _rates_from_records(subset)
        if rates_try:
            match_kind = label
            rates = rates_try
            break

    if not rates:
        return jsonify(
            {
                "ok": False,
                "message": "No usable samples (need runs where n_vms is greater than 0).",
            }
        )

    med_rate = statistics.median(rates)
    mean_rate = statistics.mean(rates)
    return jsonify(
        {
            "ok": True,
            "sample_count": len(rates),
            "match": match_kind,
            "per_vm_seconds_median": round(med_rate, 2),
            "per_vm_seconds_mean": round(mean_rate, 2),
            "per_vm_human": _fmt_duration(med_rate),
            "examples": {
                "10_vms": _fmt_duration(med_rate * 10),
                "50_vms": _fmt_duration(med_rate * 50),
                "100_vms": _fmt_duration(med_rate * 100),
            },
        }
    )


@app.route("/api/pc_reachable", methods=["POST"])
def api_pc_reachable():
    """Quick HTTPS probe to Prism Central for inline connection validation in the UI."""
    payload = request.get_json(silent=True) or {}
    pc_ip = str(payload.get("pc_ip") or "").strip()
    pc_user = str(payload.get("pc_user") or "").strip()
    pc_password = str(payload.get("pc_password") or "")
    base = _pc_base_url(pc_ip)
    if not base:
        return jsonify(
            {"ok": True, "reachable": False, "message": "Enter a Prism Central address."}
        )
    urls = (
        f"{base}/api/nutanix/v3/cluster",
        f"{base}/PrismGateway/services/rest/v1/cluster",
    )
    last_detail = ""
    for url in urls:
        try:
            kw: dict[str, Any] = {"verify": False, "timeout": 8}
            if pc_user:
                kw["auth"] = (pc_user, pc_password)
            r = requests.get(url, **kw)
            if r.status_code < 500:
                return jsonify(
                    {
                        "ok": True,
                        "reachable": True,
                        "http_status": r.status_code,
                    }
                )
            last_detail = f"HTTP {r.status_code}"
        except requests.exceptions.RequestException as e:
            last_detail = str(e)[:220]
            continue
    return jsonify(
        {
            "ok": True,
            "reachable": False,
            "message": last_detail or "No response from Prism Central.",
        }
    )


@app.route("/api/vm_inventory_table", methods=["POST"])
def api_vm_inventory_table():
    """
    Paginated, searchable VM rows from cached inventory.
    Now uses PC IP as cache key - inventory_cache_id is optional.
    """
    payload = request.get_json(silent=True) or {}
    pc_ip = str(payload.get("pc_ip") or "").strip()
    cache_id = str(payload.get("inventory_cache_id") or "").strip()  # Optional, kept for backward compat
    q = str(payload.get("q") or "").strip().lower()
    sort_column = str(payload.get("sort_column") or "").strip()
    sort_direction = str(payload.get("sort_direction") or "").strip()
    try:
        page = int(payload.get("page") or 1)
    except (TypeError, ValueError):
        page = 1
    try:
        page_size = int(payload.get("page_size") or 25)
    except (TypeError, ValueError):
        page_size = 25
    page = max(1, page)
    page_size = max(5, min(100, page_size))

    if not pc_ip:
        return jsonify({"ok": False, "message": "pc_ip is required."}), 400

    # Fetch from cache using PC IP as key (inventory_cache_id is ignored)
    pc_host_key = _pc_host_key(pc_ip)
    rows, _dups, err = _inventory_cache_get(cache_id, pc_host_key)
    
    if not rows:
        return jsonify({"ok": False, "message": "No inventory data cached for this PC. Click 'Fetch Latest VMs Info' to load data."}), 400
    
    # Apply PE cluster filters if provided
    skip_clusters_raw = str(payload.get("skip_clusters") or "").strip()
    if skip_clusters_raw:
        skip_clusters = [c.strip() for c in skip_clusters_raw.split(",") if c.strip()]
        if skip_clusters:
            original_count = len(rows)
            rows = [r for r in rows if str(r.get("cluster_name") or "") not in skip_clusters]
            filtered_count = len(rows)
            app.logger.info(f"Applied cluster filter: {original_count} -> {filtered_count} rows (skipped clusters: {skip_clusters})")
    
    if not rows:
        return jsonify({"ok": False, "message": "No VMs match the selected cluster filters."}), 400

    cluster_names_pe = sorted(
        {str(r.get("cluster_name") or "—") for r in rows},
        key=lambda x: (str(x) == "—", str(x)),
    )
    line_pe, pe_disc_err = _resolve_pe_cvm_ips_multiline_for_pc(pc_ip, "")
    pe_map: dict[str, str] = {}
    if not pe_disc_err and (line_pe or "").strip():
        pe_map = _build_cluster_pe_ip_map(cluster_names_pe, line_pe)

    def row_to_table(r: dict) -> dict:
        ips = r.get("ips") or []
        cn = str(r.get("cluster_name") or "—")
        return {
            "name": r.get("name") or "—",
            "power_state": r.get("power_state") or "unknown",
            "cluster_name": cn,
            "pe_cvm_ip": pe_map.get(cn) or "",
            "ip": ips[0] if ips else "",
            "num_vcpus": r.get("num_vcpus"),
            "memory_mib": r.get("memory_mib"),
            "uuid": str(r.get("uuid") or ""),
        }

    out_rows = [row_to_table(r) for r in rows]

    if q:

        def _match(row: dict) -> bool:
            parts = [
                str(row.get("name") or ""),
                str(row.get("cluster_name") or ""),
                str(row.get("ip") or ""),
                str(row.get("power_state") or ""),
                str(row.get("pe_cvm_ip") or ""),
            ]
            return q in " ".join(parts).lower()

        out_rows = [r for r in out_rows if _match(r)]

    # Apply sorting
    if sort_column and sort_direction in ('asc', 'desc'):
        def get_sort_key(row):
            val = row.get(sort_column)
            
            # Handle None/empty values
            if val is None:
                return ('', 0) if sort_column in ('num_vcpus', 'memory_mib') else ''
            
            # Numeric columns
            if sort_column in ('num_vcpus', 'memory_mib'):
                try:
                    return ('', int(val))
                except (TypeError, ValueError):
                    return ('', 0)
            
            # IP address columns
            if sort_column in ('ip', 'pe_cvm_ip'):
                ip_str = str(val).strip()
                if not ip_str or ip_str == '—':
                    return (0, 0, 0, 0)
                parts = ip_str.split('.')
                if len(parts) == 4:
                    try:
                        return tuple(int(p) for p in parts)
                    except (TypeError, ValueError):
                        return (0, 0, 0, 0)
                return (0, 0, 0, 0)
            
            # String columns (name, power_state, cluster_name)
            return str(val).lower()
        
        out_rows.sort(key=get_sort_key, reverse=(sort_direction == 'desc'))
    else:
        # Default sort by name
        out_rows.sort(key=lambda r: str(r.get("name") or "").lower())
    
    total = len(out_rows)
    total_pages = max(1, (total + page_size - 1) // page_size)
    page = min(page, total_pages)
    start = (page - 1) * page_size
    slice_rows = out_rows[start : start + page_size]

    return jsonify(
        {
            "ok": True,
            "rows": slice_rows,
            "total": total,
            "page": page,
            "page_size": page_size,
            "total_pages": total_pages,
            "pe_cvm_ip_discovery_error": pe_disc_err,
        }
    )


@app.route("/api/vm_inventory", methods=["POST"])
def api_vm_inventory():
    """List non-CVM mh_vm VMs from Prism Central groups API and return aggregate stats."""
    if request.is_json:
        payload = request.get_json(silent=True) or {}
        pc_ip = str(payload.get("pc_ip") or "").strip()
        pc_user = str(payload.get("pc_user") or "").strip()
        pc_password = str(payload.get("pc_password") or "")
        try:
            group_member_page = int(payload.get("group_member_page") or 500)
        except (TypeError, ValueError):
            group_member_page = 500
        skip_subs = _parse_lines(str(payload.get("skip_substrings") or ""))
        skip_rx = _parse_lines(str(payload.get("skip_regexes") or ""))
        guest_src = payload
    else:
        pc_ip = str(request.form.get("pc_ip") or "").strip()
        pc_user = str(request.form.get("pc_user") or "").strip()
        pc_password = str(request.form.get("pc_password") or "")
        try:
            group_member_page = int(request.form.get("group_member_page") or 500)
        except (TypeError, ValueError):
            group_member_page = 500
        skip_subs = _parse_lines(str(request.form.get("skip_substrings") or ""))
        skip_rx = _parse_lines(str(request.form.get("skip_regexes") or ""))
        guest_src = dict(request.form)

    base_url = _pc_base_url(pc_ip).rstrip("/")
    if not base_url or not pc_user:
        return jsonify({"ok": False, "message": "pc_ip and pc_user are required."}), 400

    rx_err = _validate_regexes(skip_rx)
    if rx_err:
        return jsonify({"ok": False, "message": rx_err}), 400

    group_member_page = max(1, min(group_member_page, 2000))
    guest_mm = _parse_guest_min_memory_mib(guest_src)
    
    # Read fetch-time filter options
    fetch_skip_no_ip = bool(payload.get("fetch_skip_no_ip")) if request.is_json else False
    fetch_skip_powered_off = bool(payload.get("fetch_skip_powered_off")) if request.is_json else False
    fetch_skip_low_ram = bool(payload.get("fetch_skip_low_ram")) if request.is_json else False
    fetch_ram_threshold = int(payload.get("fetch_ram_threshold") or 250) if request.is_json else 250
    fetch_skip_clusters_str = str(payload.get("fetch_skip_clusters") or "") if request.is_json else ""
    fetch_skip_clusters = [c.strip() for c in fetch_skip_clusters_str.split(",") if c.strip()]

    sess = requests.Session()
    sess.auth = (pc_user, pc_password)
    sess.headers["Content-Type"] = "application/json"

    try:
        rows, dups = fetch_vm_inventory_rows(sess, base_url, page_size=group_member_page)
        
        # Apply fetch-time filters to reduce returned dataset
        original_count = len(rows)
        filtered_counts = {"no_ip": 0, "powered_off": 0, "low_ram": 0, "clusters": 0}
        
        if fetch_skip_no_ip or fetch_skip_powered_off or fetch_skip_low_ram or fetch_skip_clusters:
            filtered_rows = []
            for row in rows:
                # Check cluster filter
                if fetch_skip_clusters:
                    cluster_name = str(row.get("cluster_name") or "")
                    if cluster_name in fetch_skip_clusters:
                        filtered_counts["clusters"] += 1
                        continue
                
                # Check IP filter
                if fetch_skip_no_ip and not row.get("ips"):
                    filtered_counts["no_ip"] += 1
                    continue
                
                # Check power state filter
                if fetch_skip_powered_off:
                    power = str(row.get("power_state") or "").upper()
                    if power in ("OFF", "UNKNOWN", ""):
                        filtered_counts["powered_off"] += 1
                        continue
                
                # Check RAM filter
                if fetch_skip_low_ram:
                    mem_mib = row.get("memory_mib")
                    if mem_mib is None or int(mem_mib) <= fetch_ram_threshold:
                        filtered_counts["low_ram"] += 1
                        continue
                
                filtered_rows.append(row)
            
            rows = filtered_rows
        
        summary = summarize_inventory_rows(rows)
        summary["fetch_filtered"] = {
            "enabled": fetch_skip_no_ip or fetch_skip_powered_off or fetch_skip_low_ram or bool(fetch_skip_clusters),
            "original_count": original_count,
            "filtered_count": len(rows),
            "skipped_no_ip": filtered_counts["no_ip"],
            "skipped_powered_off": filtered_counts["powered_off"],
            "skipped_low_ram": filtered_counts["low_ram"],
            "skipped_clusters": filtered_counts["clusters"],
            "skipped_cluster_names": fetch_skip_clusters if fetch_skip_clusters else [],
        }
        cluster_names_pe = sorted(
            (r.get("cluster") for r in summary.get("by_cluster") or []),
            key=lambda x: (str(x) == "—", str(x)),
        )
        line_pe, pe_disc_err = _resolve_pe_cvm_ips_multiline_for_pc(pc_ip, "")
        pe_map: dict[str, str] = {}
        if not pe_disc_err and (line_pe or "").strip():
            pe_map = _build_cluster_pe_ip_map(cluster_names_pe, line_pe)
        for row in summary.get("by_cluster") or []:
            if isinstance(row, dict):
                cn = str(row.get("cluster") or "")
                row["pe_cvm_ip"] = pe_map.get(cn) or ""
        summary["pe_cvm_ips_ordered"] = [
            ln.strip() for ln in (line_pe or "").splitlines() if ln.strip()
        ]
        if pe_disc_err:
            summary["pe_cvm_ip_discovery_error"] = pe_disc_err
        summary["ok"] = True
        summary["duplicate_rows_skipped"] = dups
        summary["base_url"] = base_url
        snap_cfg = SnapshotConfig(
            base_url=base_url.rstrip("/"),
            pc_user=pc_user,
            pc_password=pc_password,
            group_member_page=group_member_page,
            skip_substrings=tuple(skip_subs),
            skip_regex_patterns=tuple(skip_rx),
        )
        snap_cfg.compile_regexes()
        _wl, gd = build_guest_disk_worklist(rows, snap_cfg, min_memory_mib=guest_mm)
        summary["guest_disk_eligible"] = len(_wl)
        summary["guest_disk_skipped_name"] = gd["ignored_name"]
        summary["guest_disk_skipped_no_ip"] = gd["skipped_no_ip"]
        summary["guest_disk_skipped_power_off"] = gd["skipped_power_off"]
        summary["guest_disk_skipped_below_min_memory"] = gd["skipped_below_min_memory"]
        summary["guest_disk_min_memory_mib"] = guest_mm
        summary["inventory_cache_id"] = _inventory_cache_store(
            rows,
            _pc_host_key(pc_ip),
            duplicate_rows_skipped=dups,
        )
        return jsonify(summary)
    except requests.HTTPError as e:
        detail = str(e)
        if e.response is not None:
            detail = f"HTTP {e.response.status_code}: {(e.response.text or '')[:800]}"
        return jsonify({"ok": False, "message": detail})
    except requests.RequestException as e:
        return jsonify({"ok": False, "message": str(e)})


@app.route("/api/disk_targets_preview", methods=["POST"])
def api_disk_targets_preview():
    """
    Count VMs eligible for guest disk ops (name rules, IP in PC inventory, powered on).
    With ``inventory_cache_id`` from index VM inventory, reuses cached rows (no second Prism groups fetch).
    ``disk_run_limit`` may be an integer or percent (e.g. ``50%``); legacy ``disk_max_vms`` is still accepted.
    """
    payload = request.get_json(silent=True) or {}
    pc_ip = str(payload.get("pc_ip") or "").strip()
    pc_user = str(payload.get("pc_user") or "").strip()
    pc_password = str(payload.get("pc_password") or "")

    base_url = _pc_base_url(pc_ip).rstrip("/")
    if not base_url or not pc_user:
        return jsonify({"ok": False, "message": "pc_ip and pc_user are required."}), 400

    skip_subs = _parse_lines(str(payload.get("skip_substrings") or ""))
    skip_rx = _parse_lines(str(payload.get("skip_regexes") or ""))
    err = _validate_regexes(skip_rx)
    if err:
        return jsonify({"ok": False, "message": err}), 400

    try:
        group_member_page = int(payload.get("group_member_page") or 500)
    except (TypeError, ValueError):
        return jsonify({"ok": False, "message": "group_member_page must be an integer."}), 400

    group_member_page = max(1, min(group_member_page, 2000))
    disk_run_limit = _disk_run_limit_from_payload(payload)
    guest_mm = _parse_guest_min_memory_mib(payload)
    guest_ssh_parallel = _guest_ssh_parallel_from_payload(payload)
    dclus = _disk_cluster_fields_from_payload(payload)
    dclus, pe_err = _merge_disk_cluster_with_resolved_pe(dclus, pc_ip)
    if pe_err:
        return jsonify({"ok": False, "message": pe_err}), 400
    cache_id = str(payload.get("inventory_cache_id") or "").strip()
    rows: list | None = None
    dup_rows = 0
    from_cache = False
    if cache_id:
        rows, dup_rows, cache_err = _inventory_cache_get(cache_id, _pc_host_key(pc_ip))
        if cache_err:
            return jsonify({"ok": False, "message": cache_err}), 400
        from_cache = True
        
        # Apply PE cluster filters if provided (same as vm_inventory_table)
        skip_clusters_raw = str(payload.get("skip_clusters") or "").strip()
        if skip_clusters_raw and rows:
            skip_clusters = [c.strip() for c in skip_clusters_raw.split(",") if c.strip()]
            if skip_clusters:
                original_count = len(rows)
                rows = [r for r in rows if str(r.get("cluster_name") or "") not in skip_clusters]
                filtered_count = len(rows)
                app.logger.info(f"Disk preview: Applied cluster filter: {original_count} -> {filtered_count} rows (skipped clusters: {skip_clusters})")

    preview_cfg = DiskOpConfig(
        base_url=base_url,
        pc_user=pc_user,
        pc_password=pc_password,
        mode="update",
        group_member_page=group_member_page,
        skip_substrings=skip_subs,
        skip_regex_patterns=skip_rx,
        guest_ssh_password="",  # Preview doesn't need SSH access to guest VMs
        disk_run_limit=disk_run_limit,
        guest_min_memory_mib=guest_mm,
        guest_ssh_parallel=guest_ssh_parallel,
        **dclus,
    )

    try:
        out = preview_guest_disk_targets(
            preview_cfg,
            rows=rows,
            duplicate_inventory_rows=dup_rows,
            from_cache=from_cache,
        )
    except requests.HTTPError as e:
        detail = str(e)
        if e.response is not None:
            detail = f"HTTP {e.response.status_code}: {(e.response.text or '')[:800]}"
        return jsonify({"ok": False, "message": detail})
    except requests.RequestException as e:
        return jsonify({"ok": False, "message": str(e)})
    except Exception as e:
        return jsonify({"ok": False, "message": str(e)})
    if not out.get("ok"):
        return jsonify(out), 400
    return jsonify(out)


@app.route("/api/start_disk_ops", methods=["POST"])
def api_start_disk_ops():
    """
    Queue a background job that SSHs into each listed guest (first PC-reported IP) and runs:

    - **create** — ``openssl … < /dev/zero | dd`` to the target (``bs`` and ``count`` from the UI; default ``bs=1M``). Optional: ``BULK_SNAP_GUEST_DISK_SPLIT_STAGES=1`` for temp-file + second ``dd`` (2× disk, finer timings).
    - **add** — same pipeline with ``oflag=append conv=notrunc`` (or split-stages if env set)
    - **update** — same pipeline with ``conv=notrunc`` (or split-stages if env set)
    - **delete** — ``rm -f`` on ``guest_delete_glob``
    - **random_mix** — random choice of the four per VM

    Prism creds are only used for inventory; guests need ``guest_ssh_password`` (``sshpass``).
    """
    payload = request.get_json(silent=True) or {}
    pc_ip = str(payload.get("pc_ip") or "").strip()
    pc_user = str(payload.get("pc_user") or "").strip()
    pc_password = str(payload.get("pc_password") or "")
    mode = str(payload.get("disk_op_mode") or "update").strip().lower()

    if mode not in _DISK_OP_MODES:
        return jsonify(
            {
                "ok": False,
                "message": "disk_op_mode must be one of: "
                + ", ".join(sorted(_DISK_OP_MODES)),
            }
        ), 400

    base_url = _pc_base_url(pc_ip).rstrip("/")
    if not base_url or not pc_user:
        return jsonify({"ok": False, "message": "pc_ip and pc_user are required."}), 400

    guest_ssh_user = str(payload.get("guest_ssh_user") or "root").strip() or "root"
    guest_ssh_password = str(payload.get("guest_ssh_password") or "")
    if not guest_ssh_password.strip():
        return jsonify(
            {"ok": False, "message": "guest_ssh_password is required (sshpass to each VM)."}
        ), 400

    skip_subs = _parse_lines(str(payload.get("skip_substrings") or ""))
    skip_rx = _parse_lines(str(payload.get("skip_regexes") or ""))
    err = _validate_regexes(skip_rx)
    if err:
        return jsonify({"ok": False, "message": err}), 400

    try:
        group_member_page = int(payload.get("group_member_page") or 500)
        guest_ssh_port = int(payload.get("guest_ssh_port") or 22)
        guest_ssh_connect_timeout = float(payload.get("guest_ssh_connect_timeout") or 30)
        guest_ssh_command_timeout = float(payload.get("guest_ssh_command_timeout") or 7200)
        create_count_mib = int(payload.get("create_count_mib") or 1024)
        churn_count_mib = int(payload.get("churn_count_mib") or 500)
    except (TypeError, ValueError):
        return jsonify({"ok": False, "message": "Numeric guest/VM parameters invalid."}), 400

    try:
        guest_dd_bs = normalize_guest_dd_bs(str(payload.get("guest_dd_bs") or ""))
    except ValueError as e:
        return jsonify({"ok": False, "message": str(e)}), 400

    disk_run_limit = _disk_run_limit_from_payload(payload)
    guest_mm = _parse_guest_min_memory_mib(payload)
    guest_ssh_parallel = _guest_ssh_parallel_from_payload(payload)
    dclus = _disk_cluster_fields_from_payload(payload)
    dclus, pe_err = _merge_disk_cluster_with_resolved_pe(dclus, pc_ip)
    if pe_err:
        return jsonify({"ok": False, "message": pe_err}), 400
    cache_id = str(payload.get("inventory_cache_id") or "").strip()
    inventory_rows: list | None = None
    dup_rows = 0
    inventory_from_cache = False
    if cache_id:
        inventory_rows, dup_rows, cache_err = _inventory_cache_get(cache_id, _pc_host_key(pc_ip))
        if cache_err:
            return jsonify({"ok": False, "message": cache_err}), 400
        inventory_from_cache = True

    guest_target_file = str(payload.get("guest_target_file") or "").strip() or "/root/dummy_snapshot_data_1.img"
    guest_delete_glob = str(payload.get("guest_delete_glob") or "").strip() or "/root/dummy_snapshot_data_*.img"

    seed_raw = payload.get("random_seed")
    random_seed: int | None
    if seed_raw is None or seed_raw == "":
        random_seed = None
    else:
        try:
            random_seed = int(seed_raw)
        except (TypeError, ValueError):
            return jsonify({"ok": False, "message": "random_seed must be an integer or empty."}), 400

    dcfg = DiskOpConfig(
        base_url=base_url,
        pc_user=pc_user,
        pc_password=pc_password,
        mode=mode,
        group_member_page=max(1, min(group_member_page, 2000)),
        skip_substrings=skip_subs,
        skip_regex_patterns=skip_rx,
        random_seed=random_seed,
        guest_ssh_user=guest_ssh_user,
        guest_ssh_password=guest_ssh_password,
        guest_ssh_port=max(1, min(guest_ssh_port, 65535)),
        guest_ssh_connect_timeout=max(5.0, guest_ssh_connect_timeout),
        guest_ssh_command_timeout=max(60.0, guest_ssh_command_timeout),
        guest_target_file=guest_target_file,
        guest_delete_glob=guest_delete_glob,
        guest_dd_bs=guest_dd_bs,
        create_count_mib=max(1, create_count_mib),
        churn_count_mib=max(1, churn_count_mib),
        disk_run_limit=disk_run_limit,
        guest_min_memory_mib=guest_mm,
        guest_ssh_parallel=guest_ssh_parallel,
        **dclus,
    )

    pc_key = _pc_host_key(pc_ip)
    active_disk = _active_disk_job_for_pc_key(pc_key)
    if active_disk:
        return (
            jsonify(
                {
                    "ok": False,
                    "message": (
                        "A disk job is already "
                        + active_disk["status"]
                        + " for this Prism Central (run "
                        + active_disk["run_id"]
                        + "). Open that job or wait for it to finish before starting another."
                    ),
                    "blocked_by_run_id": active_disk["run_id"],
                    "job_url": active_disk["job_url"],
                }
            ),
            409,
        )

    run_id = _enqueue_disk_run(
        dcfg,
        pc_ip,
        inventory_rows=inventory_rows,
        duplicate_inventory_rows=dup_rows,
        inventory_from_cache=inventory_from_cache,
    )
    return jsonify(
        {
            "ok": True,
            "run_id": run_id,
            "job_url": url_for("job_status", run_id=run_id),
        }
    )


@app.route("/api/active_disk_job", methods=["POST"])
def api_active_disk_job():
    """Return whether a disk job is queued or running for the given Prism Central host (in-memory session)."""
    payload = request.get_json(silent=True) or {}
    pc_ip = str(payload.get("pc_ip") or "").strip()
    if not pc_ip:
        return jsonify({"ok": False, "message": "pc_ip is required."}), 400
    row = _active_disk_job_for_pc_key(_pc_host_key(pc_ip))
    if not row:
        return jsonify({"ok": True, "busy": False})
    return jsonify(
        {
            "ok": True,
            "busy": True,
            "run_id": row["run_id"],
            "status": row["status"],
            "job_url": row["job_url"],
        }
    )


@app.route("/api/curator_pe_ips", methods=["POST"])
def api_curator_pe_ips():
    """
    SSH to Prism Central CVM, run ``ncli multicluster get-cluster-state``, return Controller VM IPs.
    Accepts JSON or form: ``pc_ip`` only. Uses ``CURATOR_PC_SSH_*`` (Prism Central CVM).
    """
    if request.is_json:
        payload = request.get_json(silent=True) or {}
        pc_ip = str(payload.get("pc_ip") or "").strip()
    else:
        pc_ip = str(request.form.get("pc_ip") or "").strip()

    if not pc_ip:
        return jsonify({"ok": False, "message": "Prism Central host/IP (pc_ip) is required."}), 400

    raw, err = _ncli_multicluster_state_via_ssh(
        pc_ip,
        CURATOR_PC_SSH_USER,
        CURATOR_PC_SSH_PASSWORD,
        port=CURATOR_PC_SSH_PORT,
    )
    if err:
        return jsonify({"ok": False, "message": err})

    ips = _extract_controller_vm_ips_from_ncli_output(raw or "")
    if not ips:
        return jsonify(
            {
                "ok": False,
                "message": "SSH and ncli succeeded but no Controller VM IP lines were found. "
                "Check multicluster registration on Prism Central.",
                "raw_preview": (raw or "")[:1200],
            }
        )

    return jsonify(
        {
            "ok": True,
            "ips": ips,
            "count": len(ips),
        }
    )


def _update_pe_progress(pe_ip: str, status: str, step: str = "") -> None:
    """Update progress for a specific PE."""
    with curator_run_lock:
        if pe_ip not in curator_run_state["pe_progress"]:
            curator_run_state["pe_progress"][pe_ip] = {
                "status": status,
                "step": step,
                "started_at": dt.datetime.now(dt.timezone.utc).isoformat(),
                "finished_at": "",
                "last_update": dt.datetime.now(dt.timezone.utc).isoformat(),
            }
        else:
            curator_run_state["pe_progress"][pe_ip]["status"] = status
            curator_run_state["pe_progress"][pe_ip]["step"] = step
            curator_run_state["pe_progress"][pe_ip]["last_update"] = dt.datetime.now(dt.timezone.utc).isoformat()
            if status in ("complete", "error"):
                curator_run_state["pe_progress"][pe_ip]["finished_at"] = dt.datetime.now(dt.timezone.utc).isoformat()


def _execute_curator_on_single_pe(pe: str, pe_idx: int, total_pes: int) -> tuple[list[dict], str | None]:
    """
    Execute curator commands on a single PE.
    Returns (results_list, error_message).
    """
    CURATOR_LOG.info("=== Starting PE %d/%d: %s ===", pe_idx + 1, total_pes, pe)
    _update_pe_progress(pe, "running", "Connecting via SSH...")
    
    results: list[dict] = []
    cmd_names = ["get_scans", "get_bg_task_queue_info", "start_curator_task"]
    for cmd, cmd_name in zip([
        _CURATOR_REMOTE_CLI_GET_SCANS,
        _CURATOR_REMOTE_CLI_GET_BG_TASK_QUEUE_INFO,
        _CURATOR_REMOTE_CLI_START_CURATOR_TASK,
    ], cmd_names):
        _update_pe_progress(pe, "running", f"Running {cmd_name}...")
        CURATOR_LOG.info("Running command on %s: %s", pe, cmd_name)
        ec, out, err = _sshpass_ssh_run_remote(
            pe,
            CURATOR_PE_SSH_USER,
            CURATOR_PE_SSH_PASSWORD,
            cmd,
            port=CURATOR_PE_SSH_PORT,
            connect_timeout=20.0,
            command_timeout=180.0,
        )
        if ec == -1 and "not found" in (err or ""):
            _update_pe_progress(pe, "error", "SSH/sshpass not found")
            return results, (
                "This server needs OpenSSH and sshpass in PATH to run curator_cli on PEs."
            )
        results.append(
            {
                "pe": pe,
                "command": cmd_name,
                "ok": ec == 0,
                "exit_code": ec,
                "stdout": (out or "")[:12000],
                "stderr": (err or "")[:6000],
            }
        )
        CURATOR_LOG.info("Result on %s (%s): exit_code=%d", pe, cmd_name, ec)
    sleep_sec = max(0, CURATOR_POST_START_SLEEP_SEC)
    if sleep_sec:
        _update_pe_progress(pe, "waiting", f"Waiting {sleep_sec}s for curator task to start...")
        CURATOR_LOG.info("Waiting %s seconds for curator task to start on %s", sleep_sec, pe)
        time.sleep(sleep_sec)
    
    _update_pe_progress(pe, "polling", "Polling background task queue...")
    i = 0
    while i < CURATOR_BG_QUEUE_MAX_POLLS:
        _update_pe_progress(pe, "polling", f"Poll {i+1}/{CURATOR_BG_QUEUE_MAX_POLLS}...")
        ec, out, err = _sshpass_ssh_run_remote(
            pe,
            CURATOR_PE_SSH_USER,
            CURATOR_PE_SSH_PASSWORD,
            _CURATOR_REMOTE_CLI_GET_BG_TASK_QUEUE_INFO,
            port=CURATOR_PE_SSH_PORT,
            connect_timeout=20.0,
            command_timeout=180.0,
        )
        if ec != 0:
            CURATOR_LOG.info(
                "curator_cli get_bg_task_queue_info: exit %s on %s, aborting poll loop.",
                ec,
                pe,
            )
            break
        if not (out or "").strip():
            CURATOR_LOG.info(
                "curator_cli get_bg_task_queue_info: empty stdout on %s, aborting poll loop.",
                pe,
            )
            break
        if _curator_cli_bg_queue_has_task_rows(out):
            CURATOR_LOG.info(
                "curator_cli get_bg_task_queue_info: queue has tasks on %s, stopping poll loop.",
                pe,
            )
            break
        if _curator_cli_bg_queue_output_empty(out) and i >= CURATOR_BG_QUEUE_EMPTY_ABORT_MIN_POLLS:
            CURATOR_LOG.info(
                "curator_cli get_bg_task_queue_info: still no task rows on %s after %s poll(s), aborting.",
                pe,
                i + 1,
            )
            break
        time.sleep(CURATOR_BG_QUEUE_POLL_INTERVAL_SEC)
        i += 1
    
    # Mark this PE as complete
    _update_pe_progress(pe, "complete", "Finished")
    with curator_run_lock:
        curator_run_state["completed_pes"] += 1
    CURATOR_LOG.info("=== Completed PE: %s ===", pe)
    
    return results, None


def _execute_curator_run_on_pes(pe_ips: list[str]) -> tuple[list[dict], str | None]:
    """
    Execute curator commands on all PEs in PARALLEL using ThreadPoolExecutor.
    Returns ``(results, error_message)`` where ``error_message`` is set if sshpass/ssh is missing.
    """
    from concurrent.futures import ThreadPoolExecutor, as_completed
    
    CURATOR_LOG.info("Starting PARALLEL curator execution on %d PEs", len(pe_ips))
    
    all_results: list[dict] = []
    error_msg: str | None = None
    
    # Initialize PE progress for all PEs
    for pe in pe_ips:
        _update_pe_progress(pe, "pending", "Waiting to start...")
    
    # Run PEs in parallel with max 4 concurrent workers
    max_workers = min(len(pe_ips), 4)
    with ThreadPoolExecutor(max_workers=max_workers, thread_name_prefix="curator-pe") as executor:
        # Submit all PE jobs
        future_to_pe = {
            executor.submit(_execute_curator_on_single_pe, pe, idx, len(pe_ips)): pe
            for idx, pe in enumerate(pe_ips)
        }
        
        # Collect results as they complete
        for future in as_completed(future_to_pe):
            pe = future_to_pe[future]
            try:
                pe_results, pe_error = future.result()
                all_results.extend(pe_results)
                if pe_error and not error_msg:
                    error_msg = pe_error
                    # If sshpass/ssh is missing, mark all pending PEs as error
                    for other_pe in pe_ips:
                        with curator_run_lock:
                            if curator_run_state["pe_progress"].get(other_pe, {}).get("status") == "pending":
                                _update_pe_progress(other_pe, "error", "Cancelled due to SSH error")
            except Exception as e:
                CURATOR_LOG.exception("Exception processing PE %s", pe)
                _update_pe_progress(pe, "error", f"Exception: {str(e)}")
                all_results.append({
                    "pe": pe,
                    "ok": False,
                    "error": str(e)
                })
    
    CURATOR_LOG.info("PARALLEL curator execution complete - processed %d PEs", len(pe_ips))
    return all_results, error_msg


def _curator_run_background(pe_ips: list[str]) -> None:
    try:
        results, err = _execute_curator_run_on_pes(pe_ips)
        finished_at = dt.datetime.now(dt.timezone.utc).isoformat()
        with curator_run_lock:
            curator_run_state["finished_at"] = finished_at
            if err:
                curator_run_state["status"] = "error"
                curator_run_state["message"] = err
                curator_run_state["results"] = results
                curator_run_state["top_level_ok"] = False
            else:
                curator_run_state["status"] = "complete"
                curator_run_state["message"] = ""
                curator_run_state["results"] = results
                curator_run_state["top_level_ok"] = bool(results) and all(
                    r.get("ok") for r in results
                )
    except Exception as e:
        logging.getLogger("bulk_snap.curator").exception("Curator background run failed")
        with curator_run_lock:
            curator_run_state["status"] = "error"
            curator_run_state["message"] = str(e)
            curator_run_state["finished_at"] = dt.datetime.now(dt.timezone.utc).isoformat()
            curator_run_state["top_level_ok"] = False


@app.route("/api/curator_run_status", methods=["GET"])
def api_curator_run_status():
    """Snapshot of the last / in-progress curator run (for async mode)."""
    with curator_run_lock:
        return jsonify(dict(curator_run_state))


@app.route("/api/curator_run_scans", methods=["POST"])
def api_curator_run_scans():
    """
    On each PE CVM in ``pe_ips``, SSH as ``nutanix`` and run curator_cli steps.

    **Non-blocking:** returns immediately with ``{\"async\": true}``. Poll ``GET /api/curator_run_status``
    until ``status`` is ``complete`` or ``error`` (then use ``results`` / ``message``). Long waits
    (``CURATOR_POST_START_SLEEP_SEC``, SSH) run only in a background thread.

    **Blocking (legacy):** pass ``\"sync\": true`` in JSON or ``?sync=true`` — response includes full
    ``results`` after all work finishes.

    JSON is parsed with ``force=True`` so a body works even if ``Content-Type`` is not set.

    Uses ``CURATOR_PE_SSH_*`` on each PE (not PC credentials).
    """
    payload = request.get_json(force=True, silent=True)
    if not isinstance(payload, dict):
        payload = {}
    pe_ips = payload.get("pe_ips")
    if not isinstance(pe_ips, list) or not [x for x in pe_ips if str(x).strip()]:
        pe_ips = list(request.form.getlist("pe_ips"))

    want_sync = str(payload.get("sync") or "").lower() in ("1", "true", "yes")
    if str(request.args.get("sync") or "").lower() in ("1", "true", "yes"):
        want_sync = True

    if not isinstance(pe_ips, list):
        pe_ips = []
    pe_ips = [str(x).strip() for x in pe_ips if str(x).strip()]
    if not pe_ips:
        pc_for_pe = str(payload.get("pc_ip") or "").strip()
        line, cerr = _resolve_pe_cvm_ips_multiline_for_pc(pc_for_pe, "")
        if cerr:
            return jsonify(
                {
                    "ok": False,
                    "message": cerr
                    + ' Or pass {"pe_ips": ["10.0.0.1", ...]} with an explicit list.',
                }
            ), 400
        pe_ips = [x.strip() for x in line.splitlines() if x.strip()]
    if not pe_ips:
        return jsonify(
            {
                "ok": False,
                "message": "No PE CVM IPs after ncli discovery. Send pc_ip or pe_ips in JSON.",
            }
        ), 400

    use_async = not want_sync

    if use_async:
        with curator_run_lock:
            if curator_run_state.get("status") == "running":
                return jsonify(
                    {
                        "ok": False,
                        "async": True,
                        "message": "A curator run is already in progress. Poll /api/curator_run_status.",
                    }
                ), 409
            curator_run_state["status"] = "running"
            curator_run_state["started_at"] = dt.datetime.now(dt.timezone.utc).isoformat()
            curator_run_state["finished_at"] = ""
            curator_run_state["pe_count"] = len(pe_ips)
            curator_run_state["results"] = None
            curator_run_state["message"] = ""
            curator_run_state["top_level_ok"] = None
            # Progress tracking
            curator_run_state["current_pe_index"] = 0
            curator_run_state["current_pe_ip"] = ""
            curator_run_state["completed_pes"] = 0
            curator_run_state["pe_ips"] = list(pe_ips)
            curator_run_state["pe_progress"] = {}  # Reset per-PE progress

        t = threading.Thread(
            target=_curator_run_background,
            args=(list(pe_ips),),
            daemon=True,
            name="curator-run",
        )
        t.start()
        return jsonify(
            {
                "ok": True,
                "async": True,
                "pe_count": len(pe_ips),
                "status_url": url_for("api_curator_run_status"),
                "message": "Curator run started in background. Poll GET /api/curator_run_status until status is complete or error.",
            }
        )

    results, err = _execute_curator_run_on_pes(pe_ips)
    if err:
        return jsonify({"ok": False, "async": False, "message": err, "results": results})
    return jsonify(
        {
            "ok": all(r["ok"] for r in results) if results else True,
            "async": False,
            "results": results,
        }
    )


@app.route("/recovery_points")
def recovery_points():
    """Render the Recovery Points Analysis page."""
    return render_template("recovery_points.html")


@app.route("/fetch_logs")
def fetch_logs():
    """Render the Fluentd Log Fetcher page."""
    return render_template("fetch_logs.html")


@app.route("/cg")
def cg_reports():
    """Render Cost Governance reports page."""
    _ensure_cg_monitor_supervisor()
    raw_rows = [r for r in _index_recent_runs(200) if str(r.get("job_kind") or "") in ("cg_reports", "cg_data_loader")][:30]
    rows: list[dict[str, Any]] = []
    for row in raw_rows:
        rr = dict(row or {})
        run_id = str(rr.get("run_id") or "").strip()
        rr["job_url"] = rr.get("job_url") or (url_for("job_status", run_id=run_id) if run_id else "")
        rows.append(rr)
    monitor_cfgs = _cg_monitor_load_configs()
    monitor_history = load_records(CG_MONITOR_HISTORY_FILE, max_lines=120)
    monitor_history = [r for r in monitor_history if isinstance(r, dict)][:30]
    return render_template("cg.html", cg_recent_jobs=rows, cg_monitor_configs=monitor_cfgs, cg_monitor_history=monitor_history)


@app.route("/additional")
def additional():
    """Render additional reference details page."""
    return render_template("additional.html")


@app.route("/api/cg/start", methods=["POST"])
def api_cg_start():
    """Start CG reports downloader as a background job."""
    payload = request.get_json(silent=True) or {}
    pc_ip = str(payload.get("pc_ip") or "").strip()
    if not pc_ip:
        return jsonify({"ok": False, "message": "pc_ip is required"}), 400
    nc_fqdn = _nc_fqdn_from_pc_ip(pc_ip)
    if not nc_fqdn:
        return jsonify({"ok": False, "message": "pc_ip must be a valid IPv4 address"}), 400

    mode = str(payload.get("mode") or "parallel").strip().lower()
    if mode not in ("parallel", "sequential"):
        return jsonify({"ok": False, "message": "mode must be parallel or sequential"}), 400

    try:
        batch_size = int(payload.get("batch_size") or 3)
    except (TypeError, ValueError):
        batch_size = 3
    try:
        retry_sleep = int(payload.get("retry_sleep") or 180)
    except (TypeError, ValueError):
        retry_sleep = 180
    try:
        max_retries = int(payload.get("max_retries") or 0)
    except (TypeError, ValueError):
        max_retries = 0

    batch_size = max(1, min(20, batch_size))
    retry_sleep = max(1, min(3600, retry_sleep))
    max_retries = max(0, min(1000, max_retries))

    try:
        run_id = _enqueue_cg_reports_run(mode, batch_size, retry_sleep, max_retries, pc_ip)
    except FileNotFoundError as e:
        return jsonify({"ok": False, "message": str(e)}), 400
    except Exception as e:
        APP_LOGGER.exception("Failed to enqueue CG reports job")
        return jsonify({"ok": False, "message": str(e)}), 500

    return jsonify(
        {
            "ok": True,
            "run_id": run_id,
            "job_url": url_for("job_status", run_id=run_id),
        }
    )


@app.route("/api/cg/data_loader/start", methods=["POST"])
def api_cg_data_loader_start():
    """Start CG trigger_data_loader.sh as a background job."""
    payload = request.get_json(silent=True) or {}
    pc_ip = str(payload.get("pc_ip") or "").strip()
    pc_user = str(payload.get("pc_user") or payload.get("username") or CURATOR_PC_SSH_USER).strip() or CURATOR_PC_SSH_USER
    pc_password = str(payload.get("pc_password") or payload.get("password") or CURATOR_PC_SSH_PASSWORD)
    if not pc_ip:
        return jsonify({"ok": False, "message": "pc_ip is required"}), 400
    nc_fqdn = _nc_fqdn_from_pc_ip(pc_ip)
    if not nc_fqdn:
        return jsonify({"ok": False, "message": "pc_ip must be a valid IPv4 address"}), 400

    try:
        iterations = int(payload.get("iterations") or 2)
    except (TypeError, ValueError):
        iterations = 2
    try:
        sleep_duration = int(payload.get("sleep_duration") or 10800)
    except (TypeError, ValueError):
        sleep_duration = 10800
    try:
        backfill_hours = int(payload.get("backfill_hours") or 8)
    except (TypeError, ValueError):
        backfill_hours = 8
    try:
        wait_after_completion = int(payload.get("wait_after_completion") or 300)
    except (TypeError, ValueError):
        wait_after_completion = 300
    try:
        log_check_interval = int(payload.get("log_check_interval") or 15)
    except (TypeError, ValueError):
        log_check_interval = 15
    collect_ns_logs = str(payload.get("collect_cg_namespace_logs_per_iteration") or "true").strip().lower() in (
        "1",
        "true",
        "yes",
        "on",
    )

    iterations = max(1, min(100, iterations))
    sleep_duration = max(1, min(86400, sleep_duration))
    backfill_hours = max(1, min(168, backfill_hours))
    wait_after_completion = max(1, min(3600, wait_after_completion))
    log_check_interval = max(1, min(300, log_check_interval))

    try:
        run_id = _enqueue_cg_data_loader_run(
            pc_ip,
            pc_user=pc_user,
            pc_password=pc_password,
            iterations=iterations,
            sleep_duration=sleep_duration,
            backfill_hours=backfill_hours,
            wait_after_completion=wait_after_completion,
            log_check_interval=log_check_interval,
            collect_cg_namespace_logs_per_iteration=collect_ns_logs,
        )
    except FileNotFoundError as e:
        return jsonify({"ok": False, "message": str(e)}), 400
    except Exception as e:
        APP_LOGGER.exception("Failed to enqueue CG data-loader job")
        return jsonify({"ok": False, "message": str(e)}), 500

    return jsonify(
        {
            "ok": True,
            "run_id": run_id,
            "job_url": url_for("job_status", run_id=run_id),
        }
    )


@app.route("/cg_test_connection", methods=["POST"])
def cg_test_connection():
    """Validate SSH connectivity to Prism Central host/IP via sshpass + ssh."""
    payload = request.get_json(silent=True) or {}
    pc_ip = _resolve_pc_ip(str(payload.get("pc_ip") or "").strip(), payload.get("nc_fqdn"))
    username = str(payload.get("username") or "").strip()
    password = str(payload.get("password") or "")
    if not pc_ip or not username or not password:
        return (
            jsonify(
                {
                    "success": False,
                    "error": "pc_ip (or nc_fqdn), username, and password are required",
                }
            ),
            400,
        )

    cmd = [
        "sshpass",
        "-p",
        password,
        "ssh",
        *CG_SSH_OPTIONS,
        f"{username}@{pc_ip}",
        "date",
    ]
    started = time.perf_counter()
    try:
        res = subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            timeout=15,
            check=False,
        )
    except subprocess.TimeoutExpired:
        return jsonify({"success": False, "error": "SSH connection timed out after 15 seconds"}), 408
    except FileNotFoundError as e:
        if "sshpass" in str(e):
            return jsonify({"success": False, "error": "sshpass is not installed on server running Flask"}), 500
        return jsonify({"success": False, "error": f"Required binary missing: {e}"}), 500
    except Exception as e:
        APP_LOGGER.exception("CG test connection failed")
        return jsonify({"success": False, "error": str(e)}), 500

    connection_time = round(time.perf_counter() - started, 3)
    if res.returncode != 0:
        err = (res.stderr or res.stdout or "").strip() or "SSH command failed"
        return (
            jsonify(
                {
                    "success": False,
                    "error": err,
                    "connection_time": connection_time,
                }
            ),
            400,
        )
    return jsonify(
        {
            "success": True,
            "pc_ip": pc_ip,
            "connection_time": connection_time,
            "remote_date": (res.stdout or "").strip(),
        }
    )


@app.route("/cg_run_data_loader", methods=["POST"])
def cg_run_data_loader():
    """Start CG data-loader job and return job page URL."""
    payload = request.get_json(silent=True) or {}
    pc_ip = _resolve_pc_ip(str(payload.get("pc_ip") or "").strip(), payload.get("nc_fqdn"))
    pc_user = str(payload.get("pc_user") or payload.get("username") or CURATOR_PC_SSH_USER).strip() or CURATOR_PC_SSH_USER
    pc_password = str(payload.get("pc_password") or payload.get("password") or CURATOR_PC_SSH_PASSWORD)
    if not pc_ip:
        return jsonify({"success": False, "error": "pc_ip (or nc_fqdn) is required"}), 400

    try:
        iterations = max(1, min(100, int(payload.get("iterations") or 20)))
        sleep_duration = max(1, min(86400, int(payload.get("sleep_duration") or 10800)))
        backfill_hours = max(1, min(168, int(payload.get("backfill_hours") or 8)))
        wait_after_completion = max(1, min(3600, int(payload.get("wait_after_completion") or 300)))
    except (TypeError, ValueError):
        return jsonify({"success": False, "error": "iterations/sleep_duration/backfill_hours/wait_after_completion must be integers"}), 400
    collect_ns_logs = str(payload.get("collect_cg_namespace_logs_per_iteration") or "true").strip().lower() in (
        "1",
        "true",
        "yes",
        "on",
    )

    try:
        run_id = _enqueue_cg_data_loader_run(
            pc_ip,
            pc_user=pc_user,
            pc_password=pc_password,
            iterations=iterations,
            sleep_duration=sleep_duration,
            backfill_hours=backfill_hours,
            wait_after_completion=wait_after_completion,
            collect_cg_namespace_logs_per_iteration=collect_ns_logs,
        )
    except FileNotFoundError as e:
        return jsonify({"success": False, "error": str(e)}), 400
    except Exception as e:
        APP_LOGGER.exception("Failed to enqueue CG data-loader job from /cg_run_data_loader")
        return jsonify({"success": False, "error": str(e)}), 500

    return jsonify(
        {
            "success": True,
            "message": "Data loader started...",
            "run_id": run_id,
            "job_url": url_for("job_status", run_id=run_id),
        }
    )


@app.route("/cg_abort_data_loader", methods=["POST"])
def cg_abort_data_loader():
    """Abort an active CG data-loader process."""
    with _cg_loader_lock:
        proc = _cg_loader_process
        if proc is None or proc.poll() is not None:
            return jsonify({"success": False, "error": "No running data loader process"}), 404
        _cg_loader_abort_event.set()
        try:
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
        except Exception as e:
            APP_LOGGER.exception("Failed to abort CG data-loader")
            return jsonify({"success": False, "error": str(e)}), 500

    _emit_cg_loader_status("error", "Data loader aborted by user")
    return jsonify({"success": True, "message": "Abort signal sent"})


@app.route("/api/cg/monitor/configs")
def api_cg_monitor_configs():
    _ensure_cg_monitor_supervisor()
    with _cg_monitor_lock:
        return jsonify({"ok": True, "configs": _cg_monitor_load_configs()})


@app.route("/api/cg/monitor/history")
def api_cg_monitor_history():
    rows = load_records(CG_MONITOR_HISTORY_FILE, max_lines=200)
    pc_ip = str(request.args.get("pc_ip") or "").strip()
    if pc_ip:
        rows = [r for r in rows if str((r or {}).get("pc_ip") or "").strip() == pc_ip]
    rows = [r for r in rows if isinstance(r, dict)][:60]
    out: list[dict] = []
    for row in rows:
        rr = dict(row or {})
        rid = str(rr.get("id") or "").strip()
        if rid:
            rr["view_url"] = f"/cg_monitor/{rid}"
            rr["download_url"] = rr.get("download_url") or f"/download/cg_monitor/{rid}"
        out.append(rr)
    rows = out
    return jsonify({"ok": True, "rows": rows})


@app.route("/api/cg/monitor/upsert", methods=["POST"])
def api_cg_monitor_upsert():
    _ensure_cg_monitor_supervisor()
    payload = request.get_json(silent=True) or {}
    pc_ip = _resolve_pc_ip(str(payload.get("pc_ip") or "").strip(), payload.get("nc_fqdn"))
    if not pc_ip:
        return jsonify({"ok": False, "message": "pc_ip (or nc_fqdn) is required"}), 400
    try:
        freq = max(5, min(1440, int(payload.get("frequency_minutes") or 60)))
    except (TypeError, ValueError):
        return jsonify({"ok": False, "message": "frequency_minutes must be an integer"}), 400
    enabled = bool(payload.get("enabled", True))
    cfg_id = _cg_monitor_cfg_id(pc_ip)
    now = dt.datetime.now(dt.timezone.utc)
    with _cg_monitor_lock:
        rows = _cg_monitor_load_configs()
        idx = next((i for i, r in enumerate(rows) if str((r or {}).get("id") or "") == cfg_id), -1)
        row = rows[idx] if idx >= 0 else {}
        row = dict(row or {})
        row.update(
            {
                "id": cfg_id,
                "pc_ip": pc_ip,
                "pc_user": str(payload.get("pc_user") or payload.get("username") or CURATOR_PC_SSH_USER).strip() or CURATOR_PC_SSH_USER,
                "pc_password": str(payload.get("pc_password") or payload.get("password") or CURATOR_PC_SSH_PASSWORD),
                "frequency_minutes": freq,
                "enabled": enabled,
                "ncm_base_url": str(payload.get("ncm_base_url") or f"https://{pc_ip}:9440"),
                "ncm_token": str(payload.get("ncm_token") or row.get("ncm_token") or ""),
                "prometheus_base_url": str(payload.get("prometheus_base_url") or row.get("prometheus_base_url") or ""),
                "prometheus_token": str(payload.get("prometheus_token") or row.get("prometheus_token") or ""),
                "prom_query_window": str(payload.get("prom_query_window") or row.get("prom_query_window") or "15m"),
                "prom_namespace_label": str(payload.get("prom_namespace_label") or row.get("prom_namespace_label") or "ncm-cg"),
                "updated_at": now.isoformat(),
            }
        )
        if not row.get("next_run_at"):
            row["next_run_at"] = now.isoformat()
        if idx >= 0:
            rows[idx] = row
        else:
            rows.append(row)
        _cg_monitor_save_configs(rows)
    return jsonify({"ok": True, "config": row})


@app.route("/api/cg/monitor/toggle", methods=["POST"])
def api_cg_monitor_toggle():
    payload = request.get_json(silent=True) or {}
    cfg_id = str(payload.get("id") or "").strip()
    if not cfg_id:
        return jsonify({"ok": False, "message": "id is required"}), 400
    enabled = bool(payload.get("enabled"))
    with _cg_monitor_lock:
        rows = _cg_monitor_load_configs()
        found = False
        out = {}
        for i, row in enumerate(rows):
            if str((row or {}).get("id") or "") != cfg_id:
                continue
            rr = dict(row or {})
            rr["enabled"] = enabled
            rr["updated_at"] = dt.datetime.now(dt.timezone.utc).isoformat()
            rows[i] = rr
            out = rr
            found = True
            break
        if not found:
            return jsonify({"ok": False, "message": "Monitor config not found"}), 404
        _cg_monitor_save_configs(rows)
    return jsonify({"ok": True, "config": out})


@app.route("/api/cg/monitor/run_once", methods=["POST"])
def api_cg_monitor_run_once():
    _ensure_cg_monitor_supervisor()
    payload = request.get_json(silent=True) or {}
    cfg_id = str(payload.get("id") or "").strip()
    pc_ip = _resolve_pc_ip(str(payload.get("pc_ip") or "").strip(), payload.get("nc_fqdn"))
    if not cfg_id and pc_ip:
        cfg_id = _cg_monitor_cfg_id(pc_ip)
    if not cfg_id:
        return jsonify({"ok": False, "message": "id or pc_ip is required"}), 400
    with _cg_monitor_lock:
        rows = _cg_monitor_load_configs()
        row = next((dict(r) for r in rows if str((r or {}).get("id") or "") == cfg_id), None)
        if not row:
            if not pc_ip:
                return jsonify({"ok": False, "message": "Monitor config not found"}), 404
            # Auto-create config from current PC connection so Run Once works even before Save.
            try:
                freq = max(5, min(1440, int(payload.get("frequency_minutes") or 60)))
            except (TypeError, ValueError):
                freq = 60
            now = dt.datetime.now(dt.timezone.utc).isoformat()
            row = {
                "id": cfg_id,
                "pc_ip": pc_ip,
                "pc_user": str(payload.get("pc_user") or payload.get("username") or CURATOR_PC_SSH_USER).strip() or CURATOR_PC_SSH_USER,
                "pc_password": str(payload.get("pc_password") or payload.get("password") or CURATOR_PC_SSH_PASSWORD),
                "frequency_minutes": freq,
                "enabled": bool(payload.get("enabled", True)),
                "ncm_base_url": str(payload.get("ncm_base_url") or f"https://{pc_ip}:9440"),
                "ncm_token": str(payload.get("ncm_token") or ""),
                "prometheus_base_url": str(payload.get("prometheus_base_url") or ""),
                "prometheus_token": str(payload.get("prometheus_token") or ""),
                "prom_query_window": str(payload.get("prom_query_window") or "15m"),
                "prom_namespace_label": str(payload.get("prom_namespace_label") or "ncm-cg"),
                "updated_at": now,
                "next_run_at": now,
            }
            rows.append(row)
            _cg_monitor_save_configs(rows)
        if cfg_id in _cg_monitor_running:
            return jsonify({"ok": False, "message": "A monitor run is already in progress for this PC"}), 409
        _cg_monitor_running[cfg_id] = dt.datetime.now(dt.timezone.utc).isoformat()
    threading.Thread(target=_cg_monitor_run_once, args=(row,), daemon=True, name=f"cgmon-once-{cfg_id[:18]}").start()
    return jsonify({"ok": True, "message": "CG monitor run started"})


@app.route("/api/cg/monitor/delete", methods=["POST"])
def api_cg_monitor_delete():
    payload = request.get_json(silent=True) or {}
    cfg_id = str(payload.get("id") or "").strip()
    if not cfg_id:
        return jsonify({"ok": False, "message": "id is required"}), 400
    with _cg_monitor_lock:
        rows = _cg_monitor_load_configs()
        new_rows = [r for r in rows if str((r or {}).get("id") or "").strip() != cfg_id]
        if len(new_rows) == len(rows):
            return jsonify({"ok": False, "message": "Monitor config not found"}), 404
        _cg_monitor_save_configs(new_rows)
        _cg_monitor_running.pop(cfg_id, None)
    return jsonify({"ok": True, "message": "Monitor config deleted"})


@app.route("/download/cg_monitor/<run_id>")
def download_cg_monitor_log(run_id: str):
    rows = load_records(CG_MONITOR_HISTORY_FILE, max_lines=5000)
    row = next((r for r in rows if str((r or {}).get("id") or "").strip() == str(run_id or "").strip()), None)
    if not isinstance(row, dict):
        abort(404)
    p = Path(str(row.get("log_path") or ""))
    if not p.is_file():
        abort(404)
    return send_file(str(p), as_attachment=True, download_name=p.name)


@app.route("/cg_monitor/<run_id>")
def cg_monitor_log_page(run_id: str):
    rows = load_records(CG_MONITOR_HISTORY_FILE, max_lines=5000)
    row = next((r for r in rows if str((r or {}).get("id") or "").strip() == str(run_id or "").strip()), None)
    if not isinstance(row, dict):
        abort(404)
    p = Path(str(row.get("log_path") or ""))
    if not p.is_file():
        abort(404)
    try:
        text = p.read_text(encoding="utf-8", errors="replace")
    except OSError:
        text = "(could not read monitor log)"
    return render_template(
        "cg_monitor_log.html",
        run_id=run_id,
        row=row,
        log_text=text,
        download_url=f"/download/cg_monitor/{run_id}",
    )


@app.route("/api/list_filer_folders", methods=["GET"])
def api_list_filer_folders():
    """List folders on filer."""
    path = request.args.get("path", "/home/nutanix/data/Bugs")
    filer_password = request.args.get("filer_password", "nutanix/4u")
    filer_ip = request.args.get("filer_ip", "10.46.1.165")
    filer_user = request.args.get("filer_user", "nutanix")
    
    try:
        # Use SSH to list directories
        import base64
        credentials = f"{filer_user}:{filer_password}"
        encoded = base64.b64encode(credentials.encode()).decode()
        
        # Execute SSH command to list directories
        cmd = f"sshpass -p '{filer_password}' ssh -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o LogLevel=ERROR {filer_user}@{filer_ip} 'ls -d {path}/*/ 2>/dev/null | xargs -n1 basename'"
        
        result = subprocess.run(
            cmd,
            shell=True,
            capture_output=True,
            text=True,
            timeout=30
        )
        
        if result.returncode == 0:
            folders = [f.strip() for f in result.stdout.split('\n') if f.strip()]
            return jsonify({"success": True, "folders": folders})
        else:
            return jsonify({"success": False, "error": "Failed to list folders", "folders": []})
    
    except Exception as e:
        APP_LOGGER.exception("Error listing filer folders")
        return jsonify({"success": False, "error": str(e), "folders": []})


@app.route("/api/check_recovery_cache")
def api_check_recovery_cache():
    """Check if cached recovery points data exists for a PC IP."""
    pc_ip = request.args.get("pc_ip", "").strip()
    
    if not pc_ip:
        return jsonify({"has_cache": False}), 400
    
    cached_result = recovery_points_cache.get_cached_result(pc_ip)
    
    if cached_result:
        return jsonify({
            "has_cache": True,
            "cached_at": cached_result.get("cached_at"),
            "total_vms": cached_result.get("summary", {}).get("total_vms", 0)
        })
    else:
        return jsonify({"has_cache": False})


@app.route("/api/vm_snapshot", methods=["POST"])
def api_vm_snapshot():
    """Create a snapshot for a single VM."""
    import requests
    
    data = request.get_json()
    app.logger.info(f"=== VM Snapshot Request Started ===")
    app.logger.info(f"Request data: {json.dumps({k: v for k, v in data.items() if k != 'pc_password'})}")
    
    pc_ip = data.get("pc_ip", "").strip()
    pc_user = data.get("pc_user", "").strip()
    pc_password = data.get("pc_password", "").strip()
    vm_uuid = data.get("vm_uuid", "").strip()
    vm_name = data.get("vm_name", "").strip()
    expiration_days = int(data.get("expiration_days", 30))
    recovery_point_type = data.get("recovery_point_type", "CRASH_CONSISTENT")
    task_timeout_sec = int(data.get("task_timeout_sec", 300))
    
    if not all([pc_ip, pc_user, pc_password, vm_uuid]):
        return jsonify({
            "ok": False,
            "error": "Missing required fields: pc_ip, pc_user, pc_password, vm_uuid"
        }), 400
    
    try:
        # Use v3 API (same as bulk snapshot runner) - PROVEN TO WORK
        base_url = f"https://{pc_ip}:9440"
        
        # Calculate expiration time
        import datetime
        
        expiration_time = (datetime.datetime.utcnow() + datetime.timedelta(days=expiration_days)).isoformat() + "Z"
        snapshot_name = f"Snapshot_{vm_name}_{datetime.datetime.now().strftime('%Y%m%d_%H%M%S')}"
        
        # Use v3 API payload format (same as bulk snapshot runner)
        snapshot_payload = {
            "name": snapshot_name,
            "recovery_point_type": recovery_point_type,  # v3 uses recovery_point_type not consistencyType
            "expiration_time": expiration_time,          # v3 uses expiration_time not expirationTime
        }
        
        api_endpoint = f"{base_url}/api/nutanix/v3/vms/{vm_uuid}/snapshot"
        
        app.logger.info(f"=== SINGLE VM SNAPSHOT (v3 API - same as bulk) ===")
        app.logger.info(f"VM UUID: {vm_uuid}")
        app.logger.info(f"VM Name: {vm_name}")
        app.logger.info(f"API Endpoint: {api_endpoint}")
        app.logger.info(f"Payload: {json.dumps(snapshot_payload, indent=2)}")
        
        response = requests.post(
            api_endpoint,
            auth=(pc_user, pc_password),
            json=snapshot_payload,
            verify=False,
            timeout=task_timeout_sec
        )
        
        app.logger.info(f"Response Status: {response.status_code}")
        app.logger.info(f"Response Body: {response.text}")
        
        if response.status_code in (200, 201, 202):
            result = response.json()
            
            # Extract task_uuid from response (v3 API format)
            task_uuid = result.get("task_uuid") or (
                (result.get("status") or {}).get("execution_context") or {}
            ).get("task_uuid")
            
            app.logger.info(f"✅ Snapshot task submitted successfully for {vm_name}")
            app.logger.info(f"Task UUID: {task_uuid}")
            
            return jsonify({
                "ok": True,
                "message": f"Snapshot created successfully for {vm_name}",
                "task_uuid": task_uuid,
                "details": result
            })
        else:
            app.logger.error(f"❌ Snapshot failed with status {response.status_code}")
            app.logger.error(f"Error response: {response.text}")
            return jsonify({
                "ok": False,
                "error": f"API returned status {response.status_code}: {response.text}"
            }), response.status_code
            
    except Exception as e:
        app.logger.error(f"❌ Exception in snapshot: {str(e)}", exc_info=True)
        return jsonify({
            "ok": False,
            "error": str(e)
        }), 500


@app.route("/api/bulk_vm_snapshot", methods=["POST"])
def api_bulk_vm_snapshot():
    """Start bulk VM snapshot job for an explicit VM list."""
    payload = request.get_json(silent=True) or {}
    pc_ip = str(payload.get("pc_ip") or "").strip()
    pc_user = str(payload.get("pc_user") or "").strip()
    pc_password = str(payload.get("pc_password") or "")
    vms = payload.get("vms") or []
    recovery_point_type = str(payload.get("recovery_point_type") or "CRASH_CONSISTENT").strip().upper()
    try:
        expiration_days = max(1, int(payload.get("expiration_days") or 30))
        task_timeout_sec = max(60, int(payload.get("task_timeout_sec") or 300))
        loop_count = max(1, min(1000, int(payload.get("loop_count") or 1)))
    except (TypeError, ValueError):
        return jsonify({"ok": False, "error": "expiration_days, task_timeout_sec, loop_count must be integers"}), 400

    if not all([pc_ip, pc_user, pc_password]):
        return jsonify({"ok": False, "error": "pc_ip, pc_user, pc_password are required"}), 400
    if recovery_point_type not in ("CRASH_CONSISTENT", "APPLICATION_CONSISTENT"):
        return jsonify({"ok": False, "error": "recovery_point_type must be CRASH_CONSISTENT or APPLICATION_CONSISTENT"}), 400
    if not isinstance(vms, list) or not vms:
        return jsonify({"ok": False, "error": "vms must be a non-empty list"}), 400

    norm_vms: list[dict[str, str]] = []
    for row in vms:
        if not isinstance(row, dict):
            continue
        vm_uuid = str(row.get("vm_uuid") or "").strip()
        vm_name = str(row.get("vm_name") or vm_uuid).strip()
        if vm_uuid:
            norm_vms.append({"vm_uuid": vm_uuid, "vm_name": vm_name or vm_uuid})
    if not norm_vms:
        return jsonify({"ok": False, "error": "No valid vm_uuid entries found"}), 400

    run_id, log_path = _allocate_run_id_and_path(f"{pc_ip}_rpsnap")
    queued_at = dt.datetime.now(dt.timezone.utc).isoformat()
    total_attempts = len(norm_vms) * loop_count
    with runs_lock:
        runs[run_id] = {
            "status": "queued",
            "log_path": str(log_path),
            "error": "",
            "base_url": f"https://{pc_ip}:9440",
            "pc_host": pc_ip,
            "pc_host_key": _pc_host_key(pc_ip),
            "queued_at": queued_at,
            "job_kind": "snapshot",
            "summary": {
                "target_vms": int(len(norm_vms)),
                "loop_count": int(loop_count),
                "target_total": int(total_attempts),
                "processed": 0,
                "succeeded": 0,
                "failed": 0,
                "recovery_point_type": recovery_point_type,
                "expiration_days": int(expiration_days),
            },
        }

    def _worker() -> None:
        logger = logging.getLogger(f"recovery_snapshot.{run_id}")
        logger.setLevel(logging.DEBUG)
        logger.handlers.clear()
        logger.propagate = False

        fh = logging.FileHandler(log_path, encoding="utf-8")
        fh.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(message)s"))
        logger.addHandler(fh)
        for handler in SNAPSHOT_LOGGER.handlers:
            if isinstance(handler, logging.handlers.RotatingFileHandler):
                logger.addHandler(handler)
                break

        with runs_lock:
            runs[run_id]["status"] = "running"
            runs[run_id]["running_started_at"] = dt.datetime.now(dt.timezone.utc).isoformat()

        base_url = f"https://{pc_ip}:9440"
        succ = 0
        fail = 0
        processed = 0
        started_at = time.monotonic()
        logger.info(
            "Starting bulk VM snapshot: pc=%s, target_vms=%s, loop_count=%s, total_attempts=%s",
            pc_ip,
            len(norm_vms),
            loop_count,
            total_attempts,
        )

        try:
            for loop_idx in range(loop_count):
                logger.info("Loop %s/%s started", loop_idx + 1, loop_count)
                for vm in norm_vms:
                    vm_uuid = vm["vm_uuid"]
                    vm_name = vm["vm_name"]
                    snapshot_name = f"Snapshot_{vm_name}_{dt.datetime.now().strftime('%Y%m%d_%H%M%S')}"
                    expiration_time = (dt.datetime.utcnow() + dt.timedelta(days=expiration_days)).isoformat() + "Z"
                    snapshot_payload = {
                        "name": snapshot_name,
                        "recovery_point_type": recovery_point_type,
                        "expiration_time": expiration_time,
                    }
                    endpoint = f"{base_url}/api/nutanix/v3/vms/{vm_uuid}/snapshot"
                    try:
                        response = requests.post(
                            endpoint,
                            auth=(pc_user, pc_password),
                            json=snapshot_payload,
                            verify=False,
                            timeout=task_timeout_sec,
                        )
                        if response.status_code in (200, 201, 202):
                            succ += 1
                            task_uuid = ""
                            try:
                                rs = response.json()
                                task_uuid = rs.get("task_uuid") or ((rs.get("status") or {}).get("execution_context") or {}).get("task_uuid") or ""
                            except Exception:
                                task_uuid = ""
                            logger.info("✓ Snapshot submitted: vm=%s uuid=%s task=%s", vm_name, vm_uuid, task_uuid or "N/A")
                        else:
                            fail += 1
                            logger.error("✗ Snapshot failed: vm=%s uuid=%s status=%s body=%s", vm_name, vm_uuid, response.status_code, response.text)
                    except Exception as exc:
                        fail += 1
                        logger.error("✗ Snapshot exception: vm=%s uuid=%s err=%s", vm_name, vm_uuid, exc)

                    processed += 1
                    with runs_lock:
                        rr = runs.get(run_id)
                        if rr:
                            sm = dict(rr.get("summary") or {})
                            sm["processed"] = int(processed)
                            sm["succeeded"] = int(succ)
                            sm["failed"] = int(fail)
                            rr["summary"] = sm

            finished_at = dt.datetime.now(dt.timezone.utc).isoformat()
            duration_sec = max(0.0, time.monotonic() - started_at)
            with runs_lock:
                runs[run_id]["status"] = "complete" if fail == 0 else "error"
                runs[run_id]["finished_at"] = finished_at
                sm = dict(runs[run_id].get("summary") or {})
                sm["processed"] = int(processed)
                sm["succeeded"] = int(succ)
                sm["failed"] = int(fail)
                sm["duration_sec"] = float(duration_sec)
                runs[run_id]["summary"] = sm
                if fail > 0:
                    runs[run_id]["error"] = f"{fail} snapshot requests failed"
            append_record(
                HISTORY_FILE,
                {
                    "run_id": run_id,
                    "job_kind": "snapshot",
                    "pc_host": pc_ip,
                    "pc_host_key": _pc_host_key(pc_ip),
                    "at": finished_at,
                    "duration_sec": float(duration_sec),
                    "n_vms": int(total_attempts),
                    "succeeded": int(succ),
                    "failed": int(fail),
                },
            )
        except Exception as exc:
            logger.exception("Bulk VM snapshot job failed")
            with runs_lock:
                runs[run_id]["status"] = "error"
                runs[run_id]["error"] = str(exc)
                runs[run_id]["finished_at"] = dt.datetime.now(dt.timezone.utc).isoformat()

    threading.Thread(target=_worker, daemon=True, name=f"rpsnap-{run_id[:10]}").start()
    return jsonify({"ok": True, "run_id": run_id, "job_url": url_for("job_status", run_id=run_id)})


@app.route("/api/vm_disk_operation", methods=["POST"])
def api_vm_disk_operation():
    """Perform disk operation on a single VM."""
    import subprocess
    
    data = request.get_json()
    app.logger.info(f"=== VM Disk Operation Request Started ===")
    app.logger.info(f"Request data: {json.dumps({k: v for k, v in data.items() if 'password' not in k.lower()})}")
    
    pc_ip = data.get("pc_ip", "").strip()
    pc_user = data.get("pc_user", "").strip()
    pc_password = data.get("pc_password", "").strip()
    vm_uuid = data.get("vm_uuid", "").strip()
    vm_name = data.get("vm_name", "").strip()
    vm_ip = data.get("vm_ip", "").strip()  # Try to get IP from frontend
    disk_op_mode = data.get("disk_op_mode", "update").strip()
    guest_ssh_user = data.get("guest_ssh_user", "root").strip()
    guest_ssh_password = data.get("guest_ssh_password", "").strip()
    guest_target_file = data.get("guest_target_file", "/root/dummy_snapshot_data_1.img").strip()
    guest_dd_bs = data.get("guest_dd_bs", "1M").strip()
    churn_count_mib = int(data.get("churn_count_mib", 500))
    guest_ssh_command_timeout = int(data.get("guest_ssh_command_timeout", 7200))
    
    if not all([pc_ip, pc_user, pc_password, vm_uuid, guest_ssh_password]):
        return jsonify({
            "ok": False,
            "error": "Missing required fields"
        }), 400
    
    try:
        # If VM IP not provided by frontend, fetch it from Prism Central
        if not vm_ip:
            base_url = f"https://{pc_ip}:9440"
            
            # Get VM details via v3 API (simpler than Groups API)
            vm_response = requests.get(
                f"{base_url}/api/nutanix/v3/vms/{vm_uuid}",
                auth=(pc_user, pc_password),
                verify=False,
                timeout=30
            )
            
            if vm_response.status_code != 200:
                app.logger.error(f"Failed to fetch VM {vm_uuid}: {vm_response.status_code} - {vm_response.text}")
                return jsonify({
                    "ok": False,
                    "error": f"Failed to fetch VM details (HTTP {vm_response.status_code})"
                }), 500
            
            vm_data = vm_response.json()
            
            # Extract IP from NIC list
            vm_ip = None
            nic_list = vm_data.get("status", {}).get("resources", {}).get("nic_list", [])
            for nic in nic_list:
                ip_list = nic.get("ip_endpoint_list", [])
                if ip_list and ip_list[0].get("ip"):
                    vm_ip = ip_list[0]["ip"]
                    break
        
        if not vm_ip:
            return jsonify({
                "ok": False,
                "error": f"No IP address found for VM {vm_name}"
            }), 404
        
        # Execute disk operation via SSH
        if disk_op_mode == "delete":
            cmd = f"rm -f {guest_target_file}"
        elif disk_op_mode == "create":
            cmd = f"openssl enc -aes-256-ctr -pass pass:$(dd if=/dev/urandom bs=128 count=1 2>/dev/null | base64) -nosalt < /dev/zero | dd of={guest_target_file} bs={guest_dd_bs} count={churn_count_mib} conv=fsync 2>&1"
        elif disk_op_mode == "add":
            cmd = f"openssl enc -aes-256-ctr -pass pass:$(dd if=/dev/urandom bs=128 count=1 2>/dev/null | base64) -nosalt < /dev/zero | dd of={guest_target_file} bs={guest_dd_bs} count={churn_count_mib} oflag=append conv=notrunc,fsync 2>&1"
        elif disk_op_mode == "update":
            cmd = f"openssl enc -aes-256-ctr -pass pass:$(dd if=/dev/urandom bs=128 count=1 2>/dev/null | base64) -nosalt < /dev/zero | dd of={guest_target_file} bs={guest_dd_bs} count={churn_count_mib} conv=notrunc,fsync 2>&1"
        else:
            return jsonify({
                "ok": False,
                "error": f"Invalid disk operation mode: {disk_op_mode}"
            }), 400
        
        # Use sshpass to execute command
        ssh_cmd = [
            "sshpass", "-p", guest_ssh_password,
            "ssh", "-o", "StrictHostKeyChecking=no",
            "-o", f"ConnectTimeout=300",
            f"{guest_ssh_user}@{vm_ip}",
            cmd
        ]
        
        result = subprocess.run(
            ssh_cmd,
            capture_output=True,
            text=True,
            timeout=guest_ssh_command_timeout
        )
        
        if result.returncode == 0:
            return jsonify({
                "ok": True,
                "message": f"Disk operation '{disk_op_mode}' completed successfully on {vm_name}",
                "details": result.stdout,
                "vm_ip": vm_ip
            })
        else:
            return jsonify({
                "ok": False,
                "error": f"Disk operation failed: {result.stderr or result.stdout}"
            }), 500
            
    except subprocess.TimeoutExpired:
        return jsonify({
            "ok": False,
            "error": f"Operation timed out after {guest_ssh_command_timeout} seconds"
        }), 500
    except Exception as e:
        return jsonify({
            "ok": False,
            "error": str(e)
        }), 500


@app.route("/api/analyze_recovery_points", methods=["POST"])
def api_analyze_recovery_points():
    """API endpoint to analyze recovery points for all VMs with streaming logs."""
    from flask import Response
    import queue
    
    data = request.get_json()
    
    pc_ip = data.get("pc_ip", "").strip()
    pc_user = data.get("pc_user", "").strip()
    pc_password = data.get("pc_password", "").strip()
    concurrency = int(data.get("concurrency", 5))
    fetch_latest = data.get("fetch_latest", False)
    
    # Validate inputs
    if not pc_ip or not pc_user or not pc_password:
        return jsonify({
            "ok": False,
            "error": "Missing required fields: pc_ip, pc_user, pc_password"
        }), 400
    
    # Validate concurrency
    if concurrency < 1 or concurrency > 20:
        return jsonify({
            "ok": False,
            "error": "Concurrency must be between 1 and 20"
        }), 400
    
    def generate():
        """Generator for Server-Sent Events"""
        log_queue = queue.Queue()
        result = [None]
        error = [None]
        from_cache = [False]
        
        def progress_callback(message):
            log_queue.put(f"data: {json.dumps({'type': 'log', 'message': message})}\n\n")
            # Also log to recovery_points.log
            RECOVERY_LOGGER.info(f"[analyze_recovery_points|{pc_ip}] {message}")
        
        def run_analysis():
            try:
                # Check cache if fetch_latest is False
                if not fetch_latest:
                    cached_result = recovery_points_cache.get_cached_result(pc_ip)
                    if cached_result:
                        progress_callback(f"✅ Loaded cached results from {cached_result['cached_at']}")
                        progress_callback(f"📌 Use 'Fetch Latest' to refresh data from Prism Central")
                        result[0] = cached_result['summary']
                        from_cache[0] = True
                        return
                
                # Run fresh analysis
                if fetch_latest:
                    progress_callback("🔄 Fetching latest recovery points from Prism Central...")
                
                summary = recovery_points_analyzer.analyze_recovery_points(
                    pc_ip=pc_ip,
                    pc_user=pc_user,
                    pc_password=pc_password,
                    concurrency=concurrency,
                    progress_callback=progress_callback
                )
                result[0] = summary
                
                # Save to cache after successful analysis
                recovery_points_cache.save_result(pc_ip, summary)
                progress_callback(f"💾 Results cached for future use")
                
            except Exception as e:
                error[0] = str(e)
                RECOVERY_LOGGER.error(
                    "[analyze_recovery_points|%s] Analysis failed: %s",
                    pc_ip,
                    str(e),
                )
            finally:
                log_queue.put(None)  # Signal completion
        
        # Start analysis in background thread
        analysis_thread = threading.Thread(target=run_analysis, daemon=True)
        analysis_thread.start()
        
        # Stream logs
        while True:
            try:
                msg = log_queue.get(timeout=30)
                if msg is None:  # Completion signal
                    break
                yield msg
            except queue.Empty:
                yield f"data: {json.dumps({'type': 'keepalive'})}\n\n"
        
        # Send final result or error
        if error[0]:
            yield f"data: {json.dumps({'type': 'error', 'error': error[0]})}\n\n"
        else:
            yield f"data: {json.dumps({'type': 'complete', 'summary': result[0], 'from_cache': from_cache[0]})}\n\n"
    
    return Response(generate(), mimetype='text/event-stream')


@app.route("/api/recovery_health", methods=["GET"])
def api_recovery_health():
    """Lightweight health snapshot for recovery analysis UI widget."""
    try:
        return jsonify({"ok": True, "health": recovery_points_analyzer.get_recovery_health()})
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)}), 500


@app.route("/api/delete_recovery_point", methods=["POST"])
def api_delete_recovery_point():
    """Delete a single recovery point."""
    import recovery_points_deleter
    
    data = request.get_json()
    pc_ip = data.get('pc_ip', '').strip()
    pc_user = data.get('pc_user', '').strip()
    pc_password = data.get('pc_password', '').strip()
    rp_ext_id = data.get('rp_ext_id', '').strip()
    rp_name = data.get('rp_name', 'Unknown')
    
    if not all([pc_ip, pc_user, pc_password, rp_ext_id]):
        return jsonify({'ok': False, 'error': 'Missing required fields'}), 400
    
    base_url = f"https://{pc_ip}:9440"
    session = requests.Session()
    result = recovery_points_deleter.delete_recovery_point(
        session,
        base_url,
        pc_user,
        pc_password,
        rp_ext_id,
    )
    
    if result['ok']:
        RECOVERY_LOGGER.info(f"[delete_recovery_point|{pc_ip}] Successfully deleted recovery point: {rp_name} (ID: {rp_ext_id})")
        return jsonify({
            'ok': True,
            'message': f'Recovery point "{rp_name}" deleted successfully',
            'task_ext_id': result.get('task_ext_id', '')
        })
    else:
        RECOVERY_LOGGER.error(f"[delete_recovery_point|{pc_ip}] Failed to delete recovery point: {rp_name} (ID: {rp_ext_id}), Error: {result.get('error', 'Delete failed')}")
        return jsonify({
            'ok': False,
            'error': result.get('error', 'Delete failed')
        }), 500


@app.route("/api/bulk_delete_recovery_points", methods=["POST"])
def api_bulk_delete_recovery_points():
    """Start bulk delete as background job and return job URL."""
    import recovery_points_deleter
    
    data = request.get_json()
    pc_ip = data.get('pc_ip', '').strip()
    pc_user = data.get('pc_user', '').strip()
    pc_password = data.get('pc_password', '').strip()
    recovery_points = data.get('recovery_points', [])
    scope_vm_uuid = str(data.get('scope_vm_uuid', '') or '').strip()
    size_filter = data.get('size_filter', 'all')
    vm_name_patterns_raw = data.get('vm_name_patterns', [])
    if isinstance(vm_name_patterns_raw, str):
        vm_name_patterns_raw = [vm_name_patterns_raw]
    vm_name_patterns = [
        str(p).strip()
        for p in (vm_name_patterns_raw if isinstance(vm_name_patterns_raw, list) else [])
        if str(p).strip()
    ]
    try:
        min_vm_recovery_points = int(data.get('min_vm_recovery_points', 0) or 0)
    except (TypeError, ValueError):
        min_vm_recovery_points = 0
    min_vm_recovery_points = max(0, min_vm_recovery_points)
    try:
        max_vm_recovery_points = int(data.get('max_vm_recovery_points', 0) or 0)
    except (TypeError, ValueError):
        max_vm_recovery_points = 0
    max_vm_recovery_points = max(0, max_vm_recovery_points)
    concurrency = min(int(data.get('concurrency', 5)), 5)  # Max 5
    
    if not all([pc_ip, pc_user, pc_password]):
        return jsonify({'ok': False, 'error': 'Missing PC credentials'}), 400
    
    if not isinstance(recovery_points, list):
        recovery_points = []

    # Fallback: if frontend sends no RP payload, build from cached analysis results.
    if not recovery_points:
        cached = recovery_points_cache.get_cached_result(pc_ip)
        summary = (cached or {}).get("summary") if isinstance(cached, dict) else None
        vms = summary.get("vms", []) if isinstance(summary, dict) else []
        for vm in vms:
            if not isinstance(vm, dict):
                continue
            if scope_vm_uuid and str(vm.get("vm_uuid") or "").strip() != scope_vm_uuid:
                continue
            vm_rps = vm.get("recovery_points", [])
            if isinstance(vm_rps, list):
                vm_name = str(vm.get("vm_name") or "")
                cluster_name = str(vm.get("cluster_name") or vm.get("pe_cluster") or "Unknown")
                for rp in vm_rps:
                    if not isinstance(rp, dict):
                        continue
                    rec = dict(rp)
                    if not rec.get("vm_name"):
                        rec["vm_name"] = vm_name
                    if not rec.get("cluster_name"):
                        rec["cluster_name"] = cluster_name
                    recovery_points.append(rec)
        if recovery_points:
            RECOVERY_LOGGER.info(
                "[bulk_delete_recovery_points|%s] Rebuilt RP list from cache: %d entries",
                pc_ip,
                len(recovery_points),
            )

    if not recovery_points:
        return jsonify({
            'ok': False,
            'error': (
                'No recovery points provided. Run Recovery Points Analysis (or Fetch Latest Apps Data) '
                'and retry bulk delete.'
            )
        }), 400

    # Preview the effective set after applying filters so job cards show accurate targets immediately.
    filtered_preview = recovery_points_deleter.filter_recovery_points(
        recovery_points,
        size_filter=size_filter,
        vm_name_patterns=vm_name_patterns,
        min_vm_recovery_points=min_vm_recovery_points,
        max_vm_recovery_points=max_vm_recovery_points,
    )
    cluster_preview: dict[str, dict[str, object]] = {}
    target_vm_ids_all: set[str] = set()
    for rp in filtered_preview:
        if not isinstance(rp, dict):
            continue
        c = str(rp.get("cluster_name") or rp.get("pe_cluster") or "Unknown").strip() or "Unknown"
        row = cluster_preview.setdefault(
            c,
            {"target_total": 0, "deleted": 0, "failed": 0, "vm_ids": set()},
        )
        row["target_total"] += 1
        vm_id = str(rp.get("vm_uuid") or "").strip()
        if vm_id:
            target_vm_ids_all.add(vm_id)
            vm_ids = row.get("vm_ids")
            if isinstance(vm_ids, set):
                vm_ids.add(vm_id)
    
    run_id, log_path = _allocate_run_id_and_path(f"{pc_ip}_rpdel")
    queued_at = dt.datetime.now(dt.timezone.utc).isoformat()
    cancel_ev = threading.Event()
    with runs_lock:
        _recovery_delete_cancel_events[run_id] = cancel_ev
        runs[run_id] = {
            "status": "queued",
            "log_path": str(log_path),
            "error": "",
            "base_url": f"https://{pc_ip}:9440",
            "pc_host": pc_ip,
            "pc_host_key": _pc_host_key(pc_ip),
            "queued_at": queued_at,
            "cancel_event": cancel_ev,
            "job_kind": "recovery_delete",
            "summary": {
                "target_total": int(len(filtered_preview)),
                "target_vms": int(len(target_vm_ids_all)),
                "processed": 0,
                "deleted": 0,
                "failed": 0,
                "size_filter": size_filter,
                "vm_name_patterns": vm_name_patterns,
                "min_vm_recovery_points": min_vm_recovery_points,
                "max_vm_recovery_points": max_vm_recovery_points,
                "concurrency": concurrency,
                "cluster_breakdown": [
                    {
                        "cluster": c,
                        "target_total": int(v.get("target_total", 0)),
                        "target_vms": int(len(v.get("vm_ids", set()) if isinstance(v.get("vm_ids"), set) else set())),
                        "deleted": 0,
                        "failed": 0,
                    }
                    for c, v in sorted(cluster_preview.items(), key=lambda x: x[0].lower())
                ],
            },
        }

    def _worker() -> None:
        logger = logging.getLogger(f"recovery_delete.{run_id}")
        logger.setLevel(logging.DEBUG)
        logger.handlers.clear()
        logger.propagate = False

        fh = logging.FileHandler(log_path, encoding="utf-8")
        fh.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(message)s"))
        logger.addHandler(fh)
        for handler in RECOVERY_LOGGER.handlers:
            if isinstance(handler, logging.handlers.RotatingFileHandler):
                logger.addHandler(handler)
                break

        with runs_lock:
            runs[run_id]["status"] = "running"
            runs[run_id]["running_started_at"] = dt.datetime.now(dt.timezone.utc).isoformat()

        logger.info(
            "Starting recovery bulk delete: pc=%s, size_filter=%s, vm_name_patterns=%s, min_vm_recovery_points=%s, max_vm_recovery_points=%s, concurrency=%s, requested=%s",
            pc_ip,
            size_filter,
            vm_name_patterns,
            min_vm_recovery_points,
            max_vm_recovery_points,
            concurrency,
            len(filtered_preview),
        )
        try:
            cluster_stats: dict[str, dict[str, int]] = {}
            for rp in filtered_preview:
                if not isinstance(rp, dict):
                    continue
                cluster = str(rp.get("cluster_name") or rp.get("pe_cluster") or "Unknown").strip() or "Unknown"
                row = cluster_stats.setdefault(cluster, {"total": 0, "deleted": 0, "failed": 0})
                row["total"] += 1

            live_counts = {"deleted": 0, "failed": 0}
            last_summary_push_mono = {"t": 0.0}
            cluster_live_counts: dict[str, dict[str, int]] = {
                c: {"deleted": 0, "failed": 0} for c in cluster_stats.keys()
            }

            def _on_progress(message: str) -> None:
                logger.info("%s", message)
                cluster_name = ""
                m_cluster = re.search(r"\(cluster=([^)]+)\)", message)
                if m_cluster:
                    cluster_name = str(m_cluster.group(1) or "").strip() or "Unknown"
                if message.startswith("  ✓ Deleted:"):
                    live_counts["deleted"] += 1
                    if cluster_name:
                        row = cluster_live_counts.setdefault(cluster_name, {"deleted": 0, "failed": 0})
                        row["deleted"] += 1
                elif message.startswith("  ✗ Failed:"):
                    live_counts["failed"] += 1
                    if cluster_name:
                        row = cluster_live_counts.setdefault(cluster_name, {"deleted": 0, "failed": 0})
                        row["failed"] += 1
                else:
                    return
                processed_now = int(live_counts["deleted"] + live_counts["failed"])
                now_m = time.monotonic()
                # Throttle lock-heavy summary updates to improve UI responsiveness.
                should_push = (
                    processed_now <= 10
                    or (processed_now % 25 == 0)
                    or (now_m - float(last_summary_push_mono["t"])) >= 1.5
                )
                if not should_push:
                    return
                last_summary_push_mono["t"] = now_m
                with runs_lock:
                    rr = runs.get(run_id)
                    if not rr:
                        return
                    sm = dict(rr.get("summary") or {})
                    sm["deleted"] = int(live_counts["deleted"])
                    sm["failed"] = int(live_counts["failed"])
                    sm["processed"] = int(live_counts["deleted"] + live_counts["failed"])
                    existing_rows = sm.get("cluster_breakdown") or []
                    if isinstance(existing_rows, list):
                        refreshed = []
                        for row in existing_rows:
                            if not isinstance(row, dict):
                                continue
                            cname = str(row.get("cluster") or "Unknown")
                            lr = cluster_live_counts.get(cname, {"deleted": 0, "failed": 0})
                            refreshed.append(
                                {
                                    "cluster": cname,
                                    "target_total": int(row.get("target_total", 0)),
                                    "target_vms": int(row.get("target_vms", 0)),
                                    "deleted": int(lr.get("deleted", 0)),
                                    "failed": int(lr.get("failed", 0)),
                                }
                            )
                        sm["cluster_breakdown"] = refreshed
                    rr["summary"] = sm

            result = recovery_points_deleter.bulk_delete_recovery_points(
                pc_ip=pc_ip,
                pc_user=pc_user,
                pc_password=pc_password,
                recovery_points=recovery_points,
                size_filter=size_filter,
                vm_name_patterns=vm_name_patterns,
                min_vm_recovery_points=min_vm_recovery_points,
                max_vm_recovery_points=max_vm_recovery_points,
                concurrency=concurrency,
                progress_callback=_on_progress,
                cancel_event=cancel_ev,
            )
            finished_at = dt.datetime.now(dt.timezone.utc).isoformat()
            for row in result.get("results", []) or []:
                if not isinstance(row, dict):
                    continue
                cluster = str(row.get("cluster_name") or "Unknown").strip() or "Unknown"
                stat = cluster_stats.setdefault(cluster, {"total": 0, "deleted": 0, "failed": 0})
                if row.get("success"):
                    stat["deleted"] += 1
                else:
                    stat["failed"] += 1

            summary = {
                "target_total": int(result.get("total", 0)),
                "processed": int(result.get("total", 0)),
                "deleted": int(result.get("deleted", 0)),
                "failed": int(result.get("failed", 0)),
                "size_filter": size_filter,
                "vm_name_patterns": vm_name_patterns,
                "min_vm_recovery_points": min_vm_recovery_points,
                "max_vm_recovery_points": max_vm_recovery_points,
                "concurrency": concurrency,
                "cluster_breakdown": [
                    {
                        "cluster": c,
                        "target_total": int(v.get("total", 0)),
                        "deleted": int(v.get("deleted", 0)),
                        "failed": int(v.get("failed", 0)),
                    }
                    for c, v in sorted(cluster_stats.items(), key=lambda x: x[0].lower())
                ],
            }
            hist = {
                "run_id": run_id,
                "job_kind": "recovery_delete",
                "pc_host": pc_ip,
                "pc_host_key": _pc_host_key(pc_ip),
                "at": finished_at,
                "duration_sec": 0.0,
                "n_vms": int(summary["target_total"]),
                "succeeded": int(summary["deleted"]),
                "failed": int(summary["failed"]),
            }
            append_record(HISTORY_FILE, hist)
            with runs_lock:
                if result.get("cancelled"):
                    runs[run_id]["status"] = "aborted"
                    runs[run_id]["error"] = "Cancelled by user."
                else:
                    runs[run_id]["status"] = "complete" if result.get("ok") else "error"
                runs[run_id]["finished_at"] = finished_at
                runs[run_id]["summary"] = summary
                if not result.get("ok"):
                    runs[run_id]["error"] = str(result.get("error") or "Bulk delete failed")
        except Exception as e:
            logger.exception("Recovery bulk delete failed")
            with runs_lock:
                runs[run_id]["status"] = "error"
                runs[run_id]["error"] = str(e)
                runs[run_id]["finished_at"] = dt.datetime.now(dt.timezone.utc).isoformat()
        finally:
            with runs_lock:
                _recovery_delete_cancel_events.pop(run_id, None)
                if run_id in runs:
                    runs[run_id].pop("cancel_event", None)

    threading.Thread(target=_worker, daemon=True, name=f"rpdel-{run_id[:10]}").start()
    return jsonify({"ok": True, "run_id": run_id, "job_url": url_for("job_status", run_id=run_id)})


def _start_scheduler_worker() -> None:
    _load_schedules_from_disk()
    _load_schedule_jobs_from_disk()
    t = threading.Thread(target=_scheduler_loop, daemon=True, name="bulk-snap-scheduler")
    t.start()


_start_scheduler_worker()


@app.route("/api/fetch_fluentd_logs", methods=["POST"])
def api_fetch_fluentd_logs():
    """API endpoint to fetch fluentd logs from PC and upload to filer with streaming logs.
    
    TODO: Refactor this to work as a proper background job:
    1. Change send_log() to write to job log file (job_log_path) instead of queue
    2. Update job status in _log_jobs at key points (completed, failed, aborted)
    3. Save job to LOG_JOBS_HISTORY_FILE when complete
    4. Parse filer_url from logs and update job info
    5. Parse file sizes and update files_collected list
    6. Instead of returning SSE Response, return JSON with {success: true, job_id: log_job_id, job_url: url_for('log_job_status')}
    7. Client should redirect to job page or show in modal instead of SSE streaming
    """
    from flask import Response
    import queue
    
    data = request.get_json()
    pc_ip = data.get("pc_ip", "").strip()
    bug_folder = data.get("bug_folder", "").strip()
    pc_user = data.get("pc_user", "nutanix").strip()
    pc_password = str(data.get("pc_password", "") or "").strip()
    filer_password = data.get("filer_password", "nutanix/4u").strip()
    if not filer_password:
        filer_password = "nutanix/4u"
    filer_ip = data.get("filer_ip", "10.46.1.165").strip()
    filer_user = data.get("filer_user", "nutanix").strip()
    filer_base_path = data.get("filer_base_path", "/home/nutanix/data/Bugs").strip()
    
    # Get filter selections
    # De-duplicate while preserving order to avoid duplicate chunk/service processing.
    def _unique_ordered(values):
        seen = set()
        out = []
        for item in values or []:
            norm = str(item).strip()
            if not norm or norm in seen:
                continue
            seen.add(norm)
            out.append(norm)
        return out

    fluentd_namespaces = _unique_ordered(data.get("fluentd_namespaces", []))
    microservice_services = _unique_ordered(data.get("microservice_services", []))
    logbay_services = _unique_ordered(data.get("logbay_services", []))
    pc_target_type = str(data.get("pc_target_type", "pc") or "pc").strip().lower()
    if pc_target_type not in {"pc", "pe"}:
        pc_target_type = "pc"
    # Defensive defaults so older/stale clients do not send wrong credentials.
    if pc_target_type == "pe":
        if not pc_password or pc_password == "nutanix/4u":
            pc_password = "RDMCluster.123"
    else:
        if not pc_password:
            pc_password = "nutanix/4u"
    if pc_target_type == "pe":
        # PE mode restrictions: disable Fluentd + Microservice and drop unsupported Logbay services.
        pe_blocked_logbay = {"epsilon", "nucalm", "domain_manager", "iam", "aplos"}
        fluentd_namespaces = []
        microservice_services = []
        logbay_services = [s for s in logbay_services if s not in pe_blocked_logbay]
    logbay_duration = data.get("logbay_duration", {})
    microservice_live_only = bool(data.get("microservice_live_only", False))
    logbay_collection_mode = str(data.get("logbay_collection_mode", "historical") or "historical").strip().lower()
    try:
        logbay_live_duration_minutes = int(data.get("logbay_live_duration_minutes", 30) or 30)
    except (TypeError, ValueError):
        logbay_live_duration_minutes = 30
    logbay_live_duration_minutes = max(1, min(240, logbay_live_duration_minutes))
    try:
        microservice_live_duration_minutes = int(data.get("microservice_live_duration_minutes", 30) or 30)
    except (TypeError, ValueError):
        microservice_live_duration_minutes = 30
    microservice_live_duration_minutes = max(1, min(240, microservice_live_duration_minutes))
    
    if not pc_ip:
        return jsonify({"success": False, "error": "PC IP is required"}), 400
    
    if not bug_folder:
        bug_folder = f"temp_{pc_ip}_{dt.datetime.now().strftime('%Y%m%d_%H%M%S')}"
    
    log_queue = queue.Queue()
    
    # Generate unique job ID
    log_job_id = f"log_fetch_{pc_ip}_{int(time.time())}"
    abort_event = threading.Event()
    job_log_path = _fetch_job_log_path(log_job_id)
    try:
        job_log_path.parent.mkdir(parents=True, exist_ok=True)
        job_log_path.touch(exist_ok=True)
    except Exception:
        app.logger.exception("Failed to initialize per-job log file for %s", log_job_id)
    
    def send_log(message, level="INFO"):
        """Helper to send log messages to SSE queue, logs_fetch.log, and per-job log file."""
        timestamp = dt.datetime.now().strftime("%H:%M:%S")
        log_queue.put({"timestamp": timestamp, "level": level, "message": message})
        try:
            with job_log_path.open("a", encoding="utf-8") as jf:
                jf.write(f"[{timestamp}] {level} {message}\n")
        except Exception:
            app.logger.exception("Failed writing per-job fetch log: %s", job_log_path)
        
        # Write to logs_fetch.log
        log_prefix = f"[fetch_fluentd_logs|{pc_ip}]"
        if level == "ERROR":
            LOGS_FETCH_LOGGER.error(f"{log_prefix} {message}")
        elif level == "WARNING":
            LOGS_FETCH_LOGGER.warning(f"{log_prefix} {message}")
        else:
            LOGS_FETCH_LOGGER.info(f"{log_prefix} {message}")

    def upload_path_to_filer(
        local_source,
        filer_target: str,
        *,
        label: str,
        is_directory: bool = False,
        retries: int = 3,
        mkdir_timeout: int = 30,
        upload_timeout: int = 600,
    ) -> bool:
        """
        Shared filer mkdir + rsync upload flow used by live/microservice/logbay.
        """
        send_log(
            f"{label}: filer auth user={filer_user}, password_set={'yes' if bool(filer_password) else 'no'}",
            "INFO",
        )
        send_log(f"{label}: ensuring filer directory exists: {filer_target}", "INFO")
        # Use the same plain SSH invocation pattern validated manually by user.
        ssh_opts = []
        mkdir_cmd = [
            "sshpass", "-p", filer_password,
            "ssh", *ssh_opts,
            f"{filer_user}@{filer_ip}",
            f"mkdir \"{filer_target}\"",
        ]
        send_log(f"{label}: mkdir command => {' '.join(mkdir_cmd)}", "INFO")

        mkdir_last_err = ""
        for attempt in range(1, retries + 1):
            try:
                normalized_target = str(filer_target).strip()
                mkdir_result = None
                if normalized_target.startswith("/"):
                    parts = [p for p in normalized_target.split("/") if p]
                    progressive = ""
                    for part in parts:
                        progressive += f"/{part}"
                        ensure_cmd = f"[ -d \"{progressive}\" ] || mkdir \"{progressive}\""
                        progressive_cmd = [
                            "sshpass", "-p", filer_password,
                            "ssh", *ssh_opts,
                            f"{filer_user}@{filer_ip}",
                            ensure_cmd,
                        ]
                        send_log(f"{label}: progressive mkdir command => {' '.join(progressive_cmd)}", "INFO")
                        mkdir_result = subprocess.run(progressive_cmd, capture_output=True, text=True, timeout=mkdir_timeout)
                        if mkdir_result.returncode != 0:
                            break
                else:
                    mkdir_result = subprocess.run(mkdir_cmd, capture_output=True, text=True, timeout=mkdir_timeout)

                if mkdir_result is not None and mkdir_result.returncode == 0:
                    send_log(f"{label}: filer directory ready: {filer_target}", "INFO")
                    break
                mkdir_last_err = ((mkdir_result.stderr if mkdir_result else "") or (mkdir_result.stdout if mkdir_result else "") or "").strip()
                send_log(f"⚠️ {label}: filer mkdir attempt {attempt}/{retries} failed: {mkdir_last_err[:220]}", "WARNING")
            except subprocess.TimeoutExpired:
                mkdir_last_err = "ssh mkdir timed out"
                send_log(f"⚠️ {label}: filer mkdir attempt {attempt}/{retries} timed out", "WARNING")
            if attempt == retries:
                send_log(f"❌ {label}: failed to create filer directory after retries: {mkdir_last_err[:300]}", "ERROR")
                return False
            time.sleep(2)

        source_arg = str(local_source)
        upload_last_err = ""
        for attempt in range(1, retries + 1):
            try:
                scp_cmd = ["sshpass", "-p", filer_password, "scp"]
                if is_directory:
                    scp_cmd.append("-r")
                    # Copy directory contents (not top directory) to avoid nested duplicate folder.
                    scp_source = f"{source_arg.rstrip('/')}/."
                else:
                    scp_source = source_arg
                scp_cmd.extend([scp_source, f"{filer_user}@{filer_ip}:{filer_target}/"])
                send_log(f"{label}: upload command => {' '.join(scp_cmd)}", "INFO")

                scp_result = subprocess.run(scp_cmd, capture_output=True, text=True, timeout=upload_timeout)
                if scp_result.returncode == 0:
                    # Harden success criteria: confirm uploaded path exists on filer.
                    if is_directory:
                        verify_cmd = [
                            "sshpass", "-p", filer_password,
                            "ssh",
                            f"{filer_user}@{filer_ip}",
                            f"test -d \"{filer_target}\"",
                        ]
                    else:
                        uploaded_name = Path(source_arg).name
                        verify_cmd = [
                            "sshpass", "-p", filer_password,
                            "ssh",
                            f"{filer_user}@{filer_ip}",
                            f"test -f \"{filer_target}/{uploaded_name}\"",
                        ]
                    verify_result = subprocess.run(
                        verify_cmd,
                        capture_output=True,
                        text=True,
                        timeout=min(mkdir_timeout, 30),
                    )
                    if verify_result.returncode == 0:
                        send_log(f"{label}: scp upload succeeded", "SUCCESS")
                        return True
                    upload_last_err = (
                        f"post-upload verification failed for target {filer_target}"
                    )
                    send_log(f"⚠️ {label}: {upload_last_err}", "WARNING")
                upload_last_err = (scp_result.stderr or scp_result.stdout or "").strip()
                send_log(f"⚠️ {label}: upload attempt {attempt}/{retries} failed: {upload_last_err[:220]}", "WARNING")
            except subprocess.TimeoutExpired:
                upload_last_err = "scp upload timed out"
                send_log(f"⚠️ {label}: upload attempt {attempt}/{retries} timed out", "WARNING")
            if attempt == retries:
                send_log(f"❌ {label}: upload failed after retries: {upload_last_err[:300]}", "ERROR")
                return False
            time.sleep(2)

        return False

    def run_microservice_live_collection() -> bool:
        """Run live microservice log streaming script for selected services."""
        selected = [s for s in microservice_services if s in {"epsilon", "calm", "policy", "scheduler"}]
        if not selected:
            send_log("No valid microservice services selected for live-only collection", "ERROR")
            return False

        script_path = PROJECT_DIR / "collect_microservice_live_logs.sh"
        if not script_path.exists():
            send_log(
                f"Required project-local script not found: {script_path}",
                "ERROR",
            )
            return False

        # Check/create kubeconfig in project directory
        kubeconfig_dir = PROJECT_DIR / "kubeconfigs"
        kubeconfig_path = kubeconfig_dir / f"{pc_ip}_kubeconfig"
        
        if not kubeconfig_path.exists():
            send_log(f"Kubeconfig not found at {kubeconfig_path}, fetching from PC...", "INFO")
            kubeconfig_dir.mkdir(parents=True, exist_ok=True)
            
            # Fetch kubeconfig from PC
            fetch_cmd = [
                "sshpass", "-p", pc_password,
                "ssh",
                "-o", "StrictHostKeyChecking=no",
                "-o", "UserKnownHostsFile=/dev/null",
                "-o", "LogLevel=ERROR",
                "-o", "ConnectTimeout=10",
                f"{pc_user}@{pc_ip}",
                "/usr/local/nutanix/cluster/bin/mspctl cls kubeconfig nc"
            ]
            
            try:
                send_log(f"Fetching via SSH: {pc_user}@{pc_ip}", "INFO")
                result = subprocess.run(
                    fetch_cmd,
                    capture_output=True,
                    text=True,
                    timeout=60
                )
                if result.returncode == 0 and result.stdout.strip():
                    kubeconfig_path.write_text(result.stdout)
                    send_log(f"✓ Kubeconfig fetched and saved to {kubeconfig_path}", "SUCCESS")
                else:
                    stderr_msg = (result.stderr or "").strip()
                    stdout_msg = (result.stdout or "").strip()
                    send_log(f"Failed to fetch kubeconfig (exit code: {result.returncode})", "ERROR")
                    if stderr_msg:
                        send_log(f"  stderr: {stderr_msg[:500]}", "ERROR")
                    if stdout_msg:
                        send_log(f"  stdout: {stdout_msg[:500]}", "ERROR")
                    return False
            except subprocess.TimeoutExpired:
                send_log("Timeout while fetching kubeconfig from PC (60s)", "ERROR")
                return False
            except FileNotFoundError as e:
                send_log(f"Command not found - is sshpass installed?: {e}", "ERROR")
                return False
            except Exception as e:
                send_log(f"Error fetching kubeconfig: {type(e).__name__}: {e}", "ERROR")
                APP_LOGGER.exception("Kubeconfig fetch exception")
                return False

        duration_seconds = int(microservice_live_duration_minutes) * 60
        live_cmd = [
            "bash",
            str(script_path),
            "-k",
            str(kubeconfig_path),
            "-s",
            ",".join(selected),
            "-d",
            str(duration_seconds),
        ]

        send_log("=" * 80, "INFO")
        send_log("Live mode: running microservice live streaming", "INFO")
        send_log(
            f"Starting live microservice streaming for {microservice_live_duration_minutes} minute(s): {', '.join(selected)}",
            "INFO",
        )
        send_log(f"Using kubeconfig: {kubeconfig_path}", "INFO")
        send_log("Caution: live collection may increase CPU usage; keep selected services minimal", "WARNING")
        send_log(f"Live logs will be uploaded to filer path: {filer_base_path}/{bug_folder}/microservice_live_logs", "INFO")

        def upload_live_output_to_filer(local_output_dir: Path) -> bool:
            """Upload collected live log directory directly to filer (no archive/tar)."""
            if not local_output_dir.exists() or not local_output_dir.is_dir():
                send_log(f"❌ Live output directory not found for upload: {local_output_dir}", "ERROR")
                return False

            filer_target = f"{filer_base_path}/{bug_folder}/microservice_live_logs"
            send_log("=" * 80, "INFO")
            send_log("Uploading live logs to filer (direct folder sync, no tar)...", "INFO")
            send_log(f"Local source: {local_output_dir}", "INFO")
            send_log(f"Remote target: {filer_user}@{filer_ip}:{filer_target}/", "INFO")
            ok = upload_path_to_filer(
                local_output_dir,
                filer_target,
                label="Live logs",
                is_directory=True,
                retries=3,
                mkdir_timeout=120,
                upload_timeout=1800,
            )
            if not ok:
                return False

            send_log("✅ Live logs uploaded to filer successfully", "SUCCESS")
            send_log(f"Filer path: {filer_target}/", "INFO")
            with _log_jobs_lock:
                if log_job_id in _log_jobs:
                    _log_jobs[log_job_id]["filer_url"] = f"{filer_target}/"
            return True

        process = subprocess.Popen(
            live_cmd,
            cwd=str(PROJECT_DIR),
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            bufsize=1,
        )
        with _log_jobs_lock:
            if log_job_id in _log_jobs:
                _log_jobs[log_job_id]["process"] = process
        live_output_dir: Path | None = None

        for line in iter(process.stdout.readline, ""):
            if abort_event.is_set():
                send_log("⚠️  Abort requested by user", "WARNING")
                process.terminate()
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    process.kill()
                send_log("❌ Live microservice collection aborted", "ERROR")
                return False

            clean_line = line.rstrip()
            if not clean_line:
                continue
            if "ERROR" in clean_line or clean_line.startswith("[ERROR]"):
                level = "ERROR"
            elif "WARN" in clean_line or clean_line.startswith("[WARN]"):
                level = "WARNING"
            elif "SUCCESS" in clean_line or clean_line.startswith("✓"):
                level = "SUCCESS"
            else:
                level = "INFO"
            send_log(clean_line, level)

            out_match = re.search(r"(?:Output directory:|Output:)\s*(\S+)", clean_line)
            if out_match:
                out_dir_name = out_match.group(1).strip()
                out_path = Path(out_dir_name)
                if not out_path.is_absolute():
                    out_path = (PROJECT_DIR / out_path).resolve()
                live_output_dir = out_path

            if "No live streams started." in clean_line:
                send_log(
                    "❌ Live microservice collection could not start any streams. Check kubeconfig and selected services.",
                    "ERROR",
                )
                return False

        process.wait()
        if process.returncode == 0 and not abort_event.is_set():
            if live_output_dir is None:
                discovered = sorted(PROJECT_DIR.glob("microservice-live-logs_*"), key=lambda p: p.stat().st_mtime, reverse=True)
                if discovered:
                    live_output_dir = discovered[0]
            if live_output_dir is not None:
                if not upload_live_output_to_filer(live_output_dir):
                    return False
            else:
                send_log("❌ Could not determine live output directory for filer upload", "ERROR")
                return False
            send_log("✅ Live microservice collection completed successfully", "SUCCESS")
            return True

        if not abort_event.is_set():
            send_log(f"❌ Live microservice collection exited with code {process.returncode}", "ERROR")
        return False

    def run_logbay_live_collection() -> bool:
        """Stream selected logbay-tag logs live from PC for a fixed duration."""
        def _resolve_live_kubeconfig() -> Path | None:
            """Get kubeconfig path, auto-fetching from PC if not present."""
            kubeconfig_dir = PROJECT_DIR / "kubeconfigs"
            kubeconfig_path = kubeconfig_dir / f"{pc_ip}_kubeconfig"
            
            if kubeconfig_path.exists():
                return kubeconfig_path
            
            # Auto-fetch from PC if missing
            send_log(f"Kubeconfig not found at {kubeconfig_path}, fetching from PC...", "INFO")
            kubeconfig_dir.mkdir(parents=True, exist_ok=True)
            
            fetch_cmd = [
                "sshpass", "-p", pc_password,
                "ssh",
                "-o", "StrictHostKeyChecking=no",
                "-o", "UserKnownHostsFile=/dev/null",
                "-o", "LogLevel=ERROR",
                "-o", "ConnectTimeout=10",
                f"{pc_user}@{pc_ip}",
                "/usr/local/nutanix/cluster/bin/mspctl cls kubeconfig nc"
            ]
            
            try:
                result = subprocess.run(
                    fetch_cmd,
                    capture_output=True,
                    text=True,
                    timeout=60
                )
                if result.returncode == 0 and result.stdout.strip():
                    kubeconfig_path.write_text(result.stdout)
                    send_log(f"✓ Kubeconfig fetched and saved to {kubeconfig_path}", "SUCCESS")
                    return kubeconfig_path
                else:
                    send_log(
                        f"Failed to fetch kubeconfig from PC: {result.stderr or result.stdout}",
                        "ERROR"
                    )
                    return None
            except subprocess.TimeoutExpired:
                send_log("Timeout while fetching kubeconfig from PC", "ERROR")
                return None
            except Exception as e:
                send_log(f"Error fetching kubeconfig: {e}", "ERROR")
                return None

        # Map logbay tags to live sources:
        # - pc_file: tail file via SSH on PC
        # - k8s_label: stream kubectl logs by label selector
        # - k8s_name_contains: stream kubectl logs for pod names containing substring
        service_sources = {
            "aplos": [
                {"type": "pc_file", "path": "/home/nutanix/data/logs/aplos.out"},
            ],
            "cerebro": [
                {"type": "pc_file", "path": "/home/nutanix/data/logs/cerebro.out"},
            ],
            "idf": [
                {"type": "pc_file", "path": "/home/nutanix/data/logs/insights_data_interface.out"},
                {"type": "pc_file", "path": "/home/nutanix/data/logs/insights_server.out"},
            ],
            "nginx": [
                {"type": "pc_file", "path": "/home/nutanix/data/logs/nginx.log"},
                {"type": "pc_file", "path": "/home/nutanix/data/logs/nginx.err"},
            ],
            "iam": [
                {"type": "pc_file", "path": "/home/nutanix/data/logs/iam.out"},
                {"type": "k8s_name_contains", "namespace": "ntnx-base", "contains": "iam"},
            ],
            "msp": [
                {"type": "pc_file", "path": "/home/nutanix/data/logs/msp_controller.out"},
                {"type": "k8s_label", "namespace": "ntnx-base", "selector": "app=svcmgr"},
            ],
            # Broad CVM tag: stream representative core files.
            "cvm_logs": [
                {"type": "pc_file", "path": "/home/nutanix/data/logs/acropolis.out"},
                {"type": "pc_file", "path": "/home/nutanix/data/logs/stargate.out"},
                {"type": "pc_file", "path": "/home/nutanix/data/logs/genesis.out"},
                {"type": "pc_file", "path": "/home/nutanix/data/logs/prism_gateway.log"},
            ],
        }
        unsupported_live = {"epsilon", "nucalm", "domain_manager", "magneto", "ergon", "uhura"}
        selected = [s for s in logbay_services if s in service_sources or s in unsupported_live]
        if not selected:
            send_log("No valid logbay services selected for live collection", "ERROR")
            return False

        skipped = [s for s in selected if s in unsupported_live]
        selected_supported = [s for s in selected if s in service_sources]
        if skipped:
            send_log(
                f"Skipping unsupported logbay live services: {', '.join(skipped)}",
                "WARNING",
            )
        if not selected_supported:
            send_log("No supported logbay live services remain after filtering", "ERROR")
            return False

        duration_seconds = int(logbay_live_duration_minutes) * 60
        fluentd_grace_seconds = 120
        total_wait_seconds = duration_seconds + fluentd_grace_seconds
        run_name = f"logbay-live-logs_{dt.datetime.now().strftime('%Y%m%d_%H%M%S')}"
        local_output_dir = (PROJECT_DIR.parent / run_name).resolve()
        local_output_dir.mkdir(parents=True, exist_ok=True)

        send_log("=" * 80, "INFO")
        send_log("Live mode: running logbay live streaming", "INFO")
        send_log(
            f"Starting live logbay streaming for {logbay_live_duration_minutes} minute(s): {', '.join(selected_supported)}",
            "INFO",
        )
        send_log(f"Live logbay output directory: {local_output_dir}", "INFO")

        kubeconfig_path = _resolve_live_kubeconfig()
        if kubeconfig_path:
            send_log(f"Logbay live using kubeconfig: {kubeconfig_path}", "INFO")
        else:
            send_log(
                "Logbay live: kubeconfig not found. MSP/IAM kubectl-based streams will be skipped.",
                "WARNING",
            )

        proc_items: list[tuple[str, subprocess.Popen[Any], Any]] = []
        started_count = 0
        try:
            for service in selected_supported:
                service_dir = local_output_dir / service
                service_dir.mkdir(parents=True, exist_ok=True)
                for source in service_sources[service]:
                    src_type = source["type"]
                    if src_type == "pc_file":
                        remote_file = source["path"]
                        out_file = service_dir / Path(remote_file).name
                        # timeout bounds remote tail session; -n 0 means live-only new lines.
                        remote_cmd = (
                            f"timeout {duration_seconds}s bash -lc "
                            f"'test -f \"{remote_file}\" && tail -n 0 -F \"{remote_file}\"'"
                        )
                        cmd = [
                            "sshpass", "-p", pc_password,
                            "ssh", "-o", "StrictHostKeyChecking=no", "-o", "UserKnownHostsFile=/dev/null",
                            f"nutanix@{pc_ip}",
                            remote_cmd,
                        ]
                        fh = out_file.open("w", encoding="utf-8")
                        proc = subprocess.Popen(
                            cmd,
                            stdout=fh,
                            stderr=subprocess.STDOUT,
                            text=True,
                        )
                        proc_items.append((str(out_file), proc, fh))
                        started_count += 1
                        send_log(
                            f"Streaming {service}/{Path(remote_file).name} -> {run_name}/{service}/{Path(remote_file).name}",
                            "INFO",
                        )
                    elif src_type == "k8s_label":
                        if kubeconfig_path is None:
                            send_log(
                                f"Skipping {service} kubectl stream (no kubeconfig): selector={source['selector']}",
                                "WARNING",
                            )
                            continue
                        ns = source["namespace"]
                        selector = source["selector"]
                        out_file = service_dir / f"{service}_{selector.replace('=', '_')}.log"
                        cmd = [
                            "kubectl",
                            f"--kubeconfig={kubeconfig_path}",
                            "logs",
                            "-f",
                            "-n",
                            ns,
                            "-l",
                            selector,
                            "--all-containers=true",
                            "--prefix=true",
                            "--since=1s",
                        ]
                        fh = out_file.open("w", encoding="utf-8")
                        proc = subprocess.Popen(
                            cmd,
                            stdout=fh,
                            stderr=subprocess.STDOUT,
                            text=True,
                        )
                        proc_items.append((str(out_file), proc, fh))
                        started_count += 1
                        send_log(
                            f"Streaming {service} kubectl logs ({ns}, {selector}) -> {run_name}/{service}/{out_file.name}",
                            "INFO",
                        )
                    elif src_type == "k8s_name_contains":
                        if kubeconfig_path is None:
                            send_log(
                                f"Skipping {service} kubectl pod-name streams (no kubeconfig): contains={source['contains']}",
                                "WARNING",
                            )
                            continue
                        ns = source["namespace"]
                        contains = source["contains"]
                        pod_list_cmd = [
                            "kubectl",
                            f"--kubeconfig={kubeconfig_path}",
                            "get",
                            "pods",
                            "-n",
                            ns,
                            "-o",
                            "jsonpath={range .items[*]}{.metadata.name}{'\\n'}{end}",
                        ]
                        pod_result = subprocess.run(pod_list_cmd, capture_output=True, text=True, timeout=20)
                        if pod_result.returncode != 0:
                            send_log(
                                f"Failed to list pods for {service} in {ns}: {(pod_result.stderr or pod_result.stdout).strip()[:220]}",
                                "WARNING",
                            )
                            continue
                        matched_pods = [p.strip() for p in pod_result.stdout.splitlines() if contains.lower() in p.lower()]
                        if not matched_pods:
                            send_log(f"No pods matched '{contains}' in namespace {ns} for {service}", "WARNING")
                            continue
                        for pod_name in matched_pods:
                            out_file = service_dir / f"{service}_{pod_name}.log"
                            cmd = [
                                "kubectl",
                                f"--kubeconfig={kubeconfig_path}",
                                "logs",
                                "-f",
                                "-n",
                                ns,
                                pod_name,
                                "--all-containers=true",
                                "--prefix=true",
                                "--since=1s",
                            ]
                            fh = out_file.open("w", encoding="utf-8")
                            proc = subprocess.Popen(
                                cmd,
                                stdout=fh,
                                stderr=subprocess.STDOUT,
                                text=True,
                            )
                            proc_items.append((str(out_file), proc, fh))
                            started_count += 1
                            send_log(
                                f"Streaming {service} kubectl logs ({ns}/{pod_name}) -> {run_name}/{service}/{out_file.name}",
                                "INFO",
                            )

            if started_count <= 0:
                send_log("No live logbay streams were started.", "ERROR")
                return False
            send_log(f"Live streaming started for {started_count} file(s).", "INFO")
            send_log(f"Press Abort, or wait {duration_seconds}s.", "INFO")

            deadline = time.time() + duration_seconds
            while time.time() < deadline:
                if abort_event.is_set():
                    send_log("⚠️ Abort requested by user", "WARNING")
                    break
                time.sleep(1)
        finally:
            for _, p, _ in proc_items:
                if p.poll() is None:
                    p.terminate()
            for _, p, fh in proc_items:
                try:
                    p.wait(timeout=5)
                except Exception:
                    try:
                        p.kill()
                    except Exception:
                        pass
                try:
                    fh.close()
                except Exception:
                    pass

        if abort_event.is_set():
            send_log("❌ Live logbay collection aborted", "ERROR")
            return False

        filer_target = f"{filer_base_path}/{bug_folder}/logbay_live"
        send_log("=" * 80, "INFO")
        send_log("Uploading live logbay logs to filer (direct folder sync, no zip)...", "INFO")
        send_log(f"Local source: {local_output_dir}", "INFO")
        send_log(f"Remote target: {filer_user}@{filer_ip}:{filer_target}/", "INFO")
        ok = upload_path_to_filer(
            local_output_dir,
            filer_target,
            label="Logbay live logs",
            is_directory=True,
            retries=3,
            mkdir_timeout=120,
            upload_timeout=1800,
        )
        if not ok:
            return False

        send_log("✅ Live logbay logs uploaded to filer successfully", "SUCCESS")
        send_log(f"Filer path: {filer_target}/", "INFO")
        with _log_jobs_lock:
            if log_job_id in _log_jobs:
                _log_jobs[log_job_id]["filer_url"] = f"{filer_target}/"
        return True

    def run_fluentd_live_collection() -> bool:
        """Stream live fluentd logs for selected namespaces using latest folder mapping."""
        selected_namespaces = [ns.strip() for ns in fluentd_namespaces if str(ns).strip()]
        if not selected_namespaces:
            send_log("No fluentd namespaces selected for live collection", "ERROR")
            return False

        # Check/create kubeconfig in project directory
        kubeconfig_dir = PROJECT_DIR / "kubeconfigs"
        kubeconfig_path = kubeconfig_dir / f"{pc_ip}_kubeconfig"
        
        if not kubeconfig_path.exists():
            send_log(f"Kubeconfig not found at {kubeconfig_path}, fetching from PC...", "INFO")
            kubeconfig_dir.mkdir(parents=True, exist_ok=True)
            
            # Fetch kubeconfig from PC
            fetch_cmd = [
                "sshpass", "-p", pc_password,
                "ssh",
                "-o", "StrictHostKeyChecking=no",
                "-o", "UserKnownHostsFile=/dev/null",
                "-o", "LogLevel=ERROR",
                "-o", "ConnectTimeout=10",
                f"{pc_user}@{pc_ip}",
                "/usr/local/nutanix/cluster/bin/mspctl cls kubeconfig nc"
            ]
            
            try:
                result = subprocess.run(
                    fetch_cmd,
                    capture_output=True,
                    text=True,
                    timeout=60
                )
                if result.returncode == 0 and result.stdout.strip():
                    kubeconfig_path.write_text(result.stdout)
                    send_log(f"✓ Kubeconfig fetched and saved to {kubeconfig_path}", "SUCCESS")
                else:
                    send_log(
                        f"Failed to fetch kubeconfig from PC: {result.stderr or result.stdout}",
                        "ERROR"
                    )
                    return False
            except subprocess.TimeoutExpired:
                send_log("Timeout while fetching kubeconfig from PC", "ERROR")
                return False
            except Exception as e:
                send_log(f"Error fetching kubeconfig: {e}", "ERROR")
                return False

        fluentd_namespace = "ntnx-system"
        fluentd_base_dir = "/fluentd/data/logs"
        duration_seconds = int(logbay_live_duration_minutes) * 60
        fluentd_grace_seconds = 120
        total_wait_seconds = duration_seconds + fluentd_grace_seconds
        run_name = f"fluentd-live-logs_{dt.datetime.now().strftime('%Y%m%d_%H%M%S')}"
        local_output_dir = (PROJECT_DIR.parent / run_name).resolve()
        local_output_dir.mkdir(parents=True, exist_ok=True)

        send_log("=" * 80, "INFO")
        send_log("Live mode: running fluentd live streaming", "INFO")
        send_log(f"Using kubeconfig: {kubeconfig_path}", "INFO")
        send_log(
            f"Starting fluentd live streaming for {int(duration_seconds / 60)} minute(s): {', '.join(selected_namespaces)}",
            "INFO",
        )
        send_log(
            f"Applying extra fluentd grace window: +{int(fluentd_grace_seconds / 60)} minute(s) for delayed updates",
            "INFO",
        )
        send_log(f"Fluentd live output directory: {local_output_dir}", "INFO")

        fluentd_pod_cmd = [
            "kubectl",
            f"--kubeconfig={kubeconfig_path}",
            "get",
            "pods",
            "-n",
            fluentd_namespace,
            "--field-selector=status.phase=Running",
            "-o",
            "jsonpath={range .items[*]}{.metadata.name}{'\\n'}{end}",
        ]
        pod_result = subprocess.run(fluentd_pod_cmd, capture_output=True, text=True, timeout=20)
        if pod_result.returncode != 0:
            send_log(f"Failed to discover fluentd pod: {(pod_result.stderr or pod_result.stdout).strip()[:220]}", "ERROR")
            return False
        fluentd_pods = [p.strip() for p in pod_result.stdout.splitlines() if p.strip().startswith("fluentd-aggregator")]
        if not fluentd_pods:
            send_log("No running fluentd-aggregator pod found in ntnx-system", "ERROR")
            return False
        fluentd_pod = fluentd_pods[0]
        send_log(f"Using fluentd pod: {fluentd_namespace}/{fluentd_pod}", "INFO")

        proc_items: list[tuple[str, subprocess.Popen[Any], Any]] = []
        started_count = 0
        try:
            for ns in selected_namespaces:
                ns_dir = local_output_dir / ns
                ns_dir.mkdir(parents=True, exist_ok=True)
                pod_list_cmd = [
                    "kubectl",
                    f"--kubeconfig={kubeconfig_path}",
                    "get",
                    "pods",
                    "-n",
                    ns,
                    "--field-selector=status.phase=Running",
                    "-o",
                    "jsonpath={range .items[*]}{.metadata.name}{'|'}{range .spec.containers[*]}{.name}{','}{end}{'\\n'}{end}",
                ]
                pods_result = subprocess.run(pod_list_cmd, capture_output=True, text=True, timeout=30)
                if pods_result.returncode != 0:
                    send_log(f"Failed to list running pods in namespace {ns}: {(pods_result.stderr or pods_result.stdout).strip()[:220]}", "WARNING")
                    continue
                lines = [ln.strip() for ln in pods_result.stdout.splitlines() if ln.strip()]
                if not lines:
                    send_log(f"No running pods found in namespace {ns}", "INFO")
                    continue

                for line in lines:
                    if "|" not in line:
                        continue
                    pod_name, containers_csv = line.split("|", 1)
                    containers = [c.strip() for c in containers_csv.split(",") if c.strip()]
                    for container_name in containers:
                        pattern = f"{fluentd_base_dir}/kube.{ns}.{pod_name}.*.{container_name}.*"
                        latest_dir_cmd = [
                            "kubectl",
                            f"--kubeconfig={kubeconfig_path}",
                            "exec",
                            "-n",
                            fluentd_namespace,
                            fluentd_pod,
                            "-c",
                            "aggregator",
                            "--",
                            "sh",
                            "-lc",
                            f"ls -dt {pattern} 2>/dev/null | head -n 1",
                        ]
                        send_log(f"Latest dir cmd: {' '.join(latest_dir_cmd)}", "INFO")
                        latest_dir_res = subprocess.run(latest_dir_cmd, capture_output=True, text=True, timeout=20)
                        latest_dir = (latest_dir_res.stdout or "").strip()
                        send_log(f"Latest dir: {latest_dir}", "INFO")
                        if latest_dir_res.returncode != 0 or not latest_dir:
                            continue
                        send_log(f"Fluentd latest folder [{ns}/{pod_name}/{container_name}]: {latest_dir}", "INFO")
                        latest_log = latest_dir + "/file.log.log"
                        send_log(f"Latest log: {latest_log}", "INFO")
                        out_file = ns_dir / f"{pod_name}-{container_name}.log"
                        tail_cmd = [
                            "kubectl",
                            f"--kubeconfig={kubeconfig_path}",
                            "exec",
                            "-n",
                            fluentd_namespace,
                            fluentd_pod,
                            "-c",
                            "aggregator",
                            "--",
                            "tail",
                            "-n",
                            "0",
                            "-F",
                            latest_log,
                        ]
                        send_log(f"Tail cmd: {' '.join(tail_cmd)}", "INFO")
                        fh = out_file.open("a", encoding="utf-8")
                        proc = subprocess.Popen(
                            tail_cmd,
                            stdout=fh,
                            stderr=subprocess.STDOUT,
                            text=True,
                        )
                        send_log(f"Proc: {proc}", "INFO")
                        proc_items.append((str(out_file), proc, fh))
                        started_count += 1
                        send_log(
                            f"Streaming {ns}/{pod_name}/{container_name} -> {run_name}/{ns}/{out_file.name}",
                            "INFO",
                        )

            if started_count <= 0:
                send_log("No fluentd live streams were started. Check selected namespaces and fluentd folder matches.", "ERROR")
                return False
            send_log(f"Live streaming started for {started_count} file(s).", "INFO")
            send_log(f"Press Abort, or wait {total_wait_seconds}s (includes fluentd grace).", "INFO")

            deadline = time.time() + total_wait_seconds
            while time.time() < deadline:
                if abort_event.is_set():
                    send_log("⚠️ Abort requested by user", "WARNING")
                    break
                time.sleep(1)
        finally:
            for _, p, _ in proc_items:
                if p.poll() is None:
                    p.terminate()
            for _, p, fh in proc_items:
                try:
                    p.wait(timeout=5)
                except Exception:
                    try:
                        p.kill()
                    except Exception:
                        pass
                try:
                    fh.close()
                except Exception:
                    pass

        if abort_event.is_set():
            send_log("❌ Fluentd live collection aborted", "ERROR")
            return False

        filer_target = f"{filer_base_path}/{bug_folder}/fluentd_live"
        send_log("=" * 80, "INFO")
        send_log("Uploading fluentd live logs to filer (direct folder sync, no tar)...", "INFO")
        send_log(f"Local source: {local_output_dir}", "INFO")
        send_log(f"Remote target: {filer_user}@{filer_ip}:{filer_target}/", "INFO")
        ok = upload_path_to_filer(
            local_output_dir,
            filer_target,
            label="Fluentd live logs",
            is_directory=True,
            retries=3,
            mkdir_timeout=120,
            upload_timeout=1800,
        )
        if not ok:
            return False

        send_log("✅ Fluentd live logs uploaded to filer successfully", "SUCCESS")
        send_log(f"Filer path: {filer_target}/", "INFO")
        with _log_jobs_lock:
            if log_job_id in _log_jobs:
                _log_jobs[log_job_id]["filer_url"] = f"{filer_target}/"
        return True
    
    def run_fetch_script():
        """Run the fetch_and_upload_fluentd_logs.sh script."""
        try:
            if logbay_collection_mode == "live":
                # In live mode we support combined selections in a single run:
                # - Fluentd live stream
                # - Microservice live stream
                # - Logbay live stream
                live_workers: list[tuple[str, Any]] = []
                live_results: dict[str, bool] = {}
                results_lock = threading.Lock()

                if fluentd_namespaces:
                    live_workers.append(("fluentd", run_fluentd_live_collection))
                if microservice_services:
                    live_workers.append(("microservice", run_microservice_live_collection))
                if logbay_services:
                    live_workers.append(("logbay", run_logbay_live_collection))

                ran_any_live = len(live_workers) > 0
                combined_live_ok = True

                if ran_any_live:
                    send_log(
                        "Live mode: launching selected collectors in parallel: "
                        + ", ".join(name for name, _ in live_workers),
                        "INFO",
                    )

                    def _run_live_worker(name: str, worker_fn):
                        ok = False
                        try:
                            ok = bool(worker_fn())
                        except Exception:
                            APP_LOGGER.exception("Live collector %s crashed", name)
                            send_log(f"❌ Live collector failed with exception: {name}", "ERROR")
                            ok = False
                        finally:
                            with results_lock:
                                live_results[name] = ok

                    threads: list[threading.Thread] = []
                    for name, fn in live_workers:
                        t = threading.Thread(
                            target=_run_live_worker,
                            args=(name, fn),
                            daemon=True,
                            name=f"live-{name}-{log_job_id}",
                        )
                        threads.append(t)
                        t.start()

                    for t in threads:
                        t.join()

                    with results_lock:
                        if live_results:
                            combined_live_ok = all(live_results.values())

                if not ran_any_live:
                    send_log(
                        "Live mode selected, but no live-capable section selected. Choose Fluentd and/or Microservice and/or Logbay services.",
                        "ERROR",
                    )
                    combined_live_ok = False

                with _log_jobs_lock:
                    if log_job_id in _log_jobs:
                        _log_jobs[log_job_id]["status"] = (
                            "aborted" if abort_event.is_set() else ("completed" if combined_live_ok else "failed")
                        )
                        _log_jobs[log_job_id]["end_time"] = dt.datetime.now().isoformat()
                return

            # Historical mode shortcut:
            # If no Fluentd namespaces are selected, skip the Fluentd script entirely
            # (which requires kubeconfig bootstrap) and run optional collectors directly.
            if not fluentd_namespaces:
                send_log(f"Starting log fetch for PC: {pc_ip}", "INFO")
                send_log(f"Bug folder: {bug_folder}", "INFO")
                send_log("=" * 80, "INFO")
                send_log(
                    "No fluentd namespaces selected - skipping Fluentd script and kubeconfig bootstrap.",
                    "INFO",
                )

                if microservice_services and not abort_event.is_set():
                    send_log("=" * 80, "INFO")
                    send_log("Starting microservice-level log collection...", "INFO")
                    run_microservice_collection()

                if logbay_services and not abort_event.is_set():
                    send_log("=" * 80, "INFO")
                    send_log("Starting Logbay collection...", "INFO")
                    run_logbay_collection()
                else:
                    # No logbay path invoked: mark completion here.
                    with _log_jobs_lock:
                        if log_job_id in _log_jobs:
                            _log_jobs[log_job_id]["status"] = (
                                "aborted" if abort_event.is_set() else "completed"
                            )
                            _log_jobs[log_job_id]["end_time"] = dt.datetime.now().isoformat()
                return

            script_path = PROJECT_DIR / "fetch_and_upload_fluentd_logs.sh"
            
            if not script_path.exists():
                send_log(f"Script not found: {script_path}", "ERROR")
                send_log("END", "INFO")
                return
            
            send_log(f"Starting log fetch for PC: {pc_ip}", "INFO")
            send_log(f"Bug folder: {bug_folder}", "INFO")
            send_log("=" * 80, "INFO")
            
            # Build command
            cmd = [
                "bash",
                str(script_path),
                pc_ip,
                pc_password,
                bug_folder
            ]
            
            # Run the script
            env = os.environ.copy()
            env["FILER_PASSWORD"] = filer_password
            env["FILER_HOST"] = filer_ip  # Script expects FILER_HOST
            env["FILER_USER"] = filer_user
            env["FILER_BASE_PATH"] = filer_base_path
            # Don't use subfolder - upload directly to bug folder
            # env["FLUENTD_SUBFOLDER"] = "fluentd"

            # Pass global historical duration window for Fluentd file-level filtering.
            # This applies only to historical mode (live mode bypasses this script).
            try:
                if logbay_duration.get("type") == "custom":
                    from_date = str(logbay_duration.get("from_date") or "").strip()
                    from_time = str(logbay_duration.get("from_time") or "09:00").strip() or "09:00"
                    hours = int(logbay_duration.get("duration_hours", 24) or 24)
                    start_dt = dt.datetime.strptime(f"{from_date} {from_time}:00", "%Y-%m-%d %H:%M:%S")
                    end_dt = start_dt + dt.timedelta(hours=max(1, hours))
                    env["FLUENTD_TIME_FILTER_TYPE"] = "custom"
                    env["FLUENTD_TIME_FROM_EPOCH"] = str(int(start_dt.timestamp()))
                    env["FLUENTD_TIME_TO_EPOCH"] = str(int(end_dt.timestamp()))
                    env["FLUENTD_TIME_FROM_TS"] = start_dt.strftime("%Y%m%d%H%M%S")
                    env["FLUENTD_TIME_TO_TS"] = end_dt.strftime("%Y%m%d%H%M%S")
                else:
                    hours = int(logbay_duration.get("hours", 24) or 24)
                    end_dt = dt.datetime.now()
                    start_dt = end_dt - dt.timedelta(hours=max(1, hours))
                    env["FLUENTD_TIME_FILTER_TYPE"] = "recent"
                    env["FLUENTD_TIME_FROM_EPOCH"] = str(int(start_dt.timestamp()))
                    env["FLUENTD_TIME_TO_EPOCH"] = str(int(end_dt.timestamp()))
                    env["FLUENTD_TIME_FROM_TS"] = start_dt.strftime("%Y%m%d%H%M%S")
                    env["FLUENTD_TIME_TO_TS"] = end_dt.strftime("%Y%m%d%H%M%S")
            except Exception:
                # If duration parsing fails, script falls back to no time filtering.
                APP_LOGGER.exception("Failed to set FLUENTD time filter env; continuing without strict filter")
            
            # Pass selected namespaces if any are specified
            if fluentd_namespaces:
                env["FLUENTD_NAMESPACES"] = ",".join(fluentd_namespaces)
                send_log(f"Selected namespaces: {', '.join(fluentd_namespaces)}", "INFO")
            else:
                # No namespaces selected - signal to skip fluentd compression
                env["FLUENTD_NAMESPACES"] = "NONE"
                send_log("No fluentd namespaces selected - skipping fluentd log collection", "INFO")
            
            process = subprocess.Popen(
                cmd,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
                bufsize=1,
                env=env
            )
            
            # Store process for abort functionality
            with _log_jobs_lock:
                _log_jobs[log_job_id]["process"] = process
            
            # Stream output
            for line in iter(process.stdout.readline, ''):
                # Check for abort signal
                if abort_event.is_set():
                    send_log("⚠️  Abort requested by user", "WARNING")
                    process.terminate()
                    try:
                        process.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        process.kill()
                    send_log("❌ Job aborted", "ERROR")
                    break
                
                if line:
                    clean_line = line.rstrip()
                    
                    # Determine log level based on content
                    if "ERROR" in clean_line or "✗" in clean_line or "Failed" in clean_line:
                        level = "ERROR"
                    elif "WARNING" in clean_line or "⚠" in clean_line:
                        level = "WARNING"
                    elif "SUCCESS" in clean_line or "✓" in clean_line:
                        level = "SUCCESS"
                    else:
                        level = "INFO"
                    
                    send_log(clean_line, level)
            
            if not abort_event.is_set():
                process.wait()
            
            if abort_event.is_set():
                # Job was aborted
                with _log_jobs_lock:
                    if log_job_id in _log_jobs:
                        _log_jobs[log_job_id]["status"] = "aborted"
                        _log_jobs[log_job_id]["end_time"] = dt.datetime.now().isoformat()
            elif process.returncode == 0:
                send_log("=" * 80, "INFO")
                send_log("✅ Fluentd log fetch completed successfully!", "SUCCESS")

                # Run microservice-level collection if services are selected
                if microservice_services and not abort_event.is_set():
                    send_log("=" * 80, "INFO")
                    send_log("Starting microservice-level log collection...", "INFO")
                    run_microservice_collection()
                
                # Run logbay collection if services are selected
                if logbay_services and not abort_event.is_set():
                    send_log("=" * 80, "INFO")
                    send_log("Starting Logbay collection...", "INFO")
                    run_logbay_collection()
                
                # Mark job as completed (if logbay not selected or also completed)
                if not logbay_services or abort_event.is_set():
                    with _log_jobs_lock:
                        if log_job_id in _log_jobs:
                            _log_jobs[log_job_id]["status"] = "completed"
                            _log_jobs[log_job_id]["end_time"] = dt.datetime.now().isoformat()
            else:
                send_log("=" * 80, "INFO")
                send_log(f"❌ Script exited with code {process.returncode}", "ERROR")
                # Mark job as failed
                with _log_jobs_lock:
                    if log_job_id in _log_jobs:
                        _log_jobs[log_job_id]["status"] = "failed"
                        _log_jobs[log_job_id]["end_time"] = dt.datetime.now().isoformat()
            
        except Exception as e:
            send_log(f"Exception during log fetch: {str(e)}", "ERROR")
            APP_LOGGER.exception("Error in fetch_fluentd_logs")
            # Mark job as failed
            with _log_jobs_lock:
                if log_job_id in _log_jobs:
                    _log_jobs[log_job_id]["status"] = "failed"
                    _log_jobs[log_job_id]["end_time"] = dt.datetime.now().isoformat()
        finally:
            # Save job to history and clean up
            with _log_jobs_lock:
                if log_job_id in _log_jobs:
                    job_record = _log_jobs[log_job_id].copy()
                    
                    # Calculate duration if not aborted
                    if job_record.get("end_time") and job_record.get("start_time"):
                        try:
                            start = dt.datetime.fromisoformat(job_record["start_time"])
                            end = dt.datetime.fromisoformat(job_record["end_time"])
                            job_record["duration_sec"] = (end - start).total_seconds()
                        except:
                            pass
                    
                    # Remove process reference (not serializable)
                    job_record.pop("process", None)
                    job_record.pop("thread", None)
                    job_record.pop("abort_event", None)
                    
                    # Save to history
                    append_record(LOG_JOBS_HISTORY_FILE, job_record)
                    
                    # Remove from active jobs
                    _log_jobs.pop(log_job_id, None)
            
            send_log("END", "INFO")
    
    def run_microservice_collection():
        """Collect selected microservice logs (*.log*) by dynamic pod discovery."""
        global uploaded_microservice_files
        uploaded_microservice_files = ""  # Reset at start of new collection
        
        pc_kube_prefix = (
            'KUBE_ARG=""; '
            'for kc in "nc_kubecconfig" "/home/nutanix/nc_kubecconfig" "$HOME/kube/ss_kube" "$HOME/kube/si_kube"; do '
            'if [ -f "$kc" ]; then KUBE_ARG="--kubeconfig=$kc"; break; fi; '
            'done; '
            'if [ -z "$KUBE_ARG" ] && [ -x "/usr/local/nutanix/cluster/bin/mspctl" ]; then '
            'TMP_KC="/tmp/nc_kubecconfig_auto"; '
            '/usr/local/nutanix/cluster/bin/mspctl cls kubeconfig nc > "$TMP_KC" 2>/dev/null || true; '
            'if [ -s "$TMP_KC" ]; then KUBE_ARG="--kubeconfig=$TMP_KC"; fi; '
            'fi; '
            '[ -n "$KUBE_ARG" ] || { echo "NO_VALID_KUBECONFIG"; exit 42; }; '
        )
        service_specs = {
            "epsilon": {
                "namespace": "ntnx-ncm-common",
                "pod_prefix": "ncm-epsilon",
                "log_dir": "/home/epsilon/log",
            },
            "calm": {
                "namespace": "ntnx-ncm-self-service",
                "pod_prefix": "ncm-calm",
                "log_dir": "/home/calm/log",
            },
            "policy": {
                "namespace": "ntnx-ncm-self-service",
                "pod_prefix": "ncm-policy",
                "log_dir": "/home/policy/log",
            },
            "scheduler": {
                "namespace": "ntnx-ncm-self-service",
                "pod_prefix": "ncm-scheduler",
                "log_dir": "/home/epsilon/log",
            },
        }

        selected = [s for s in microservice_services if s in service_specs]
        if not selected:
            send_log("No valid microservice services selected - skipping", "INFO")
            return

        ok_count = 0
        fail_count = 0
        send_log(
            f"Microservice collection: {len(selected)} service(s), only *.log* files will be copied",
            "INFO",
        )

        for idx, service in enumerate(selected, 1):
            if abort_event.is_set():
                send_log("⚠️  Microservice collection aborted", "WARNING")
                break

            spec = service_specs[service]
            namespace = spec["namespace"]
            pod_prefix = spec["pod_prefix"]
            log_dir = spec["log_dir"]
            ts = int(time.time())
            pod_archive_name = f"{service}_logs_{ts}.tar.gz"
            pod_archive_path = f"/tmp/{pod_archive_name}"
            pc_archive_path = f"/tmp/{pc_ip}_{pod_archive_name}"
            server_temp_dir = PROJECT_DIR / "temp_microservice" / f"{service}_{ts}"
            server_temp_dir.mkdir(parents=True, exist_ok=True)
            server_archive_path = server_temp_dir / pod_archive_name
            micro_substep_id = f"step8_microservice_{idx}"

            send_log("", "INFO")
            send_log(f"Microservice {idx}/{len(selected)}: {service}", "INFO")
            send_log(f"SUBSTEP_START: {micro_substep_id} Microservice: {service}", "INFO")
            send_log(
                f"Discovering pod in namespace={namespace} with prefix={pod_prefix}",
                "INFO",
            )
            send_log(f"SUBSTEP_UPDATE: {micro_substep_id} Discovering pod", "INFO")

            # Discover ALL pods matching the prefix (all replicas)
            discover_cmd = (
                f"{pc_kube_prefix}"
                f"kubectl $KUBE_ARG get pods -n {namespace} "
                "-o jsonpath='{range .items[*]}{.metadata.name}{\"\\n\"}{end}' "
                f"| grep '^{pod_prefix}'"
            )
            discover_ssh = [
                "sshpass", "-p", pc_password,
                "ssh", "-o", "StrictHostKeyChecking=no",
                "-o", "UserKnownHostsFile=/dev/null",
                f"nutanix@{pc_ip}",
                discover_cmd,
            ]
            pod_result = subprocess.run(discover_ssh, capture_output=True, text=True, timeout=40)
            pod_names = [line.strip() for line in (pod_result.stdout or "").strip().splitlines() if line.strip()]
            
            if pod_result.returncode != 0 or not pod_names:
                err_blob = ((pod_result.stdout or "") + " " + (pod_result.stderr or "")).strip()
                if "NO_VALID_KUBECONFIG" in err_blob:
                    send_log(
                        "❌ Could not discover pod: no usable kubeconfig on PC (checked nc_kubecconfig, ~/kube/*, and mspctl generation).",
                        "ERROR",
                    )
                send_log(
                    f"❌ Could not discover pods for {service}. stderr: {(pod_result.stderr or '').strip()[:240]}",
                    "ERROR",
                )
                send_log(f"SUBSTEP_COMPLETE: {micro_substep_id}", "INFO")
                fail_count += 1
                shutil.rmtree(server_temp_dir, ignore_errors=True)
                continue

            send_log(f"Discovered {len(pod_names)} pod(s): {', '.join(pod_names)}", "INFO")
            
            # Process each pod replica
            pod_success_count = 0
            for pod_idx, pod_name in enumerate(pod_names, 1):
                if abort_event.is_set():
                    send_log("⚠️  Microservice collection aborted", "WARNING")
                    break
                    
                send_log(f"Processing pod {pod_idx}/{len(pod_names)}: {pod_name}", "INFO")

                # Update archive names to include pod name (to avoid conflicts between replicas)
                pod_specific_archive = f"{service}_{pod_name}_logs_{ts}.tar.gz"
                pod_archive_path_specific = f"/tmp/{pod_specific_archive}"
                pc_archive_path_specific = f"/tmp/{pc_ip}_{pod_specific_archive}"
                server_archive_path_specific = server_temp_dir / pod_specific_archive

                # 1) Build tar.gz in pod with only *.log* files.
                # Note: tar exit codes: 0=success, 1=file changed during read (non-fatal), 2+=fatal error
                make_tar_cmd = (
                    f"{pc_kube_prefix}"
                    f"kubectl $KUBE_ARG exec -n {namespace} {pod_name} -- sh -c "
                    f"'if ! find \"{log_dir}\" -maxdepth 1 -type f -name \"*.log*\" -print -quit | grep -q .; then "
                    f"echo \"NO_LOG_FILES\"; exit 44; fi; "
                    f"find \"{log_dir}\" -maxdepth 1 -type f -name \"*.log*\" -print0 | "
                    f"tar --null -T - -czf \"{pod_archive_path_specific}\"; "
                    f"TAR_EXIT=$?; "
                    f"if [ $TAR_EXIT -eq 0 ] || [ $TAR_EXIT -eq 1 ]; then exit 0; else exit $TAR_EXIT; fi'"
                )
                make_tar_ssh = [
                    "sshpass", "-p", pc_password,
                    "ssh", "-o", "StrictHostKeyChecking=no",
                    "-o", "UserKnownHostsFile=/dev/null",
                    f"nutanix@{pc_ip}",
                    make_tar_cmd,
                ]
                make_tar_result = subprocess.run(make_tar_ssh, capture_output=True, text=True, timeout=120)
                if make_tar_result.returncode != 0:
                    out = (make_tar_result.stdout or "") + " " + (make_tar_result.stderr or "")
                    if "NO_LOG_FILES" in out:
                        send_log(f"⚠️  No *.log* files found in {pod_name}", "WARNING")
                    else:
                        send_log(
                            f"❌ Failed to create archive in {pod_name}: {out.strip()[:300]}",
                            "ERROR",
                        )
                    continue
                
                # Log if there were warnings (exit 1)
                out_text = (make_tar_result.stdout or "") + " " + (make_tar_result.stderr or "")
                if "file changed" in out_text.lower() or "file removed" in out_text.lower():
                    send_log(f"ℹ️  Archive created for {pod_name} (some files were modified during archiving - normal for active logs)", "INFO")

                # 2) Copy archive from pod to PC.
                pod_to_pc_cmd = (
                    f"{pc_kube_prefix}"
                    f"kubectl $KUBE_ARG cp -n {namespace} "
                    f"{pod_name}:{pod_archive_path_specific} {pc_archive_path_specific}"
                )
                pod_to_pc_ssh = [
                    "sshpass", "-p", pc_password,
                    "ssh", "-o", "StrictHostKeyChecking=no",
                    "-o", "UserKnownHostsFile=/dev/null",
                    f"nutanix@{pc_ip}",
                    pod_to_pc_cmd,
                ]
                pod_to_pc_result = subprocess.run(pod_to_pc_ssh, capture_output=True, text=True, timeout=120)
                if pod_to_pc_result.returncode != 0:
                    send_log(
                        f"❌ Failed to copy archive from {pod_name}: "
                        f"{((pod_to_pc_result.stderr or pod_to_pc_result.stdout) or '').strip()[:300]}",
                        "ERROR",
                    )
                    # Best-effort cleanup in pod
                    subprocess.run(
                        [
                            "sshpass", "-p", pc_password,
                            "ssh", "-o", "StrictHostKeyChecking=no",
                            "-o", "UserKnownHostsFile=/dev/null",
                            f"nutanix@{pc_ip}",
                            f"{pc_kube_prefix}kubectl $KUBE_ARG exec -n {namespace} {pod_name} -- sh -c 'rm -f \"{pod_archive_path_specific}\"'",
                        ],
                        capture_output=True,
                        text=True,
                        timeout=30,
                    )
                    continue

                # 3) Remove pod archive (best effort).
                subprocess.run(
                    [
                        "sshpass", "-p", pc_password,
                        "ssh", "-o", "StrictHostKeyChecking=no",
                        "-o", "UserKnownHostsFile=/dev/null",
                        f"nutanix@{pc_ip}",
                        f"{pc_kube_prefix}kubectl $KUBE_ARG exec -n {namespace} {pod_name} -- sh -c 'rm -f \"{pod_archive_path_specific}\"'",
                    ],
                    capture_output=True,
                    text=True,
                    timeout=30,
                )

                # 4) Copy archive from PC to local server.
                scp_cmd = [
                    "sshpass", "-p", pc_password,
                    "scp", "-o", "StrictHostKeyChecking=no",
                    f"nutanix@{pc_ip}:{pc_archive_path_specific}",
                    str(server_archive_path_specific),
                ]
                scp_result = subprocess.run(scp_cmd, capture_output=True, text=True, timeout=120)
                if scp_result.returncode != 0:
                    send_log(
                        f"❌ Failed to copy archive from PC for {pod_name}: "
                        f"{((scp_result.stderr or scp_result.stdout) or '').strip()[:300]}",
                        "ERROR",
                    )
                    # Best-effort cleanup on PC
                    subprocess.run(
                        [
                            "sshpass", "-p", pc_password,
                            "ssh", "-o", "StrictHostKeyChecking=no",
                            "-o", "UserKnownHostsFile=/dev/null",
                            f"nutanix@{pc_ip}",
                            f"rm -f {pc_archive_path_specific}",
                        ],
                        capture_output=True,
                        text=True,
                        timeout=30,
                    )
                    continue

                # 5) Remove temporary archive on PC.
                subprocess.run(
                    [
                        "sshpass", "-p", pc_password,
                        "ssh", "-o", "StrictHostKeyChecking=no",
                        "-o", "UserKnownHostsFile=/dev/null",
                        f"nutanix@{pc_ip}",
                        f"rm -f {pc_archive_path_specific}",
                    ],
                    capture_output=True,
                    text=True,
                    timeout=30,
                )

                # 6) Upload to filer.
                filer_target = f"{filer_base_path}/{bug_folder}/microservice_logs"
                if not upload_path_to_filer(
                    server_archive_path_specific,
                    filer_target,
                    label=f"Microservice {service} - {pod_name}",
                    is_directory=False,
                    retries=3,
                    mkdir_timeout=30,
                    upload_timeout=300,
                ):
                    continue

                size_mb = (server_archive_path_specific.stat().st_size / (1024 * 1024)) if server_archive_path_specific.exists() else 0.0
                send_log(
                    f"✅ Pod logs uploaded: {pod_specific_archive} ({size_mb:.2f} MB)",
                    "SUCCESS",
                )
                pod_success_count += 1
            
            # End of pod loop - update counters
            if pod_success_count > 0:
                ok_count += 1
                send_log(f"SUBSTEP_UPDATE: {micro_substep_id} Collected from {pod_success_count}/{len(pod_names)} pod(s)", "INFO")
            else:
                fail_count += 1
            
            shutil.rmtree(server_temp_dir, ignore_errors=True)
            send_log(f"SUBSTEP_COMPLETE: {micro_substep_id}", "INFO")

        send_log(
            f"Microservice collection summary: success={ok_count}, failed={fail_count}",
            "INFO" if fail_count == 0 else "WARNING",
        )
        
        # List uploaded files from filer
        if ok_count > 0:
            send_log("", "INFO")
            send_log("=" * 80, "INFO")
            send_log("Uploaded Microservice Log Files:", "INFO")
            send_log("=" * 80, "INFO")
            try:
                filer_microservice_path = f"{filer_base_path}/{bug_folder}/microservice_logs"
                list_cmd = f"ls -lh {filer_microservice_path}/*.tar.gz 2>/dev/null || echo 'NO_FILES'"
                list_ssh = [
                    "sshpass", "-p", filer_password,
                    "ssh", "-o", "StrictHostKeyChecking=no",
                    "-o", "UserKnownHostsFile=/dev/null",
                    f"{filer_user}@{filer_ip}",
                    list_cmd,
                ]
                list_result = subprocess.run(list_ssh, capture_output=True, text=True, timeout=30)
                if list_result.returncode == 0 and "NO_FILES" not in list_result.stdout:
                    files_output = list_result.stdout.strip()
                    send_log("Files on filer:", "INFO")
                    for line in files_output.splitlines():
                        if line.strip() and not line.startswith("total"):
                            send_log(f"  {line}", "INFO")
                    
                    # Also save to global for UI display (already declared at function start)
                    uploaded_microservice_files = files_output
                else:
                    send_log("Could not retrieve file list from filer", "WARNING")
            except Exception as e:
                send_log(f"Error listing files: {str(e)}", "WARNING")
            send_log("=" * 80, "INFO")

    def run_logbay_collection():
        """Run logbay collection on PC for selected services."""
        total_services = len(logbay_services)
        successful_collections = 0
        failed_collections = 0
        
        try:
            send_log("=" * 80, "INFO")
            send_log(f"Step 8/8: Logbay Collection ({total_services} service(s))", "INFO")
            send_log("=" * 80, "INFO")
            send_log("Note: Logbay uses SFTP to collect directly to this server (avoids PC disk space issues)", "INFO")
            send_log("Note: Using logbay --key_file_path for passwordless SFTP authentication", "INFO")
            
            # Build logbay command with password in ftp URL
            # Format: ftp://user:password@host/path
            from urllib.parse import quote
            # URL-encode the password to handle special characters
            encoded_password = quote(filer_password, safe='')
            filer_dest = f"ftp://{filer_user}:{encoded_password}@{filer_ip}/{filer_base_path}/{bug_folder}"
            
            # Default chunking for standard services.
            default_chunk_hours = 24
            heavy_chunk_services = {"msp", "cvm_logs", "csv_logs"}

            def _fmt_logbay_from(dt_obj):
                # Logbay format: 2025/12/16-09:00:00
                return dt_obj.strftime("%Y/%m/%d-%H:%M:%S")

            if logbay_duration.get('type') == 'recent':
                total_hours = int(logbay_duration.get('hours', 24) or 24)
                end_dt = dt.datetime.now()
                start_dt = end_dt - dt.timedelta(hours=total_hours)
                send_log(
                    f"Duration: Last {total_hours} hours (default chunk <= {default_chunk_hours}h; heavy services use 3h/6h)",
                    "INFO",
                )
            else:
                # Custom duration
                from_date = logbay_duration.get('from_date')
                from_time = logbay_duration.get('from_time', '09:00')
                total_hours = int(logbay_duration.get('duration_hours', 2) or 2)
                start_dt = dt.datetime.strptime(f"{from_date} {from_time}:00", "%Y-%m-%d %H:%M:%S")
                end_dt = start_dt + dt.timedelta(hours=total_hours)
                send_log(
                    f"Duration: From {_fmt_logbay_from(start_dt)}, +{total_hours} hours "
                    f"(default chunk <= {default_chunk_hours}h; heavy services use 3h/6h)",
                    "INFO",
                )

            def _service_chunk_hours(service_name: str, requested_hours: int) -> int:
                if service_name in heavy_chunk_services:
                    # More granular windows for heavier services.
                    return 6 if requested_hours > 24 else 3
                return default_chunk_hours

            def _build_duration_chunks(chunk_hours_cap: int):
                chunks = []
                cursor_dt = start_dt
                chunk_idx = 1
                while cursor_dt < end_dt:
                    next_dt = min(cursor_dt + dt.timedelta(hours=chunk_hours_cap), end_dt)
                    chunk_hours = max(1, int((next_dt - cursor_dt).total_seconds() // 3600))
                    from_datetime = _fmt_logbay_from(cursor_dt)
                    chunks.append(
                        {
                            "index": chunk_idx,
                            "hours": chunk_hours,
                            "from_datetime": from_datetime,
                            "duration_param": f"--from={from_datetime} --duration=+{chunk_hours}h",
                        }
                    )
                    chunk_idx += 1
                    cursor_dt = next_dt
                return chunks
            
            # Run logbay for each selected service
            for idx, service in enumerate(logbay_services, 1):
                # Check for abort
                if abort_event.is_set():
                    send_log("⚠️  Logbay collection aborted", "WARNING")
                    break
                
                send_log("", "INFO")
                send_log(f"Substep {idx}/{total_services}: Collecting {service} logs", "INFO")
                send_log(f"SUBSTEP_START: step8_logbay_{idx} Logbay: {service}", "INFO")
                send_log("-" * 80, "INFO")
                
                # Generate timestamp for custom filename
                import time
                timestamp_str = time.strftime("%Y%m%d_%H%M%S")
                custom_filename = f"{service}_logbay_{timestamp_str}"
                
                # Step 1: Collect logbay directly to Flask server via SFTP (avoids PC disk space issues)
                # Create temp directory on Flask server
                server_temp_dir = PROJECT_DIR / "temp_logbay" / timestamp_str
                server_temp_dir.mkdir(parents=True, exist_ok=True)
                
                # Get Flask server hostname (try to get actual hostname, fallback to IP)
                import socket
                try:
                    server_hostname = socket.gethostname()
                    # If hostname doesn't resolve or is localhost, try to get IP
                    if server_hostname in ('localhost', '127.0.0.1', 'localhost.localdomain'):
                        server_hostname = socket.gethostbyname(socket.gethostname())
                except:
                    server_hostname = 'localhost'
                
                # Get current user (Flask is running as this user)
                import getpass
                server_user = getpass.getuser()
                
                send_log(f"SUBSTEP_UPDATE: step8_logbay_{idx} Collecting logs via SFTP", "INFO")
                send_log(f"Collecting directly to server: {server_user}@{server_hostname}", "INFO")
                send_log(f"Note: Using SFTP to avoid PC disk space issues", "INFO")
                
                # SFTP URL format: sftp://user@host/absolute/path
                # Triple slash (///) for absolute path
                sftp_target = f"sftp://{server_user}@{server_hostname}///{server_temp_dir.absolute()}"
                
                # Setup SSH key for logbay SFTP authentication
                # Logbay supports --key_file_path argument for passwordless SFTP
                logbay_key_path = "/home/nutanix/.ssh/logbay_sftp_key"
                server_user = "mohan.as1"
                server_hostname = "mohan-as1.r8.ubvm.nutanix.com"
                
                send_log(f"Collecting logbay on PC: {service}", "INFO")
                service_chunk_cap = _service_chunk_hours(service, total_hours)
                duration_chunks = _build_duration_chunks(service_chunk_cap)
                send_log(
                    f"Service: {service}, chunk cap: {service_chunk_cap}h, chunks: {len(duration_chunks)}",
                    "INFO",
                )
                
                # Step 1: Generate SSH key on PC (via SSH)
                send_log("Step 1: Generating SSH key on PC...", "INFO")
                
                # Just generate the key on PC, don't try to install it from there
                generate_key_cmd = f"""
# Create .ssh directory if it doesn't exist
mkdir -p ~/.ssh
chmod 700 ~/.ssh

# Check if logbay SSH key exists
if [ ! -f {logbay_key_path} ]; then
    echo "Generating SSH key pair for logbay..."
    ssh-keygen -t rsa -b 2048 -f {logbay_key_path} -N '' -q
    chmod 600 {logbay_key_path}
    echo "✓ SSH key pair generated: {logbay_key_path}"
else
    echo "✓ SSH key already exists: {logbay_key_path}"
fi
"""
                
                ssh_setup_cmd = [
                    "sshpass", "-p", pc_password,
                    "ssh", "-o", "StrictHostKeyChecking=no",
                    "-o", "UserKnownHostsFile=/dev/null",
                    f"nutanix@{pc_ip}",
                    generate_key_cmd
                ]
                
                try:
                    setup_result = subprocess.run(
                        ssh_setup_cmd,
                        capture_output=True,
                        text=True,
                        timeout=30
                    )
                    if setup_result.stdout:
                        for line in setup_result.stdout.strip().split('\n'):
                            if line:
                                send_log(line, "INFO")
                except Exception as e:
                    send_log(f"⚠️  SSH key generation error: {e}", "WARNING")
                
                # Step 2: Copy public key from PC to Flask server (locally)
                send_log("Step 2: Copying public key from PC to local server...", "INFO")
                
                # SCP the public key from PC to Flask server (runs locally on Flask server)
                pubkey_local_path = f"/tmp/logbay_sftp_key_{int(time.time())}.pub"
                scp_cmd = [
                    "sshpass", "-p", pc_password,
                    "scp", "-o", "StrictHostKeyChecking=no",
                    f"nutanix@{pc_ip}:{logbay_key_path}.pub",
                    pubkey_local_path
                ]
                
                try:
                    scp_result = subprocess.run(scp_cmd, capture_output=True, text=True, timeout=15)
                    if scp_result.returncode == 0:
                        send_log(f"✓ Public key copied from PC to {pubkey_local_path}", "INFO")
                        
                        # Step 3: Install the key to authorized_keys (locally)
                        send_log("Step 3: Installing public key to authorized_keys...", "INFO")
                        
                        install_cmd = f"""
mkdir -p ~/.ssh
chmod 700 ~/.ssh
touch ~/.ssh/authorized_keys
chmod 600 ~/.ssh/authorized_keys

# Append public key if not already present
if ! grep -Fqf {pubkey_local_path} ~/.ssh/authorized_keys 2>/dev/null; then
    cat {pubkey_local_path} >> ~/.ssh/authorized_keys
    echo "✓ Public key installed to ~/.ssh/authorized_keys"
else
    echo "✓ Public key already in ~/.ssh/authorized_keys"
fi

# Clean up temp file
rm -f {pubkey_local_path}
"""
                        
                        install_result = subprocess.run(install_cmd, shell=True, capture_output=True, text=True, timeout=10)
                        if install_result.stdout:
                            for line in install_result.stdout.strip().split('\n'):
                                if line:
                                    send_log(line, "INFO")
                        
                        # Verify SSH key authentication works from PC
                        send_log("Step 4: Verifying SSH key authentication from PC...", "INFO")
                        verify_cmd = [
                            "sshpass", "-p", pc_password,
                            "ssh", "-o", "StrictHostKeyChecking=no",
                            "-o", "UserKnownHostsFile=/dev/null",
                            f"nutanix@{pc_ip}",
                            f"ssh -i {logbay_key_path} -o BatchMode=yes -o ConnectTimeout=5 -o StrictHostKeyChecking=no {server_user}@{server_hostname} 'echo Key authentication successful' 2>&1"
                        ]
                        
                        verify_result = subprocess.run(verify_cmd, capture_output=True, text=True, timeout=15)
                        if "successful" in verify_result.stdout:
                            send_log("✓ SSH key authentication verified", "INFO")
                        else:
                            send_log("⚠️  SSH key verification failed, but proceeding", "WARNING")
                            
                    else:
                        send_log(f"✗ Failed to copy public key from PC: {scp_result.stderr.strip()}", "ERROR")
                        
                except Exception as e:
                    send_log(f"⚠️  Key installation error: {e}", "WARNING")
                
                service_failed = False
                chunk_successes = 0
                chunk_failures = 0

                for chunk in duration_chunks:
                    chunk_num = chunk["index"]
                    chunk_hours = chunk["hours"]
                    chunk_from = chunk["from_datetime"]
                    duration_param = chunk["duration_param"]
                    chunk_label = f"chunk {chunk_num}/{len(duration_chunks)}"
                    custom_filename_chunk = (
                        f"{custom_filename}_part{chunk_num:02d}" if len(duration_chunks) > 1 else custom_filename
                    )

                    # Step 5: Run logbay collection
                    send_log(
                        f"Step 5: Running logbay collection ({chunk_label}, from={chunk_from}, +{chunk_hours}h)...",
                        "INFO",
                    )
                    send_log(
                        "Note: Verbose output suppressed, errors will be shown. Monitoring progress...",
                        "INFO",
                    )

                    # Keep snapshot of already existing archives so we can pick the newly generated one.
                    existing_archives = {p.name for p in server_temp_dir.glob("NTNX-Log-*.zip")}

                    # Logbay collection command (runs on PC)
                    logbay_collection_cmd = f"""
echo ""
echo "Starting logbay collection for {service} via SFTP..."
echo "Target: {sftp_target}"
echo "Using SSH key: {logbay_key_path}"
echo ""
echo "=== FULL LOGBAY COMMAND ==="
echo "~/ncc/bin/logbay collect -D={sftp_target} --key_file_path=\"{logbay_key_path}\" -t {service} -O run_all=true,msp_pod=true,msp_systemd=true,kubectl_cmds=true,persistent=true {duration_param}"
echo "==========================="
echo ""

# Run logbay with --key_file_path for passwordless SFTP authentication
~/ncc/bin/logbay collect -D={sftp_target} --key_file_path="{logbay_key_path}" -t {service} -O run_all=true,msp_pod=true,msp_systemd=true,kubectl_cmds=true,persistent=true {duration_param}
LOGBAY_EXIT_CODE=$?

# Check exit code
if [ $LOGBAY_EXIT_CODE -ne 0 ]; then
    echo "Error: Logbay command failed with exit code $LOGBAY_EXIT_CODE"
    exit 1
fi

echo "LOGBAY_SUCCESS:{custom_filename_chunk}.zip"
"""
                    
                    # Execute logbay via SSH
                    ssh_cmd = [
                        "sshpass", "-p", pc_password,
                        "ssh", "-o", "StrictHostKeyChecking=no",
                        "-o", "UserKnownHostsFile=/dev/null",
                        f"nutanix@{pc_ip}",
                        logbay_collection_cmd
                    ]
                    
                    process = subprocess.Popen(
                        ssh_cmd,
                        stdout=subprocess.PIPE,
                        stderr=subprocess.STDOUT,
                        text=True,
                        bufsize=1
                    )
                    
                    # Store process for abort
                    with _log_jobs_lock:
                        if log_job_id in _log_jobs:
                            _log_jobs[log_job_id]["process"] = process
                    
                    collection_success = False
                    
                    # Start a thread to monitor file size
                    import threading
                    stop_monitoring = threading.Event()
                    
                    def monitor_file_size():
                        """Poll the logbay file size and report progress."""
                        last_size = 0
                        no_change_count = 0

                        while not stop_monitoring.is_set() and process.poll() is None:
                            try:
                                zip_files = list(server_temp_dir.glob("NTNX-Log-*.zip"))
                                if zip_files:
                                    current_size = max(z.stat().st_size for z in zip_files)
                                    if current_size > 0:
                                        size_mb = current_size / (1024 * 1024)

                                        # Only report if size changed significantly (at least 1MB change or first report)
                                        if abs(current_size - last_size) > 1024 * 1024 or last_size == 0:
                                            send_log(f"📊 File size: {size_mb:.2f} MB", "INFO")
                                            last_size = current_size
                                            no_change_count = 0
                                        else:
                                            no_change_count += 1

                                            # If size hasn't changed for 30 seconds, show status
                                            if no_change_count >= 10:  # 10 checks * 3 sec = 30 sec
                                                send_log(f"📊 File size: {size_mb:.2f} MB (stable)", "INFO")
                                                no_change_count = 0
                            except Exception:
                                # Silently ignore monitoring errors
                                pass

                            # Wait 3 seconds between checks
                            stop_monitoring.wait(3)
                
                    # Start monitoring thread
                    monitor_thread = threading.Thread(target=monitor_file_size, daemon=True)
                    monitor_thread.start()

                    # Read output including errors and status
                    for line in iter(process.stdout.readline, ''):
                        # Check for abort
                        if abort_event.is_set():
                            stop_monitoring.set()
                            process.terminate()
                            try:
                                process.wait(timeout=5)
                            except subprocess.TimeoutExpired:
                                process.kill()
                            break

                        if line:
                            clean_line = line.rstrip()

                            # Capture success markers and errors
                            if "LOGBAY_SUCCESS:" in clean_line:
                                collection_success = True
                                send_log(f"✅ Logbay collected: {clean_line.split('LOGBAY_SUCCESS:')[1]}", "SUCCESS")
                                send_log(f"SUBSTEP_UPDATE: step8_logbay_{idx} Collection successful", "INFO")
                            elif "Archive Location:" in clean_line:
                                send_log(clean_line, "INFO")
                            elif "Total Collected Items:" in clean_line or "Total Unarchived Data Collected:" in clean_line:
                                send_log(clean_line, "INFO")
                            elif "Error:" in clean_line or "error" in clean_line.lower() or "failed" in clean_line.lower():
                                send_log(clean_line, "ERROR")
                            elif "Starting logbay" in clean_line or "Target:" in clean_line or "FULL LOGBAY COMMAND" in clean_line:
                                send_log(clean_line, "INFO")
                            elif "exit code" in clean_line.lower():
                                send_log(clean_line, "ERROR")
                            elif "Time period" in clean_line or "Creating a task" in clean_line or "task created" in clean_line:
                                send_log(clean_line, "INFO")
                            elif "Dispatched" in clean_line:
                                send_log(clean_line, "INFO")
                            # Skip verbose logbay progress messages and ANSI codes
                            elif any(skip_msg in clean_line.lower() for skip_msg in [
                                "collecting logs on individual",
                                "collecting logs from",
                                "nodes.",
                                "individual",
                                "collecting"
                            ]) or "[2K" in clean_line or "[1A" in clean_line or "[0m" in clean_line:
                                pass
                            elif clean_line.strip() and "=====" not in clean_line and not clean_line.startswith("["):
                                if len(clean_line.strip()) > 15 and " " in clean_line.strip():
                                    send_log(clean_line, "INFO")

                    # Stop monitoring and wait for thread
                    stop_monitoring.set()
                    monitor_thread.join(timeout=2)

                    process.wait()

                    # Step 2: Find the collected file on server and upload to Filer
                    if collection_success and process.returncode == 0:
                        try:
                            send_log(f"SUBSTEP_UPDATE: step8_logbay_{idx} Locating collected file", "INFO")
                            zip_files = list(server_temp_dir.glob("NTNX-Log-*.zip"))
                            new_zip_files = [z for z in zip_files if z.name not in existing_archives]

                            if not zip_files:
                                send_log(f"❌ No logbay zip file found in {server_temp_dir}", "ERROR")
                                send_log(f"Directory contents: {list(server_temp_dir.iterdir())}", "ERROR")
                                service_failed = True
                                chunk_failures += 1
                                continue

                            # Get the newest zip created by this chunk (fallback to overall newest).
                            logbay_file = (
                                max(new_zip_files, key=lambda p: p.stat().st_mtime)
                                if new_zip_files
                                else max(zip_files, key=lambda p: p.stat().st_mtime)
                            )

                            # Rename to chunked custom filename
                            server_file_path = server_temp_dir / f"{custom_filename_chunk}.zip"
                            logbay_file.rename(server_file_path)

                            # Verify file size
                            file_size = server_file_path.stat().st_size
                            file_size_mb = file_size / (1024 * 1024)

                            if file_size < 1024:  # Less than 1KB
                                send_log(f"❌ Collected file is too small ({file_size} bytes) - logbay likely failed", "ERROR")
                                send_log(f"Skipping upload for {service} ({chunk_label})", "WARNING")
                                service_failed = True
                                chunk_failures += 1
                                server_file_path.unlink(missing_ok=True)
                                continue

                            send_log(f"✅ File collected on server: {server_file_path.name} ({file_size_mb:.2f} MB)", "SUCCESS")

                            # Step 3: Upload from Server to Filer
                            send_log(f"SUBSTEP_UPDATE: step8_logbay_{idx} Uploading to filer", "INFO")
                            send_log(f"Uploading to filer ({chunk_label})...", "INFO")

                            filer_target = f"{filer_base_path}/{bug_folder}/logbay"
                            upload_ok = upload_path_to_filer(
                                server_file_path,
                                filer_target,
                                label=f"Logbay {service} {chunk_label}",
                                is_directory=False,
                                retries=3,
                                mkdir_timeout=30,
                                upload_timeout=300,
                            )

                            # Delete uploaded archive from server immediately
                            if server_file_path.exists():
                                server_file_path.unlink()
                                send_log("Deleted from server (saved disk space)", "INFO")

                            if upload_ok:
                                send_log(f"✅ Logbay uploaded to filer successfully ({chunk_label})", "SUCCESS")
                                chunk_successes += 1
                            else:
                                service_failed = True
                                chunk_failures += 1
                        except Exception as e:
                            send_log(f"❌ Error during download/upload: {str(e)}", "ERROR")
                            app.logger.exception(f"Logbay upload exception for {service}")
                            service_failed = True
                            chunk_failures += 1
                            # Cleanup on error
                            try:
                                if server_file_path and server_file_path.exists():
                                    server_file_path.unlink()
                            except Exception:
                                pass
                    else:
                        send_log(f"❌ Logbay collection for {service} failed ({chunk_label})", "ERROR")
                        service_failed = True
                        chunk_failures += 1

                    if abort_event.is_set():
                        service_failed = True
                        break

                send_log(
                    f"Service {service} chunks summary: success={chunk_successes}, failed={chunk_failures}",
                    "INFO",
                )
                send_log(f"SUBSTEP_UPDATE: step8_logbay_{idx} Cleaning up", "INFO")
                if server_temp_dir.exists():
                    shutil.rmtree(server_temp_dir, ignore_errors=True)
                    send_log("Deleted temporary server folder", "INFO")
                send_log(f"SUBSTEP_COMPLETE: step8_logbay_{idx}", "INFO")

                if service_failed or chunk_successes == 0:
                    failed_collections += 1
                else:
                    successful_collections += 1
            
            # Summary
            send_log("=" * 80, "INFO")
            if failed_collections == 0:
                send_log(f"✅ All logbay collections completed successfully! ({successful_collections}/{total_services})", "SUCCESS")
            elif successful_collections == 0:
                send_log(f"❌ All logbay collections failed! ({failed_collections}/{total_services})", "ERROR")
            else:
                send_log(f"⚠️  Logbay collections completed with errors: {successful_collections} succeeded, {failed_collections} failed", "WARNING")
            
            # Display filer link if logbay was successful
            if successful_collections > 0:
                send_log("", "INFO")
                send_log("🌐 Logs Location:", "INFO")
                filer_url = f"http://{filer_ip}/{filer_base_path.split('/')[-2]}/{filer_base_path.split('/')[-1]}/{bug_folder}"
                send_log(f"  {filer_url}/", "INFO")
                send_log("", "INFO")
            
            # Mark job as completed (logbay finished)
            final_status = "completed" if failed_collections == 0 else ("failed" if successful_collections == 0 else "completed")
            with _log_jobs_lock:
                if log_job_id in _log_jobs:
                    _log_jobs[log_job_id]["status"] = final_status
                    _log_jobs[log_job_id]["end_time"] = dt.datetime.now().isoformat()
            
        except Exception as e:
            send_log(f"Exception during logbay collection: {str(e)}", "ERROR")
            app.logger.exception("Error in logbay collection")
    
    # Start the fetch in background thread
    thread = threading.Thread(target=run_fetch_script, daemon=True)
    
    # Register job for abort functionality and tracking
    with _log_jobs_lock:
        _log_jobs[log_job_id] = {
            "job_id": log_job_id,
            "thread": thread,
            "abort_event": abort_event,
            "pc_ip": pc_ip,
            "bug_folder": bug_folder,
            "process": None,  # Will be set when subprocess starts
            "status": "running",
            "start_time": dt.datetime.now().isoformat(),
            "end_time": None,
            "log_path": str(job_log_path),
            "fluentd_namespaces": fluentd_namespaces,
            "microservice_services": microservice_services,
            "microservice_live_only": microservice_live_only,
            "microservice_live_duration_minutes": microservice_live_duration_minutes,
            "logbay_services": logbay_services,
            "total_size_bytes": 0,
            "files_collected": [],
            "filer_url": None
        }
    
    thread.start()
    
    def generate():
        """Generator for Server-Sent Events."""
        # Send job ID first
        yield f"data: {json.dumps({'type': 'job_id', 'job_id': log_job_id})}\n\n"
        
        while True:
            try:
                msg = log_queue.get(timeout=1)
                if msg["message"] == "END":
                    break
                yield f"data: {json.dumps(msg)}\n\n"
            except queue.Empty:
                yield f"data: {json.dumps({'ping': True})}\n\n"
    
    return Response(generate(), mimetype="text/event-stream")


@app.route("/api/abort_log_fetch", methods=["POST"])
def api_abort_log_fetch():
    """Abort a running log fetch job."""
    data = request.get_json()
    job_id = data.get("job_id")
    
    if not job_id:
        return jsonify({"success": False, "error": "job_id is required"}), 400
    
    with _log_jobs_lock:
        job = _log_jobs.get(job_id)
        if not job:
            return jsonify({"success": False, "error": "Job not found or already completed"}), 404
        
        # Set abort flag
        job["abort_event"].set()
        
        # Try to kill the process if it exists
        if job["process"]:
            try:
                job["process"].terminate()
            except Exception as e:
                app.logger.warning(f"Error terminating process: {e}")
    
    return jsonify({"success": True, "message": "Abort signal sent"})


@app.route("/api/get_uploaded_files", methods=["GET"])
def api_get_uploaded_files():
    """Get the list of uploaded microservice log files."""
    global uploaded_microservice_files
    
    if not uploaded_microservice_files:
        return jsonify({
            "success": False,
            "files": [],
            "message": "No files uploaded yet or list not available"
        })
    
    # Parse the ls -lh output into structured data
    files = []
    for line in uploaded_microservice_files.splitlines():
        line = line.strip()
        if not line or line.startswith("total"):
            continue
        
        # Parse ls -lh output: permissions user group size month day time filename
        parts = line.split()
        if len(parts) >= 9:
            files.append({
                "permissions": parts[0],
                "size": parts[4],
                "month": parts[5],
                "day": parts[6],
                "time": parts[7],
                "filename": parts[8]
            })
    
    return jsonify({
        "success": True,
        "files": files,
        "raw_output": uploaded_microservice_files
    })


@app.route("/api/start_power_ops", methods=["POST"])
def api_start_power_ops():
    """
    Start VM power on/off operations.
    
    Expected JSON payload:
    {
        "pc_ip": "10.46.117.165",
        "pc_user": "admin",
        "pc_password": "Nutanix.123",
        "power_action": "on",  // or "off"
        "vm_uuids": ["uuid1", "uuid2", ...],
        "concurrent_ops": 5,
        "check_interval": 5,
        "max_retries": 12
    }
    """
    payload = request.get_json(silent=True) or {}
    pc_ip = str(payload.get("pc_ip") or "").strip()
    pc_user = str(payload.get("pc_user") or "").strip()
    pc_password = str(payload.get("pc_password") or "")
    power_action = str(payload.get("power_action") or "on").strip().lower()
    vm_uuids = payload.get("vm_uuids", [])
    
    if not pc_ip or not pc_user or not pc_password:
        return jsonify({"ok": False, "message": "pc_ip, pc_user, and pc_password are required."}), 400
    
    if power_action not in ("on", "off"):
        return jsonify({"ok": False, "message": "power_action must be 'on' or 'off'."}), 400
    
    if not vm_uuids or not isinstance(vm_uuids, list):
        return jsonify({"ok": False, "message": "vm_uuids must be a non-empty list."}), 400
    
    try:
        concurrent_ops = int(payload.get("concurrent_ops", 5))
        check_interval = int(payload.get("check_interval", 5))
        max_retries = int(payload.get("max_retries", 12))
    except (TypeError, ValueError):
        return jsonify({"ok": False, "message": "Numeric parameters invalid."}), 400
    
    pc_key = _pc_host_key(pc_ip)
    
    # Check if there's already an active power job for this PC
    with runs_lock:
        for rid, rdict in runs.items():
            if (
                rdict.get("job_kind") == "power"
                and rdict.get("pc_host_key") == pc_key
                and rdict.get("status") in ("queued", "running")
            ):
                return jsonify({
                    "ok": False,
                    "message": f"A power job is already {rdict['status']} for this PC (run {rid}).",
                    "blocked_by_run_id": rid,
                    "job_url": url_for("job_status", run_id=rid, _external=True)
                }), 409
    
    # Create config
    try:
        config = PowerOpConfig(
            pc_host=pc_ip,
            pc_user=pc_user,
            pc_password=pc_password,
            power_action=power_action,
            vm_uuids=vm_uuids,
            concurrent_ops=max(1, min(concurrent_ops, 20)),
            check_interval=max(1, check_interval),
            max_retries=max(1, max_retries),
        )
    except ValueError as e:
        return jsonify({"ok": False, "message": str(e)}), 400
    
    # Queue the job
    run_id = str(uuid.uuid4())
    log_file = _power_log_path(run_id)
    
    run_record = {
        "run_id": run_id,
        "job_kind": "power",
        "pc_host_key": pc_key,
        "status": "queued",
        "queued_at": dt.datetime.now(dt.timezone.utc).isoformat(),
        "log_path": str(log_file),
        "power_action": power_action,
        "total_vms": len(vm_uuids),
        "successful": 0,
        "failed": 0,
    }
    
    with runs_lock:
        runs[run_id] = run_record
    
    cancel_event = threading.Event()
    run_record["cancel_event"] = cancel_event
    
    def progress_callback(progress_snap: dict):
        _set_power_progress_hot(run_id, progress_snap)
    
    def worker():
        with runs_lock:
            runs[run_id]["status"] = "running"
            runs[run_id]["running_started_at"] = dt.datetime.now(dt.timezone.utc).isoformat()
        
        try:
            summary = run_power_operations(
                config,
                progress_callback=progress_callback,
                cancel_event=cancel_event,
                log_file_path=str(log_file)
            )
            
            with runs_lock:
                runs[run_id]["status"] = "complete"
                runs[run_id]["finished_at"] = dt.datetime.now(dt.timezone.utc).isoformat()
                runs[run_id]["successful"] = summary["successful"]
                runs[run_id]["failed"] = summary["failed"]
                runs[run_id]["summary"] = summary
            
            app.logger.info(f"Power {power_action} job {run_id} completed: {summary['successful']}/{summary['total']} successful")
            
        except Exception as e:
            app.logger.error(f"Power job {run_id} failed with error: {e}", exc_info=True)
            with runs_lock:
                runs[run_id]["status"] = "error"
                runs[run_id]["error"] = str(e)
                runs[run_id]["finished_at"] = dt.datetime.now(dt.timezone.utc).isoformat()
        finally:
            _pop_power_progress_hot(run_id)
    
    threading.Thread(target=worker, daemon=True).start()
    
    return jsonify({
        "ok": True,
        "run_id": run_id,
        "job_url": url_for("job_status", run_id=run_id, _external=True)
    })


@app.route("/log_job/<log_job_id>")
def log_job_status(log_job_id: str):
    """Render log job status page."""
    with _log_jobs_lock:
        job_info = _log_jobs.get(log_job_id)
    
    # Try to load from history if not in memory
    if not job_info:
        history = load_records(LOG_JOBS_HISTORY_FILE, max_lines=100)
        for record in reversed(history):
            if record.get("job_id") == log_job_id:
                job_info = record
                break
    
    if not job_info:
        abort(404)
    
    return render_template(
        "log_job.html",
        log_job_id=log_job_id,
        job_info=job_info,
        api_url=url_for("api_log_job_status", log_job_id=log_job_id)
    )


@app.route("/api/log_job/<log_job_id>")
def api_log_job_status(log_job_id: str):
    """API to get log job status and details."""
    with _log_jobs_lock:
        job_info = _log_jobs.get(log_job_id)
    
    # Try to load from history if not in memory
    if not job_info:
        history = load_records(LOG_JOBS_HISTORY_FILE, max_lines=100)
        for record in reversed(history):
            if record.get("job_id") == log_job_id:
                job_info = record.copy()
                break
    
    if not job_info:
        return jsonify({"error": "Job not found"}), 404
    
    # Read log file if exists
    log_text = ""
    if "log_path" in job_info and Path(job_info["log_path"]).exists():
        try:
            log_text = Path(job_info["log_path"]).read_text()
        except:
            pass
    
    return jsonify({
        "success": True,
        "job_info": job_info,
        "log_text": log_text
    })


@app.route("/api/log_jobs/recent")
def api_recent_log_jobs():
    """Get recent log collection jobs (last 10)."""
    history = load_records(LOG_JOBS_HISTORY_FILE, max_lines=50)
    
    # Merge with in-memory jobs
    with _log_jobs_lock:
        for job_id, job_info in _log_jobs.items():
            # Add to history if not already there
            if not any(r.get("job_id") == job_id for r in history):
                history.append(job_info.copy())
    
    # Sort by start time (most recent first) and take last 10
    history.sort(key=lambda x: x.get("start_time", ""), reverse=True)
    recent_jobs = history[:10]
    
    return jsonify({
        "success": True,
        "jobs": recent_jobs
    })


IPFIX_PARALLEL_MODES = (
    "sequential",
    "same_vm",
    "unique_vms",
    "fan_out",
    "fan_in",
    "spread",
    "first_to_all",
    "all_to_first",
    "randomized_mesh",
    "client_server_pair",
    "port_scan_burst",
    "nn",
)
IPFIX_PATTERN_BY_MODE = {"first_to_all": "1:all", "all_to_first": "all:1"}
IPFIX_PATTERNS = ("1:1", "1:n", "n:1", "1:all", "all:1")


def _ipfix_bool(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    text = str(value if value is not None else "").strip().lower()
    if text in ("1", "true", "yes", "on"):
        return True
    if text in ("0", "false", "no", "off"):
        return False
    raise ValueError("parallel must be true or false")


def _ipfix_positive_int(value: Any, name: str, low: int, high: int) -> int:
    try:
        number = int(value)
    except (TypeError, ValueError):
        raise ValueError(f"{name} must be an integer")
    if number < low or number > high:
        raise ValueError(f"{name} must be between {low} and {high}")
    return number


def _ipfix_expand_ports(raw: Any, name: str, limit: int = 1024) -> list[int]:
    if isinstance(raw, list):
        tokens: list[str] = []
        for item in raw:
            tokens.extend(str(item).replace(",", " ").split())
    else:
        tokens = str(raw or "").replace(",", " ").split()
    ports: list[int] = []
    seen: set[int] = set()
    for token in tokens:
        if "-" in token:
            ends = token.split("-")
            if len(ends) != 2 or not ends[0].isdigit() or not ends[1].isdigit():
                raise ValueError(f"Invalid {name} range: {token}")
            start, end = int(ends[0]), int(ends[1])
            if not 1 <= start <= end <= 65535:
                raise ValueError(f"{name} range {token} must stay inside 1-65535")
            if len(ports) + (end - start + 1) > limit:
                raise ValueError(f"{name} list is larger than {limit} ports")
            for port in range(start, end + 1):
                if port not in seen:
                    seen.add(port)
                    ports.append(port)
            continue
        port = _ipfix_positive_int(token, name, 1, 65535)
        if len(ports) >= limit:
            raise ValueError(f"{name} list is larger than {limit} ports")
        if port not in seen:
            seen.add(port)
            ports.append(port)
    if not ports:
        raise ValueError(f"Enter at least one {name}")
    return ports


def _ipfix_port_spec(payload: dict[str, Any], prefix: str, name: str, empty_mode: str) -> str | None:
    """Turn a port-mode form into one CLI value. empty_mode returns None."""
    mode = str(payload.get(f"{prefix}_mode") or empty_mode).strip().lower()
    if mode == empty_mode:
        return None
    if mode == "single":
        return str(_ipfix_positive_int(payload.get(f"{prefix}_port"), name, 1, 65535))
    if mode == "range":
        start = _ipfix_positive_int(payload.get(f"{prefix}_from"), f"{name} start", 1, 65535)
        end = _ipfix_positive_int(payload.get(f"{prefix}_to"), f"{name} end", 1, 65535)
        if start > end:
            raise ValueError(f"{name} range start must be less than or equal to the end")
        if end - start + 1 > 1024:
            raise ValueError(f"{name} range is larger than 1024 ports")
        return f"{start}-{end}"
    if mode == "list":
        return ",".join(str(port) for port in _ipfix_expand_ports(payload.get(f"{prefix}_list"), name))
    raise ValueError(f"{name} mode must be {empty_mode}, single, range, or list")


def _ipfix_port_list(raw: Any, name: str) -> list[int]:
    if isinstance(raw, list):
        tokens = raw
    else:
        tokens = str(raw or "").replace(",", " ").split()
    ports: list[int] = []
    for token in tokens:
        if str(token).strip() == "":
            continue
        port = _ipfix_positive_int(token, name, 1, 65535)
        if port not in ports:
            ports.append(port)
    if not ports:
        raise ValueError(f"Select at least one {name}")
    return ports


def _ipfix_token(value: Any, name: str) -> str:
    text = str(value if value is not None else "").strip()
    if not text or any(ch.isspace() for ch in text):
        raise ValueError(f"{name} is required")
    return text


def _ipfix_selected_ips(raw: Any) -> tuple[list[str], dict[str, str]]:
    """Parse selected_ips from the API payload.

    Accepts either:
      - a plain list of IP strings: ["1.2.3.4", ...]
      - a list of {ip, host_ip} dicts: [{"ip": "1.2.3.4", "host_ip": "10.x.x.x"}, ...]

    Returns (addresses, ip_to_host) where ip_to_host may be empty if callers passed plain IPs.
    """
    import ipaddress

    if not isinstance(raw, list) or not raw:
        raise ValueError("Fetch VMs and select at least two IP addresses")
    addresses: list[str] = []
    ip_to_host: dict[str, str] = {}
    seen: set[str] = set()
    for item in raw:
        if isinstance(item, dict):
            token = str(item.get("ip") or "").strip()
            host = str(item.get("host_ip") or "").strip()
        else:
            token = str(item or "").strip()
            host = ""
        if not token:
            continue
        try:
            ip = str(ipaddress.ip_address(token))
        except ValueError:
            raise ValueError(f"Invalid selected VM IP: {token}")
        if ip not in seen:
            seen.add(ip)
            addresses.append(ip)
        if host:
            try:
                ipaddress.ip_address(host)
                ip_to_host[ip] = host
            except ValueError:
                pass
    if len(addresses) < 2:
        raise ValueError("Select at least two VM IPs. A flow needs a source and a destination.")
    return addresses, ip_to_host


def _write_ipfix_ip_file(addresses: list[str], ip_to_host: dict[str, str] | None = None) -> tuple[Path, Path | None]:
    """Write the IP list to a .txt file and optionally a {ip: host} JSON sidecar.

    Returns (ips_path, host_map_path).  host_map_path is None when ip_to_host is empty.
    """
    import json as _json
    folder = DATA_DIR / "ipfix_vm_lists"
    folder.mkdir(parents=True, exist_ok=True)
    stem = f"selected_{uuid.uuid4().hex}"
    ips_path = folder / f"{stem}.txt"
    ips_path.write_text(" ".join(addresses) + "\n", encoding="utf-8")
    host_map_path: Path | None = None
    if ip_to_host:
        host_map_path = folder / f"{stem}_hostmap.json"
        host_map_path.write_text(_json.dumps(ip_to_host), encoding="utf-8")
    return ips_path, host_map_path


def _ipfix_memory_gib(entity: dict[str, Any]) -> float | None:
    raw_bytes = entity.get("memoryCapacityInBytes")
    if raw_bytes not in (None, ""):
        try:
            return round(int(raw_bytes) / (1024 ** 3), 2)
        except (TypeError, ValueError):
            return None
    for key in ("memoryCapacityInMb", "memoryMb"):
        raw_mb = entity.get(key)
        if raw_mb in (None, ""):
            continue
        try:
            return round(int(raw_mb) / 1024, 2)
        except (TypeError, ValueError):
            return None
    return None


# ── IPFIX VM cache ────────────────────────────────────────────────────────────
IPFIX_VM_CACHE_FILE = DATA_DIR / "ipfix_vm_cache.json"


def _save_ipfix_vm_cache(result: dict[str, Any], pc_ip: str) -> None:
    """Persist a fetch result to disk so it can be served without re-querying Prism."""
    import json as _json
    payload = dict(result)
    payload["cached_at"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    payload["cached_pc_ip"] = pc_ip
    try:
        IPFIX_VM_CACHE_FILE.parent.mkdir(parents=True, exist_ok=True)
        IPFIX_VM_CACHE_FILE.write_text(_json.dumps(payload, ensure_ascii=False), encoding="utf-8")
    except OSError as exc:
        IPFIX_LOGGER.warning("Could not write VM cache: %s", exc)


def _load_ipfix_vm_cache() -> dict[str, Any] | None:
    """Return the on-disk VM cache, or None if it does not exist / is unreadable."""
    import json as _json
    if not IPFIX_VM_CACHE_FILE.is_file():
        return None
    try:
        data = _json.loads(IPFIX_VM_CACHE_FILE.read_text(encoding="utf-8"))
        if not isinstance(data, dict) or "vms" not in data:
            return None
        # Compute human-readable age
        cached_at = data.get("cached_at", "")
        if cached_at:
            try:
                import datetime as _dt
                ts = _dt.datetime.strptime(cached_at, "%Y-%m-%dT%H:%M:%SZ").replace(
                    tzinfo=_dt.timezone.utc
                )
                age_sec = int((_dt.datetime.now(_dt.timezone.utc) - ts).total_seconds())
                if age_sec < 60:
                    data["cache_age_label"] = f"{age_sec}s ago"
                elif age_sec < 3600:
                    data["cache_age_label"] = f"{age_sec // 60}m ago"
                elif age_sec < 86400:
                    data["cache_age_label"] = f"{age_sec // 3600}h ago"
                else:
                    data["cache_age_label"] = f"{age_sec // 86400}d ago"
            except Exception:
                data["cache_age_label"] = cached_at
        return data
    except (OSError, ValueError):
        return None
# ─────────────────────────────────────────────────────────────────────────────


def _fetch_ipfix_vm_rows(pc_ip: str, username: str, password: str, page_size: int) -> dict[str, Any]:
    """Page Prism the same way ipfix_test.py does and return one row per VM."""
    import importlib
    import ipaddress

    import urllib3

    urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
    try:
        ipfix_test = importlib.import_module("ipfix_test")
    except ImportError:
        import importlib.util

        spec = importlib.util.spec_from_file_location("ipfix_test", IPFIX_SCRIPT_PATH)
        if spec is None or spec.loader is None:
            raise ValueError(f"IPFIX script not found: {IPFIX_SCRIPT_PATH}")
        ipfix_test = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(ipfix_test)

    started = time.perf_counter()
    session = ipfix_test.prism_session(pc_ip, username, password)
    host_warning = ""
    hypervisors: dict[str, str] = {}
    host_names: dict[str, str] = {}
    try:
        hosts_resp = session.get(
            f"https://{pc_ip}:9440/PrismGateway/services/rest/v1/hosts",
            timeout=60,
        )
        if hosts_resp.status_code != 200:
            host_warning = f"hosts API failed status={hosts_resp.status_code}"
        else:
            for entity in hosts_resp.json().get("entities") or []:
                host_uuid = str(entity.get("uuid") or "")
                address = str(entity.get("hypervisorAddress") or "").strip()
                if host_uuid and address:
                    hypervisors[host_uuid] = address
                if host_uuid:
                    host_names[host_uuid] = str(entity.get("name") or "")
            if not hypervisors:
                host_warning = "hosts API returned no hypervisorAddress"
    except requests.RequestException as exc:
        host_warning = f"Could not reach the hosts API: {exc}"

    url = f"https://{pc_ip}:9440/PrismGateway/services/rest/v1/vms"
    page = 1
    total_entities = None
    rows: list[dict[str, Any]] = []
    seen_keys: set[str] = set()
    try:
        while True:
            resp = session.get(
                url,
                params={
                    "count": page_size,
                    "page": page,
                    "sortCriteria": "-hypervisor_cpu_usage_ppm",
                    "searchAttributeList": "vm_uuid",
                    "projection": "basicInfo",
                    "filterCriteria": ipfix_test.VM_FILTER,
                },
                timeout=120,
            )
            if resp.status_code != 200:
                raise ValueError(
                    f"vms API failed at page={page} status={resp.status_code} body={resp.text[:300]}"
                )
            data = resp.json()
            metadata = data.get("metadata") or {}
            if total_entities is None:
                total_entities = metadata.get("totalEntities")
                if total_entities is None:
                    raise ValueError("totalEntities missing in vms response")
            entities = data.get("entities") or []
            if not entities:
                break
            for entity in entities:
                if not isinstance(entity, dict):
                    continue
                ips: list[str] = []
                for raw_ip in entity.get("ipAddresses") or []:
                    token = str(raw_ip or "").strip()
                    if not token:
                        continue
                    try:
                        ip = str(ipaddress.ip_address(token))
                    except ValueError:
                        continue
                    if ip not in ips:
                        ips.append(ip)
                vm_uuid = str(entity.get("uuid") or "")
                key = vm_uuid or (entity.get("vmName") or "") + "|" + ",".join(ips)
                if key in seen_keys:
                    continue
                seen_keys.add(key)
                host_uuid = str(entity.get("hostUuid") or "")
                vcpus = entity.get("numVCpus")
                try:
                    vcpus = int(vcpus) if vcpus not in (None, "") else None
                except (TypeError, ValueError):
                    vcpus = None
                rows.append(
                    {
                        "uuid": vm_uuid,
                        "name": str(entity.get("vmName") or ""),
                        "ips": ips,
                        "power_state": str(entity.get("powerState") or ""),
                        "vcpus": vcpus,
                        "memory_gib": _ipfix_memory_gib(entity),
                        "host_name": str(entity.get("hostName") or host_names.get(host_uuid) or ""),
                        "host_ip": hypervisors.get(host_uuid) or "",
                        "hypervisor_type": str(entity.get("hypervisorType") or ""),
                    }
                )
            end_index = metadata.get("endIndex") or 0
            if end_index >= int(total_entities) or len(entities) < page_size:
                break
            page += 1
    except requests.RequestException as exc:
        raise ValueError(f"Could not reach Prism: {exc}") from exc

    unique_ips: list[str] = []
    seen_ips: set[str] = set()
    powered_on = 0
    hosts: set[str] = set()
    for row in rows:
        if str(row.get("power_state") or "").lower() == "on":
            powered_on += 1
        if row.get("host_ip"):
            hosts.add(str(row["host_ip"]))
        for ip in row["ips"]:
            if ip not in seen_ips:
                seen_ips.add(ip)
                unique_ips.append(ip)
    return {
        "vms": rows,
        "total_entities": int(total_entities or len(rows)),
        "pages_fetched": page,
        "unique_ips": len(unique_ips),
        "with_ip": sum(1 for row in rows if row["ips"]),
        "without_ip": sum(1 for row in rows if not row["ips"]),
        "powered_on": powered_on,
        "hypervisors": len(hosts),
        "host_warning": host_warning,
        "filter": ipfix_test.VM_FILTER,
        "fetched_in_sec": round(time.perf_counter() - started, 2),
    }


def _load_ipfix_ip_file(raw_path: str) -> list[str]:
    import ipaddress

    text = str(raw_path or "").strip()
    if not text:
        raise ValueError("IP file is required")
    candidate = Path(text)
    if not candidate.is_file():
        candidate = IPFIX_SCRIPT_PATH.parent / text
    if not candidate.is_file():
        raise ValueError(f"IP file not found: {text}")
    addresses: list[str] = []
    seen: set[str] = set()
    for token in candidate.read_text(encoding="utf-8", errors="replace").replace(",", " ").split():
        try:
            ip = str(ipaddress.ip_address(token))
        except ValueError:
            raise ValueError(f"Invalid IP in {candidate.name}: {token}")
        if ip not in seen:
            seen.add(ip)
            addresses.append(ip)
    return addresses


def _parse_skipped_vms_from_log(log_text: str) -> dict[str, int]:
    """Parses the log text to extract skipped VM counts by reason."""
    skipped_reasons: dict[str, int] = {}
    pattern = re.compile(r"""  - (\d+) VM(?:s)? due to (.*)""")
    for line in log_text.splitlines():
        match = pattern.match(line)
        if match:
            count = int(match.group(1))
            reason = match.group(2).strip()
            skipped_reasons[reason] = skipped_reasons.get(reason, 0) + count
    return skipped_reasons


def _build_ipfix_command(payload: dict[str, Any]) -> tuple[list[str], dict[str, Any]]:
    """Build ipfix_test.py or ipfix_live.py argv from the submitted form. Unused mode fields are omitted."""
    if not isinstance(payload, dict):
        raise ValueError("JSON body is required")

    import ipaddress

    # Determine traffic mode (live or mock)
    traffic_mode = str(payload.get("traffic_mode") or "live").strip().lower()
    if traffic_mode not in ("live", "mock"):
        raise ValueError("traffic_mode must be 'live' or 'mock'")
    
    # Choose the appropriate script
    script_path = IPFIX_LIVE_SCRIPT_PATH if traffic_mode == "live" else IPFIX_SCRIPT_PATH

    pc_ip = _ipfix_token(payload.get("pc_ip"), "Prism IP")
    username = _ipfix_token(payload.get("username"), "Prism username")
    password = str(payload.get("password") or "")
    if not password:
        raise ValueError("Prism password is required")
    selected_ips, _ip_to_host_from_ui = _ipfix_selected_ips(payload.get("selected_ips"))

    proto = str(payload.get("proto") or "").strip().lower()
    if proto not in ("tcp", "udp", "both"):
        raise ValueError("proto must be tcp, udp, or both")
    source_spec = _ipfix_port_spec(payload, "source", "Source port", "auto")
    dest_spec = _ipfix_port_spec(payload, "dest", "Destination port", "common")
    timeout = _ipfix_positive_int(payload.get("timeout"), "timeout", 1, 86400)
    status = str(payload.get("status") if payload.get("status") is not None else "").strip()
    parallel_mode = str(payload.get("parallel_mode") or "").strip().lower()
    if parallel_mode not in IPFIX_PARALLEL_MODES:
        raise ValueError("parallel_mode must be one of " + ", ".join(IPFIX_PARALLEL_MODES))
    parallel = _ipfix_bool(payload.get("parallel"))
    update_existing = _ipfix_bool(payload.get("update_existing"))
    inspect_only = _ipfix_bool(payload.get("inspect_only"))
    cvm_user = _ipfix_token(payload.get("cvm_user"), "CVM user")
    cvm_password = str(payload.get("cvm_password") or "")
    host_ip = str(payload.get("host_ip") or "").strip()
    if host_ip:
        try:
            host_ip = str(ipaddress.ip_address(host_ip))
        except ValueError:
            raise ValueError(f"Invalid host IP: {host_ip}")

    # Build command based on traffic mode
    if traffic_mode == "live":
        # ipfix_live.py uses different arguments
        cmd = [
            sys.executable,
            str(script_path),
            "--proto",
            proto,
            "--parallel-mode",
            parallel_mode,
            "--parallel" if parallel else "--no-parallel",
            "--timeout",
            str(timeout),
        ]
    else:
        # ipfix_test.py (mock mode) - original arguments
        cmd = [
            sys.executable,
            str(script_path),
            "--pc_ip",
            pc_ip,
            "--username",
            username,
            "--password",
            password,
            "--proto",
            proto,
            "--sport",
            source_spec if source_spec and "-" not in source_spec and "," not in source_spec else "0",
            "--timeout",
            str(timeout),
            "--status",
            status,
            "--parallel-mode",
            parallel_mode,
            "--parallel" if parallel else "--no-parallel",
            "--cvm_user",
            cvm_user,
            "--update-existing" if update_existing else "--no-update-existing",
        ]
    summary: dict[str, Any] = {
        "traffic_mode": traffic_mode,
        "pc_ip": pc_ip,
        "proto": proto,
        "parallel_mode": parallel_mode,
        "parallel": parallel,
        "skip_fetch": True,
        "vm_count": len(selected_ips),
        "update_existing": update_existing,
        "inspect_only": inspect_only,
        "timeout": timeout,
    }

    # Handle pattern
    locked_pattern = IPFIX_PATTERN_BY_MODE.get(parallel_mode)
    if locked_pattern:
        summary["pattern"] = locked_pattern
    else:
        pattern = str(payload.get("pattern") or "").strip().lower()
        # Live mode supports "mesh" pattern, mock mode doesn't
        valid_patterns = IPFIX_PATTERNS if traffic_mode == "mock" else ("mesh", "1:1", "1:n", "n:1", "1:all", "all:1")
        if pattern not in valid_patterns:
            if traffic_mode == "live" and pattern == "nn":
                summary["pattern"] = pattern
            else:
                raise ValueError(f"pattern must be one of {', '.join(valid_patterns)}")
        cmd.extend(["--pattern", pattern])
        summary["pattern"] = pattern
        if pattern in ("1:n", "n:1"):
            flow_n = _ipfix_positive_int(payload.get("n"), "n", 1, 100000)
            cmd.extend(["--n", str(flow_n)])
            summary["n"] = flow_n
    
    # Handle ports based on mode
    if traffic_mode == "live":
        # Live mode uses --ports, --tcp-ports, --udp-ports
        if source_spec and ("-" in source_spec or "," in source_spec):
            cmd.extend(["--sports", source_spec])
            summary["source_ports"] = source_spec
        
        if dest_spec:
            # Port 22 is SSH control plane; live start_server fuser-kills dest ports.
            live_ports = _ipfix_expand_ports(dest_spec, "Destination port")
            if 22 in live_ports:
                raise ValueError(
                    "Destination port 22 is not allowed for live SSH traffic "
                    "(listening/fuser-kill on 22 kills sshd). Use e.g. 80,443,5201."
                )
            if proto == "both":
                cmd.extend(["--tcp-ports", dest_spec, "--udp-ports", dest_spec])
                summary["tcp_ports"] = dest_spec
                summary["udp_ports"] = dest_spec
            else:
                cmd.extend(["--ports", dest_spec])
            summary["dest_ports"] = dest_spec
        else:
            summary["dest_ports"] = "default (80,443,53,123,5201)"
        
        # Live mode: add duration (0 = one write then close; default 30 if omitted)
        if payload.get("duration") is None or str(payload.get("duration")).strip() == "":
            duration = 30
        else:
            duration = _ipfix_positive_int(payload.get("duration"), "duration", 0, 86400)
        cmd.extend(["--duration", str(duration)])
        summary["duration"] = duration

        # Socket write payload size (bytes on the wire — not guest disk files).
        payload_mode = str(payload.get("payload_mode") or "random").strip().lower()
        if payload_mode not in ("random", "fixed"):
            raise ValueError("payload_mode must be random or fixed")
        cmd.extend(["--payload-mode", payload_mode])
        summary["payload_mode"] = payload_mode
        _PAYLOAD_MAX = 1048576  # 1 MiB per socket write (transferred between VMs)

        def _fmt_payload_bytes(n: int) -> str:
            if n >= 1024 * 1024 and n % (1024 * 1024) == 0:
                return f"{n // (1024 * 1024)} MB"
            if n >= 1024 * 1024:
                return f"{n / (1024 * 1024):.2f} MB"
            if n >= 1024 and n % 1024 == 0:
                return f"{n // 1024} KB"
            if n >= 1024:
                return f"{n / 1024:.2f} KB"
            return f"{n} bytes"

        if payload_mode == "fixed":
            payload_bytes = _ipfix_positive_int(payload.get("payload"), "payload", 1, _PAYLOAD_MAX)
            cmd.extend(["--payload", str(payload_bytes)])
            summary["payload"] = payload_bytes
            summary["payload_unit"] = str(payload.get("payload_unit") or "B")
            summary["payload_label"] = f"{_fmt_payload_bytes(payload_bytes)} every write (socket transfer)"
        else:
            pmin = _ipfix_positive_int(
                payload.get("payload_min") if payload.get("payload_min") is not None else 1,
                "payload_min", 1, _PAYLOAD_MAX,
            )
            pmax = _ipfix_positive_int(
                payload.get("payload_max") if payload.get("payload_max") is not None else 1400,
                "payload_max", 1, _PAYLOAD_MAX,
            )
            if pmin > pmax:
                raise ValueError("payload_min must be ≤ payload_max")
            cmd.extend(["--payload-min", str(pmin), "--payload-max", str(pmax)])
            summary["payload_min"] = pmin
            summary["payload_max"] = pmax
            summary["payload_unit"] = str(payload.get("payload_unit") or "B")
            summary["payload_label"] = (
                f"random {_fmt_payload_bytes(pmin)}–{_fmt_payload_bytes(pmax)} every write (socket transfer)"
            )
        
        # Live mode: add SSH credentials
        ssh_user = str(payload.get("ssh_user", "root")).strip()
        ssh_password = str(payload.get("ssh_password", "nutanix/4u")).strip()
        cmd.extend(["--ssh-user", ssh_user])
        if ssh_password:
            cmd.extend(["--ssh-password", ssh_password])
        summary["ssh_user"] = ssh_user
        # tcp_state / status / update_existing are mock-conntrack fields — not used by live.
        
    else:
        # Mock mode arguments
        if source_spec and ("-" in source_spec or "," in source_spec):
            cmd.extend(["--sports", source_spec])
            summary["source_ports"] = source_spec
        elif source_spec:
            summary["source_ports"] = source_spec
        else:
            summary["source_ports"] = "auto-assign"
        
        if dest_spec:
            if proto == "both":
                cmd.extend(["--tcp-ports", dest_spec, "--udp-ports", dest_spec])
                summary["tcp_ports"] = dest_spec
                summary["udp_ports"] = dest_spec
            else:
                cmd.extend(["--dports", dest_spec])
            summary["dest_ports"] = dest_spec
        else:
            summary["dest_ports"] = "common (80,443,3306,5201,53,123,161)"
        
        if proto in ("tcp", "both"):
            tcp_state = _ipfix_token(payload.get("tcp_state"), "tcp_state")
            cmd.extend(["--tcp_state", tcp_state])
            summary["tcp_state"] = tcp_state
        
        if host_ip:
            cmd.extend(["--host_ip", host_ip])
            summary["host_ip"] = host_ip
        if cvm_password:
            cmd.extend(["--cvm_password", cvm_password])
        if inspect_only:
            cmd.append("--inspect_only")
    
    # Thread count (both modes support this)
    if parallel:
        thread_count = _ipfix_positive_int(payload.get("thread_count"), "thread_count", 1, 10000)
        cmd.extend(["--thread-count", str(thread_count)])
        summary["thread_count"] = thread_count

    # Injection rate limit (0 = unlimited)
    rate = payload.get("rate", 0)
    try:
        rate = float(rate)
    except (TypeError, ValueError):
        rate = 0.0
    if rate < 0:
        raise ValueError("rate must be ≥ 0")
    if rate > 0:
        cmd.extend(["--rate", str(rate)])
        summary["rate"] = rate
    else:
        summary["rate"] = 0  # unlimited
    
    # Persistence mode / keep-alive
    persistence_mode = str(payload.get("persistence_mode") or "oneshot").strip().lower()
    if persistence_mode not in ("oneshot", "keepalive", "duration", "recurring"):
        raise ValueError("persistence_mode must be oneshot, keepalive, duration, or recurring")
    summary["persistence_mode"] = persistence_mode

    if persistence_mode in ("keepalive", "duration"):
        cmd.append("--keep-alive")
        keepalive_interval = _ipfix_positive_int(payload.get("keepalive_interval"), "keepalive_interval", 10, 3600)
        cmd.extend(["--keepalive-interval", str(keepalive_interval)])
        summary["keepalive_interval"] = keepalive_interval

        if persistence_mode == "duration":
            duration_limit = _ipfix_positive_int(payload.get("duration_limit"), "duration_limit", 60, 86400)
            cmd.extend(["--duration-limit", str(duration_limit)])
            summary["duration_limit"] = duration_limit

    elif persistence_mode == "recurring":
        loop_count = _ipfix_positive_int(payload.get("loop_count"), "loop_count", 2, 1000)
        loop_interval = _ipfix_positive_int(payload.get("loop_interval"), "loop_interval", 0, 86400)
        cmd.extend(["--loop-count", str(loop_count)])
        cmd.extend(["--loop-interval", str(loop_interval)])
        summary["loop_count"] = loop_count
        summary["loop_interval"] = loop_interval
    
    # Write IP file (and optional host-map sidecar) and add to command
    ips_path, host_map_path = _write_ipfix_ip_file(selected_ips, _ip_to_host_from_ui or None)
    ips_file = str(ips_path)
    if traffic_mode == "live":
        # ipfix_live.py uses --ip-file
        cmd.extend(["--ip-file", ips_file])
    else:
        # ipfix_test.py uses --ips_file and --skip_fetch
        cmd.extend(["--ips_file", ips_file, "--skip_fetch"])
        # Pass the caller-supplied {ip: host} map so the script never needs to
        # re-page through all 6k+ PC VMs just to find which node each VM lives on.
        if host_map_path and not host_ip:
            cmd.extend(["--ip_host_map", str(host_map_path)])
            summary["ip_host_map"] = str(host_map_path)
    summary["ips_file"] = ips_file
    return cmd, summary


def _mask_ipfix_command(cmd: list[str]) -> list[str]:
    masked: list[str] = []
    hide_next = False
    for part in cmd:
        if hide_next:
            masked.append("***")
            hide_next = False
            continue
        masked.append(part)
        if part in ("--password", "--cvm_password", "--ssh-password"):
            hide_next = True
    return masked


def _read_ipfix_log(path: Path, limit: int = 200_000) -> tuple[str, bool]:
    return _read_run_log_text(path, limit=limit)


def _enqueue_ipfix_run(cmd: list[str], summary: dict[str, Any]) -> str:
    # Validate the appropriate script exists
    traffic_mode = summary.get("traffic_mode", "live")
    script_path = IPFIX_LIVE_SCRIPT_PATH if traffic_mode == "live" else IPFIX_SCRIPT_PATH
    if not script_path.is_file():
        raise FileNotFoundError(f"IPFIX script not found: {script_path}")
    run_id, _single_log_path = _allocate_run_id_and_path("ipfix")
    # IPFIX logs grow huge (TIMING + per-flow lines) — rotate into run_<id>/file_N.log
    log_dir = _run_log_dir(run_id)
    log_path = log_dir  # store directory; readers resolve file_*.log parts
    queued_at = dt.datetime.now(dt.timezone.utc).isoformat()
    cancel_ev = threading.Event()
    with runs_lock:
        runs[run_id] = {
            "status": "queued",
            "log_path": str(log_path),
            "error": "",
            "base_url": "",
            "pc_host": str(summary.get("pc_ip") or ""),
            "pc_host_key": _pc_host_key(str(summary.get("pc_ip") or "")),
            "queued_at": queued_at,
            "cancel_event": cancel_ev,
            "job_kind": "ipfix",
            "job_details": dict(summary),
            "summary": dict(summary),
        }

    def _worker() -> None:
        with runs_lock:
            if run_id in runs:
                runs[run_id]["status"] = "running"
                runs[run_id]["running_started_at"] = dt.datetime.now(dt.timezone.utc).isoformat()
        start_ts = dt.datetime.now(dt.timezone.utc)
        exit_code = 1
        proc: subprocess.Popen | None = None
        try:
            env = dict(os.environ)
            env["PYTHONUNBUFFERED"] = "1"
            shown = " ".join(_mask_ipfix_command(cmd))
            with RotatingRunLogWriter(log_dir, max_bytes=RUN_LOG_PART_MAX_BYTES) as log_fh:
                log_fh.write(
                    f"{start_ts.isoformat()} [INFO] IPFIX {'live' if traffic_mode == 'live' else 'mock'} "
                    f"traffic job: {shown}\n"
                )
                log_fh.write(
                    f"{start_ts.isoformat()} [INFO] Log rotation: {RUN_LOG_PART_MAX_BYTES // (1024 * 1024)} MiB "
                    f"per part under {log_dir}/file_N.log\n"
                )
                log_fh.flush()
                with runs_lock:
                    if run_id in runs:
                        runs[run_id]["log_path"] = str(log_dir)
                        runs[run_id]["log_parts"] = [str(p) for p in log_fh.parts()]
                proc = subprocess.Popen(
                    cmd,
                    cwd=str(script_path.parent),
                    stdout=subprocess.PIPE,
                    stderr=subprocess.STDOUT,
                    text=True,
                    bufsize=1,
                    env=env,
                )
                with runs_lock:
                    if run_id in runs:
                        runs[run_id]["process"] = proc
                if proc.stdout is not None:
                    # Live stat counters for IPFIX jobs (updated per-line, served via API)
                    _loop_count = int(summary.get("loop_count") or 1)
                    _ipfix_stats: dict = {
                        "plan_flows": 0,          # flows per injection cycle
                        "total_flows": 0,         # expected across all loops
                        "total_batches": 0,
                        "completed_batches": 0,
                        "successful_flows": 0, "failed_flows": 0,
                        "completed_flows": 0, "elapsed_sec": 0,
                        "asked_rate_per_sec": float(summary.get("rate") or 0),
                        "actual_rate_per_sec": 0.0,
                        "rate_paced": bool(float(summary.get("rate") or 0) > 0),
                        "loop_count": _loop_count,
                        "loops_done": 0,
                        "current_loop": 1,
                        "bottleneck": "",
                        "bottleneck_detail": "",
                        "timing_avg": {},
                    }
                    _ipfix_start_ts = time.time()
                    _live_flow_line_re = re.compile(r"^(TCP|UDP)\s+\S+:\S+\s+->\s+\S+:\d+")
                    _timing_re = re.compile(
                        r"TIMING \S+ \S+ listener=([\d.]+)s ready=([\d.]+)s client=([\d.]+)s "
                        r"wait=([\d.]+)s cleanup=([\d.]+)s total=([\d.]+)s"
                    )
                    _timing_sums = {
                        "listener": 0.0, "ready": 0.0, "client": 0.0,
                        "wait": 0.0, "cleanup": 0.0, "total": 0.0,
                    }
                    _timing_n = 0
                    _last_part = log_fh.part
                    while True:
                        # ── Non-blocking read with cancel polling ────────────
                        # readline() blocks indefinitely if the subprocess has
                        # no output (e.g., waiting for SSH connections in the
                        # live mode).  Use select() with a short timeout so that
                        # cancel_ev is checked every 0.5 s regardless of output.
                        import select as _select
                        ready = _select.select([proc.stdout], [], [], 0.5)[0]
                        if ready:
                            line = proc.stdout.readline()
                            if not line:
                                # Empty read on a ready fd = EOF; process closed stdout
                                break
                        else:
                            line = ""

                        if line:
                            # Stamp wall-clock time if the child did not already.
                            out_line = line
                            if not (len(line) > 20 and line[4:5] == "-" and "T" in line[:25]):
                                out_line = f"{dt.datetime.now(dt.timezone.utc).isoformat()} {line}"
                                if not out_line.endswith("\n"):
                                    out_line += "\n"
                            log_fh.write(out_line)
                            log_fh.flush()
                            if log_fh.part != _last_part:
                                _last_part = log_fh.part
                                with runs_lock:
                                    if run_id in runs:
                                        runs[run_id]["log_parts"] = [str(p) for p in log_fh.parts()]
                                        runs[run_id]["log_path"] = str(log_dir)
                            # Track IPFIX progress in memory for live API response
                            ls = line.strip()
                            # Drop leading ISO timestamp if present (log lines from script are bare;
                            # app-written lines are timestamped — strip for matching).
                            if len(ls) > 32 and ls[4] == "-" and "T" in ls[:25]:
                                parts = ls.split(" ", 1)
                                if len(parts) == 2:
                                    ls = parts[1]
                            if "-> [SUCCESS" in ls:
                                _ipfix_stats["successful_flows"] += 1
                                _ipfix_stats["completed_flows"] += 1
                            elif "-> [FAILED" in ls:
                                _ipfix_stats["failed_flows"] += 1
                                _ipfix_stats["completed_flows"] += 1
                            elif _live_flow_line_re.match(ls):
                                # Live mode: each TCP/UDP result line is one flow
                                if "error=" in ls:
                                    _ipfix_stats["failed_flows"] += 1
                                else:
                                    _ipfix_stats["successful_flows"] += 1
                                _ipfix_stats["completed_flows"] += 1
                            elif "Batch " in ls and ls.rstrip().endswith("done"):
                                _ipfix_stats["completed_batches"] += 1
                            elif ls.startswith("[LOOP ") and "] Done" in ls:
                                _m = re.search(r"\[LOOP\s+(\d+)/(\d+)\]", ls)
                                if _m:
                                    _ipfix_stats["loops_done"] = int(_m.group(1))
                                    _ipfix_stats["loop_count"] = int(_m.group(2))
                                    _ipfix_stats["current_loop"] = int(_m.group(1))
                            elif ls.startswith("[LOOP ") and "Starting injection" in ls:
                                _m = re.search(r"\[LOOP\s+(\d+)/(\d+)\]", ls)
                                if _m:
                                    _ipfix_stats["current_loop"] = int(_m.group(1))
                                    _ipfix_stats["loop_count"] = int(_m.group(2))
                            elif ls.startswith("[RECURRING] All ") and "loops completed" in ls:
                                _ipfix_stats["loops_done"] = int(_ipfix_stats.get("loop_count") or 1)
                            elif "Built " in ls and " flows" in ls:
                                _m = re.search(r"Built (\d+) flows", ls)
                                if _m:
                                    plan = int(_m.group(1))
                                    _ipfix_stats["plan_flows"] = plan
                                    _loops = max(1, int(_ipfix_stats.get("loop_count") or 1))
                                    _ipfix_stats["total_flows"] = plan * _loops
                            elif ls.startswith("Plan:") and " flows" in ls:
                                _m = re.search(r"Plan:\s+(\d+)\s+flows", ls)
                                if _m and not _ipfix_stats["plan_flows"]:
                                    plan = int(_m.group(1))
                                    _ipfix_stats["plan_flows"] = plan
                                    _loops = max(1, int(_ipfix_stats.get("loop_count") or 1))
                                    _ipfix_stats["total_flows"] = plan * _loops
                            elif re.search(r"\bbatches=(\d+)\b", ls) and "Batch " not in ls:
                                _m = re.search(r"\bbatches=(\d+)\b", ls)
                                if _m:
                                    # Rate-paced mode collapses to one synthetic batch per cycle.
                                    nbat = int(_m.group(1))
                                    if _ipfix_stats.get("rate_paced"):
                                        _ipfix_stats["total_batches"] = max(1, int(_ipfix_stats.get("loop_count") or 1))
                                    else:
                                        _ipfix_stats["total_batches"] = nbat * max(1, int(_ipfix_stats.get("loop_count") or 1))
                            # Keep total_flows aligned if loop_count is learned later from [LOOP] lines.
                            if _ipfix_stats.get("plan_flows") and _ipfix_stats.get("loop_count"):
                                _ipfix_stats["total_flows"] = (
                                    int(_ipfix_stats["plan_flows"])
                                    * max(1, int(_ipfix_stats["loop_count"]))
                                )
                            # Prefer instantaneous actual_start from [RATE] lines when present.
                            if ls.startswith("[RATE] requested=") and "actual_start=" in ls:
                                _rm = re.search(r"actual_start=([\d.]+)/s", ls)
                                if _rm:
                                    try:
                                        _ipfix_stats["instant_actual_rate_per_sec"] = float(_rm.group(1))
                                    except ValueError:
                                        pass
                            elif ls.startswith("[RATE] bottleneck="):
                                _bm = re.search(r"bottleneck=(\S+)\s*\((.*)\)\s*$", ls)
                                if _bm:
                                    _ipfix_stats["bottleneck"] = _bm.group(1)
                                    _ipfix_stats["bottleneck_detail"] = _bm.group(2)
                            else:
                                _tm = _timing_re.search(ls)
                                if _tm:
                                    _timing_n += 1
                                    for _i, _k in enumerate(
                                        ("listener", "ready", "client", "wait", "cleanup", "total")
                                    ):
                                        _timing_sums[_k] += float(_tm.group(_i + 1))
                                    if _timing_n and _timing_n % 25 == 0:
                                        _ipfix_stats["timing_avg"] = {
                                            k: round(v / _timing_n, 3)
                                            for k, v in _timing_sums.items()
                                        }
                                        _ipfix_stats["timing_samples"] = _timing_n
                            elapsed = max(0.001, time.time() - _ipfix_start_ts)
                            _ipfix_stats["elapsed_sec"] = int(elapsed)
                            # Overall completed/elapsed; prefer recent [RATE] actual_start when available.
                            overall = round(_ipfix_stats["completed_flows"] / elapsed, 3)
                            instant = _ipfix_stats.get("instant_actual_rate_per_sec")
                            _ipfix_stats["actual_rate_per_sec"] = (
                                round(float(instant), 3) if instant else overall
                            )
                            _ipfix_stats["overall_rate_per_sec"] = overall
                            with runs_lock:
                                if run_id in runs:
                                    runs[run_id]["ipfix_live_stats"] = dict(_ipfix_stats)
                        elif not ready and proc.poll() is not None:
                            # Process exited and stdout drained
                            break
                        if cancel_ev.is_set():
                            # Check if this is a teardown with flush
                            flush_requested = False
                            with runs_lock:
                                if run_id in runs:
                                    flush_requested = runs[run_id].get("flush_on_stop", False)

                            still_running = proc.poll() is None
                            if flush_requested and still_running:
                                log_fh.write(f"{dt.datetime.now(dt.timezone.utc).isoformat()} [INFO] Teardown requested; sending --flush-mock signal\n")
                            elif still_running:
                                log_fh.write(f"{dt.datetime.now(dt.timezone.utc).isoformat()} [INFO] Cancel requested; stopping process\n")
                            else:
                                log_fh.write(f"{dt.datetime.now(dt.timezone.utc).isoformat()} [INFO] Cancel requested; process already exited\n")
                            log_fh.flush()

                            if still_running:
                                # For keep-alive jobs with flush, send SIGUSR1 to trigger graceful cleanup
                                if flush_requested:
                                    try:
                                        import signal
                                        proc.send_signal(signal.SIGUSR1)
                                        log_fh.write(f"{dt.datetime.now(dt.timezone.utc).isoformat()} [INFO] Sent SIGUSR1 for graceful teardown with flow flush\n")
                                        log_fh.flush()
                                        # Wait a bit for graceful shutdown
                                        try:
                                            proc.wait(timeout=15)
                                        except subprocess.TimeoutExpired:
                                            log_fh.write(f"{dt.datetime.now(dt.timezone.utc).isoformat()} [WARN] Graceful teardown timeout, forcing termination\n")
                                            log_fh.flush()
                                            proc.terminate()
                                            try:
                                                proc.wait(timeout=8)
                                            except subprocess.TimeoutExpired:
                                                proc.kill()
                                    except Exception as sig_exc:
                                        log_fh.write(f"{dt.datetime.now(dt.timezone.utc).isoformat()} [ERROR] Signal error: {sig_exc}\n")
                                        log_fh.flush()
                                        proc.terminate()
                                        try:
                                            proc.wait(timeout=8)
                                        except subprocess.TimeoutExpired:
                                            proc.kill()
                                else:
                                    proc.terminate()
                                    try:
                                        proc.wait(timeout=8)
                                    except subprocess.TimeoutExpired:
                                        proc.kill()
                            # Always break when cancel is set, regardless of process state
                            break
                exit_code = proc.wait(timeout=5)
        except Exception as exc:
            IPFIX_LOGGER.exception("IPFIX traffic job failed")
            with runs_lock:
                if run_id in runs:
                    runs[run_id]["status"] = "error"
                    runs[run_id]["error"] = str(exc)
                    runs[run_id]["finished_at"] = dt.datetime.now(dt.timezone.utc).isoformat()
            return
        finally:
            duration_sec = max(0.0, (dt.datetime.now(dt.timezone.utc) - start_ts).total_seconds())
            finished_at = dt.datetime.now(dt.timezone.utc).isoformat()
            with runs_lock:
                row = runs.get(run_id)
                if row is not None:
                    if row.get("status") != "error":
                        if cancel_ev.is_set():
                            row["status"] = "aborted"
                            row["error"] = "Cancelled by user."
                        elif exit_code == 0:
                            row["status"] = "complete"
                            live = row.get("ipfix_live_stats") or {}
                            failed_n = int(live.get("failed_flows") or 0)
                            if failed_n > 0 and not row.get("error"):
                                # Informational only — job still complete.
                                row["warning"] = (
                                    f"{failed_n} flow(s) failed on VMs; job finished successfully."
                                )
                        else:
                            # Prefer complete-with-warning if the run clearly made progress
                            # (legacy scripts used to exit 1 on any flow failure).
                            live = row.get("ipfix_live_stats") or {}
                            completed_n = int(live.get("completed_flows") or 0)
                            if completed_n > 0:
                                row["status"] = "complete"
                                failed_n = int(live.get("failed_flows") or 0)
                                row["warning"] = (
                                    f"Script exited {exit_code} after {completed_n} flows "
                                    f"({failed_n} failed). Treating as complete."
                                )
                                row["error"] = ""
                            else:
                                row["status"] = "error"
                                if not row.get("error"):
                                    row["error"] = f"IPFIX script exited with code {exit_code}"
                    row["finished_at"] = finished_at
                    row["timing"] = {"duration_sec": float(duration_sec)}
                    row.pop("process", None)
                    row.pop("thread", None)
                    row.pop("cancel_event", None)
                    
                    # Save to history file
                    history_record = {
                        "run_id": run_id,
                        "status": row["status"],
                        "error": row.get("error", ""),
                        "queued_at": row.get("queued_at", ""),
                        "running_started_at": row.get("running_started_at", ""),
                        "finished_at": finished_at,
                        "duration_sec": float(duration_sec),
                        "job_kind": "ipfix",
                        "summary": row.get("summary", {}),
                        "log_path": str(log_path),
                    }
                    try:
                        append_record(IPFIX_JOBS_HISTORY_FILE, history_record)
                    except Exception as save_exc:
                        IPFIX_LOGGER.error(f"Failed to save IPFIX job to history: {save_exc}")
            ips_path = Path(str(summary.get("ips_file") or ""))
            if ips_path.is_file() and ips_path.parent == (DATA_DIR / "ipfix_vm_lists"):
                try:
                    ips_path.unlink()
                except OSError:
                    pass
            hm_path = Path(str(summary.get("ip_host_map") or ""))
            if hm_path.is_file() and hm_path.parent == (DATA_DIR / "ipfix_vm_lists"):
                try:
                    hm_path.unlink()
                except OSError:
                    pass
            append_record(
                HISTORY_FILE,
                {
                    "run_id": run_id,
                    "job_kind": "ipfix",
                    "pc_host": str(summary.get("pc_ip") or ""),
                    "pc_host_key": _pc_host_key(str(summary.get("pc_ip") or "")),
                    "at": finished_at,
                    "duration_sec": float(duration_sec),
                    "parallel_mode": summary.get("parallel_mode"),
                    "proto": summary.get("proto"),
                    "pattern": summary.get("pattern"),
                    "selected_ips": summary.get("selected_ips"),
                    "succeeded": 1 if exit_code == 0 and not cancel_ev.is_set() else 0,
                    "failed": 0 if exit_code == 0 and not cancel_ev.is_set() else 1,
                },
            )

    thread = threading.Thread(target=_worker, daemon=True, name=f"ipfix-{run_id[:12]}")
    with runs_lock:
        if run_id in runs:
            runs[run_id]["thread"] = thread
    thread.start()
    return run_id


@app.route("/ipfix")
def ipfix_traffic():
    """Render the IPFIX traffic page."""
    return render_template("ipfix.html")


@app.route("/api/ipfix/vms", methods=["POST"])
def api_ipfix_vms():
    """Fetch Prism VMs with the same filter and paging as ipfix_test.py.
    Automatically refreshes the local VM cache on success."""
    payload = request.get_json(silent=True) or {}
    try:
        pc_ip = _ipfix_token(payload.get("pc_ip"), "Prism IP")
        username = _ipfix_token(payload.get("username"), "Prism username")
        password = str(payload.get("password") or "")
        if not password:
            raise ValueError("Prism password is required")
        page_size = _ipfix_positive_int(payload.get("page_size"), "page_size", 1, 5000)
        result = _fetch_ipfix_vm_rows(pc_ip, username, password, page_size)
    except ValueError as exc:
        return jsonify({"ok": False, "message": str(exc)}), 400
    except Exception as exc:
        IPFIX_LOGGER.exception("Failed to fetch IPFIX VMs")
        return jsonify({"ok": False, "message": str(exc)}), 500
    result["ok"] = True
    result["source"] = "prism"
    # Persist to local cache for offline / fast-reload use
    _save_ipfix_vm_cache(result, pc_ip)
    return jsonify(result)


@app.route("/api/ipfix/vms/local", methods=["GET"])
def api_ipfix_vms_local():
    """Return the most recently cached VM list for the given Prism IP.
    Accepts optional ?pc_ip= query param to filter the cache by origin.
    Never queries Prism — instant response from disk."""
    requested_ip = str(request.args.get("pc_ip") or "").strip()
    data = _load_ipfix_vm_cache()
    if data is None:
        return jsonify({
            "ok": False,
            "message": (
                "No local VM cache found. "
                "Click 'Fetch Latest' once to populate it from Prism."
            ),
        }), 404
    # If the caller specified a PC IP, reject the cache if it came from a different one
    if requested_ip:
        cached_ip = str(data.get("cached_pc_ip") or "").strip()
        if cached_ip and cached_ip != requested_ip:
            return jsonify({
                "ok": False,
                "message": (
                    f"No local cache for {requested_ip}. "
                    f"The existing cache is from {cached_ip}. "
                    "Click 'Fetch Latest' to populate a fresh cache for this Prism."
                ),
            }), 404
    data["ok"] = True
    data["source"] = "local"
    return jsonify(data)


@app.route("/api/ipfix/vms/file", methods=["POST"])
def api_ipfix_vms_file():
    """Load VM IPs from a file into the same table used by Fetch VMs."""
    payload = request.get_json(silent=True) or {}
    try:
        addresses = _load_ipfix_ip_file(str(payload.get("ips_file") or ""))
    except ValueError as exc:
        return jsonify({"ok": False, "message": str(exc)}), 400
    except OSError as exc:
        return jsonify({"ok": False, "message": str(exc)}), 400
    return jsonify(
        {
            "ok": True,
            "vms": [{"uuid": "", "name": "", "ips": [ip], "power_state": "", "vcpus": None, "memory_gib": None, "host_name": "", "host_ip": "", "hypervisor_type": ""} for ip in addresses],
            "total_entities": len(addresses),
            "pages_fetched": 0,
            "unique_ips": len(addresses),
            "with_ip": len(addresses),
            "without_ip": 0,
            "powered_on": 0,
            "hypervisors": 0,
            "host_warning": "",
            "filter": "",
            "fetched_in_sec": 0,
            "source": "file",
        }
    )


def _normalize_ipfix_modes(payload: dict[str, Any]) -> list[str]:
    """Accept parallel_modes[] and/or parallel_mode; return unique valid modes."""
    raw = payload.get("parallel_modes")
    modes: list[str] = []
    if isinstance(raw, list):
        modes = [str(m or "").strip().lower() for m in raw if str(m or "").strip()]
    single = str(payload.get("parallel_mode") or "").strip().lower()
    if single and single not in modes:
        modes.insert(0, single)
    # de-dupe preserve order
    seen: set[str] = set()
    out: list[str] = []
    for m in modes:
        if m in seen:
            continue
        if m not in IPFIX_PARALLEL_MODES:
            raise ValueError("parallel_mode must be one of " + ", ".join(IPFIX_PARALLEL_MODES))
        seen.add(m)
        out.append(m)
    if not out:
        raise ValueError("Select at least one parallel mode")
    return out


def _enqueue_ipfix_multi_run(payload: dict[str, Any], modes: list[str]) -> str:
    """Parent IPFIX job that owns one child run per parallel mode."""
    parent_id, _ = _allocate_run_id_and_path("ipfix-multi")
    log_dir = _run_log_dir(parent_id)
    log_dir.mkdir(parents=True, exist_ok=True)
    queued_at = dt.datetime.now(dt.timezone.utc).isoformat()
    cancel_ev = threading.Event()

    def _job_path(rid: str) -> str:
        # Avoid url_for here/in watcher threads (no request/app context).
        return f"/job/{rid}"

    child_ids: list[str] = []
    child_meta: list[dict[str, Any]] = []
    for mode in modes:
        child_payload = dict(payload)
        child_payload["parallel_mode"] = mode
        child_payload.pop("parallel_modes", None)
        cmd, summary = _build_ipfix_command(child_payload)
        summary["parent_run_id"] = parent_id
        summary["multi_mode"] = True
        child_id = _enqueue_ipfix_run(cmd, summary)
        child_ids.append(child_id)
        child_meta.append({
            "run_id": child_id,
            "parallel_mode": mode,
            "job_url": _job_path(child_id),
        })

    parent_summary = {
        "traffic_mode": str(payload.get("traffic_mode") or "live"),
        "pc_ip": str(payload.get("pc_ip") or ""),
        "parallel_modes": list(modes),
        "child_run_ids": list(child_ids),
        "children": child_meta,
        "vm_count": len(payload.get("selected_ips") or []),
        "multi_mode": True,
        "thread_count": payload.get("thread_count"),
        "rate": payload.get("rate"),
        "proto": payload.get("proto"),
        "pattern": payload.get("pattern"),
        "loop_count": payload.get("loop_count") or 1,
    }
    with open(log_dir / "file_1.log", "w", encoding="utf-8") as fh:
        fh.write(
            f"{queued_at} [INFO] IPFIX multi-mode parent: modes={','.join(modes)} "
            f"children={','.join(child_ids)}\n"
        )

    with runs_lock:
        runs[parent_id] = {
            "status": "running",
            "log_path": str(log_dir),
            "error": "",
            "base_url": "",
            "pc_host": str(payload.get("pc_ip") or ""),
            "pc_host_key": _pc_host_key(str(payload.get("pc_ip") or "")),
            "queued_at": queued_at,
            "running_started_at": queued_at,
            "cancel_event": cancel_ev,
            "job_kind": "ipfix_multi",
            "job_details": dict(parent_summary),
            "summary": dict(parent_summary),
            "child_run_ids": list(child_ids),
        }

    def _parent_watch() -> None:
        try:
            while True:
                if cancel_ev.is_set():
                    with runs_lock:
                        for cid in child_ids:
                            child = runs.get(cid)
                            if child and isinstance(child.get("cancel_event"), threading.Event):
                                child["cancel_event"].set()
                statuses = []
                agg = {
                    "completed_flows": 0, "successful_flows": 0, "failed_flows": 0,
                    "asked_rate_per_sec": float(parent_summary.get("rate") or 0),
                    "actual_rate_per_sec": 0.0, "overall_rate_per_sec": 0.0,
                    "elapsed_sec": 0, "plan_flows": 0, "total_flows": 0,
                    "loop_count": int(parent_summary.get("loop_count") or 1),
                    "loops_done": 0, "rate_paced": bool(float(parent_summary.get("rate") or 0) > 0),
                    "children": [],
                }
                rates = []
                with runs_lock:
                    for cid in child_ids:
                        child = runs.get(cid) or {}
                        st = str(child.get("status") or "")
                        statuses.append(st)
                        live = dict(child.get("ipfix_live_stats") or {})
                        mode = (child.get("summary") or {}).get("parallel_mode") or ""
                        agg["completed_flows"] += int(live.get("completed_flows") or 0)
                        agg["successful_flows"] += int(live.get("successful_flows") or 0)
                        agg["failed_flows"] += int(live.get("failed_flows") or 0)
                        agg["plan_flows"] += int(live.get("plan_flows") or 0)
                        agg["total_flows"] += int(live.get("total_flows") or 0)
                        agg["elapsed_sec"] = max(agg["elapsed_sec"], int(live.get("elapsed_sec") or 0))
                        agg["loops_done"] = max(agg["loops_done"], int(live.get("loops_done") or 0))
                        r = float(live.get("actual_rate_per_sec") or 0)
                        if r > 0:
                            rates.append(r)
                        agg["children"].append({
                            "run_id": cid,
                            "parallel_mode": mode,
                            "status": st,
                            "completed_flows": int(live.get("completed_flows") or 0),
                            "successful_flows": int(live.get("successful_flows") or 0),
                            "failed_flows": int(live.get("failed_flows") or 0),
                            "actual_rate_per_sec": r,
                            "job_url": _job_path(cid),
                        })
                    if rates:
                        agg["actual_rate_per_sec"] = round(sum(rates), 3)
                        agg["overall_rate_per_sec"] = agg["actual_rate_per_sec"]
                    row = runs.get(parent_id)
                    if row is not None:
                        row["ipfix_live_stats"] = dict(agg)

                done = all(s in ("complete", "error", "aborted", "done") for s in statuses) and statuses
                if done or (cancel_ev.is_set() and all(s in ("complete", "error", "aborted", "done", "queued") for s in statuses)):
                    with runs_lock:
                        row = runs.get(parent_id)
                        if row is not None and row.get("status") != "error":
                            if cancel_ev.is_set():
                                row["status"] = "aborted"
                                row["error"] = "Cancelled by user."
                            elif any(s == "error" for s in statuses):
                                row["status"] = "complete"
                                row["warning"] = "One or more mode children finished with errors."
                            else:
                                row["status"] = "complete"
                            row["finished_at"] = dt.datetime.now(dt.timezone.utc).isoformat()
                    break
                time.sleep(1.5)
        except Exception as exc:
            IPFIX_LOGGER.exception("IPFIX multi parent watch failed")
            with runs_lock:
                row = runs.get(parent_id)
                if row is not None:
                    row["status"] = "error"
                    row["error"] = str(exc)
                    row["finished_at"] = dt.datetime.now(dt.timezone.utc).isoformat()

    thread = threading.Thread(target=_parent_watch, daemon=True, name=f"ipfix-multi-{parent_id[:12]}")
    with runs_lock:
        if parent_id in runs:
            runs[parent_id]["thread"] = thread
    thread.start()
    return parent_id


@app.route("/api/ipfix/start", methods=["POST"])
def api_ipfix_start():
    """Start IPFIX with one or more parallel modes (multi → parent + children)."""
    payload = request.get_json(silent=True) or {}
    try:
        modes = _normalize_ipfix_modes(payload)
        if len(modes) == 1:
            payload = dict(payload)
            payload["parallel_mode"] = modes[0]
            cmd, summary = _build_ipfix_command(payload)
            run_id = _enqueue_ipfix_run(cmd, summary)
        else:
            # Note: concurrent modes share the same VMs — aggregate rate is not N× single-mode.
            run_id = _enqueue_ipfix_multi_run(payload, modes)
    except (ValueError, FileNotFoundError) as exc:
        return jsonify({"ok": False, "message": str(exc)}), 400
    except Exception as exc:
        IPFIX_LOGGER.exception("Failed to start IPFIX traffic job")
        return jsonify({"ok": False, "message": str(exc)}), 500
    return jsonify({"ok": True, "run_id": run_id, "job_url": url_for("job_status", run_id=run_id), "modes": modes})


@app.route("/api/ipfix/<run_id>")
def api_ipfix_status(run_id: str):
    info = _get_run_info(run_id)
    kind = str(info.get("job_kind") or "") if info else ""
    if not info or kind not in ("ipfix", "ipfix_multi"):
        return jsonify({"ok": False, "message": "IPFIX run not found"}), 404
    text, truncated = _read_ipfix_log(Path(info["log_path"]))
    return jsonify(
        {
            "ok": True,
            "run_id": run_id,
            "status": info.get("status") or "",
            "error": info.get("error") or "",
            "warning": info.get("warning") or "",
            "job_kind": kind,
            "log": text,
            "log_truncated": truncated,
            "summary": info.get("summary"),
            "ipfix_live_stats": info.get("ipfix_live_stats"),
            "child_run_ids": info.get("child_run_ids") or (info.get("summary") or {}).get("child_run_ids") or [],
        }
    )


@app.route("/api/ipfix/<run_id>/cancel", methods=["POST"])
def api_ipfix_cancel(run_id: str):
    with runs_lock:
        info = runs.get(run_id)
        kind = str(info.get("job_kind") or "") if info else ""
        if not info or kind not in ("ipfix", "ipfix_multi"):
            return jsonify({"ok": False, "message": "IPFIX run not found"}), 404
        ev = info.get("cancel_event")
        status = str(info.get("status") or "").lower()
        if not isinstance(ev, threading.Event):
            if status in ("complete", "error", "aborted"):
                return jsonify({"ok": False, "message": f"Run already finished ({status})."}), 400
            return jsonify({"ok": False, "message": "This run cannot be cancelled."}), 400
        ev.set()
        # Parent cancel also stops children.
        if kind == "ipfix_multi":
            for cid in (info.get("child_run_ids") or []):
                child = runs.get(cid)
                if child and isinstance(child.get("cancel_event"), threading.Event):
                    child["cancel_event"].set()
    return jsonify({"ok": True, "message": "Stop requested."})


@app.route("/api/ipfix/<run_id>/teardown", methods=["POST"])
def api_ipfix_teardown(run_id: str):
    """Stop long-lived IPFIX job and optionally flush mock flows."""
    payload = request.get_json(silent=True) or {}
    flush_flows = payload.get("flush_flows", True)
    
    with runs_lock:
        info = runs.get(run_id)
        if not info or str(info.get("job_kind") or "") != "ipfix":
            return jsonify({"ok": False, "message": "IPFIX run not found"}), 404
        
        summary = info.get("summary", {})
        persistence_mode = summary.get("persistence_mode", "oneshot")
        
        # Only allow teardown for long-lived jobs
        if persistence_mode not in ("keepalive", "duration"):
            return jsonify({"ok": False, "message": "Teardown only applies to keep-alive or duration-limited jobs."}), 400
        
        status = str(info.get("status") or "").lower()
        if status in ("complete", "error", "aborted"):
            return jsonify({"ok": False, "message": f"Job already finished ({status})."}), 400
        
        ev = info.get("cancel_event")
        if not isinstance(ev, threading.Event):
            return jsonify({"ok": False, "message": "This job cannot be stopped."}), 400
        
        # Mark for flush if requested
        if flush_flows:
            info["flush_on_stop"] = True
        
        # Signal stop
        ev.set()
    
    return jsonify({"ok": True, "message": "Teardown initiated. Job will stop and flows will be flushed." if flush_flows else "Stop requested."})


@app.route("/api/ipfix/recent")
def api_recent_ipfix_jobs():
    """Get recent IPFIX traffic jobs (last 20)."""
    history = load_records(IPFIX_JOBS_HISTORY_FILE, max_lines=100)
    
    # Merge with in-memory jobs
    with runs_lock:
        for run_id, job_info in runs.items():
            if job_info.get("job_kind") == "ipfix":
                # Add to history if not already there
                if not any(r.get("run_id") == run_id for r in history):
                    history.append({
                        "run_id": run_id,
                        "status": job_info.get("status", ""),
                        "error": job_info.get("error", ""),
                        "queued_at": job_info.get("queued_at", ""),
                        "running_started_at": job_info.get("running_started_at", ""),
                        "finished_at": job_info.get("finished_at", ""),
                        "duration_sec": job_info.get("timing", {}).get("duration_sec", 0),
                        "job_kind": "ipfix",
                        "summary": job_info.get("summary", {}),
                        "log_path": job_info.get("log_path", ""),
                    })
    
    # Sort by queued time (most recent first) and take last 20
    history.sort(key=lambda x: x.get("queued_at", ""), reverse=True)
    recent_jobs = history[:20]

    return jsonify({
        "success": True,
        "jobs": recent_jobs,
    })


@app.route("/api/running-jobs")
def api_running_jobs():
    """Return all currently running/queued jobs across every feature."""
    active: list[dict] = []

    # ── Snapshot / bulk / pipeline / ipfix jobs (in-memory runs dict) ──────
    with runs_lock:
        snapshot = list(runs.items())
    for run_id, info in snapshot:
        status = str(info.get("status") or "").strip().lower()
        if status in ("queued", "running"):
            active.append({
                "run_id": run_id,
                "feature": str(info.get("job_kind") or "snapshot"),
                "status": status,
                "started_at": str(
                    info.get("running_started_at") or info.get("queued_at") or ""
                ),
                "pc_host": str(info.get("pc_host") or ""),
            })

    # ── Log-fetch jobs ──────────────────────────────────────────────────────
    with _log_jobs_lock:
        log_snap = list(_log_jobs.items())
    for job_id, info in log_snap:
        status = str(info.get("status") or "").strip().lower()
        if status == "running":
            active.append({
                "run_id": job_id,
                "feature": "log_fetch",
                "status": status,
                "started_at": str(info.get("start_time") or ""),
                "pc_host": str(info.get("pc_ip") or ""),
            })

    return jsonify({"ok": True, "count": len(active), "jobs": active})


# ─────────────────────────────────────────────────────────────────────────────
#  SC — Network Log Analyzer
# ─────────────────────────────────────────────────────────────────────────────

SC_ANALYZER_SCRIPT_PATH = Path(__file__).parent / "analyze_network_log_receiver.py"
SC_PIPELINE_ANALYZER_SCRIPT_PATH = Path(__file__).parent / "analyze_sc_pipeline_logs.py"
SC_JOBS_HISTORY_FILE = PROJECT_DIR / "data" / "sc_jobs_history.jsonl"
SC_JOBS_HISTORY_FILE.parent.mkdir(exist_ok=True)


def _compact_sc_summary(summary: dict) -> dict:
    """Return a compact summary safe for writing to SC_JOBS_HISTORY_FILE.

    Strips ``analysis_result`` (can be 10–20 MB per record) from the dict.
    The full analysis lives on disk as ``network_receiver_analysis.json`` and
    is loaded on-demand by ``_get_run_info`` when a specific job is viewed.
    """
    return {k: v for k, v in summary.items() if k != "analysis_result"}


def _migrate_sc_jobs_history() -> None:
    """One-time migration: rewrite sc_jobs_history.jsonl without analysis_result.

    Runs once at startup if the file is larger than 1 MB.
    """
    if not SC_JOBS_HISTORY_FILE.is_file():
        return
    size = SC_JOBS_HISTORY_FILE.stat().st_size
    if size <= 1_000_000:
        return  # already compact
    SC_LOGGER_NAME = "sc"
    import logging as _logging
    _log = _logging.getLogger(SC_LOGGER_NAME)
    _log.info(
        "SC history file is %.1f MB — compacting (stripping embedded analysis_result)…",
        size / 1_000_000,
    )
    try:
        lines = SC_JOBS_HISTORY_FILE.read_bytes().splitlines()
        compact_lines: list[bytes] = []
        for raw_line in lines:
            raw_line = raw_line.strip()
            if not raw_line:
                continue
            try:
                rec = json.loads(raw_line)
                if "summary" in rec:
                    rec["summary"] = _compact_sc_summary(rec["summary"])
                compact_lines.append(json.dumps(rec, separators=(",", ":"), sort_keys=True).encode())
            except Exception:
                compact_lines.append(raw_line)
        new_content = b"\n".join(compact_lines) + b"\n"
        # Atomic replace via temp file
        tmp = SC_JOBS_HISTORY_FILE.with_suffix(".jsonl.tmp")
        tmp.write_bytes(new_content)
        tmp.replace(SC_JOBS_HISTORY_FILE)
        new_size = SC_JOBS_HISTORY_FILE.stat().st_size
        _log.info(
            "SC history compacted: %.1f MB → %.1f MB (%d records)",
            size / 1_000_000, new_size / 1_000_000, len(compact_lines),
        )
    except Exception as _e:
        _log.warning("Could not compact SC history file: %s", _e)


LOG_FILES["sc"] = OPS_LOG_DIR / "sc.log"
SC_LOGGER = setup_operation_logger("sc", LOG_FILES["sc"])
SC_SECURITY_DATA_DIR = Path("/home/mohan.as1/mohan_helpers/security_central")
_migrate_sc_jobs_history()  # compact existing history file if bloated


def _analyze_sc_reports(data_dir: Path) -> dict[str, Any]:
    """Analyse all SC JSON report files in *data_dir* and return a structured dict."""
    import re as _re

    result: dict[str, Any] = {"data_dir": str(data_dir), "files_found": {}}

    # ── 1. sc_categories_and_vms.json ────────────────────────────────────────
    cats_path = data_dir / "sc_categories_and_vms.json"
    vm_analysis: dict[str, Any] = {}
    if cats_path.is_file():
        result["files_found"]["sc_categories_and_vms"] = True
        cats_data = json.loads(cats_path.read_text())
        pairs = cats_data.get("pairs", [])
        l1_cats = cats_data.get("level1_categories", [])
        l2_cats = cats_data.get("level2_categories", [])

        overall_l1: dict[str, int] = {}
        clusters: dict[str, int] = {}
        projects: dict[str, int] = {}
        vlans: dict[str, int] = {}
        l2_values: dict[str, int] = {}
        cat_key_counts: dict[str, int] = {}
        seen_vms: set[str] = set()
        vm_l2_any_assigned: set[str] = set()  # VMs with L2 ASSIGNED in any pair

        pairs_summary: list[dict] = []
        for p in pairs:
            l1_name = (p.get("level1") or {}).get("displayName", "?")
            l2_name = (p.get("level2") or {}).get("displayName", "?")
            vms = p.get("vms", [])
            p_l1: dict[str, int] = {}
            p_l2: dict[str, int] = {}
            for vm in vms:
                vm_id = vm.get("vm_id", "")
                s1 = vm.get("level1_assignment_status", "?")
                s2 = vm.get("level2_assignment_status", "?")
                cl = vm.get("cluster_name", "?")
                pr = vm.get("project_name", "?")
                vl = vm.get("vlan_id", "?")
                l2v = vm.get("level2_assignment_value_display_name")
                p_l1[s1] = p_l1.get(s1, 0) + 1
                p_l2[s2] = p_l2.get(s2, 0) + 1
                if s2 == "ASSIGNED":
                    vm_l2_any_assigned.add(vm_id)
                if vm_id not in seen_vms:
                    seen_vms.add(vm_id)
                    overall_l1[s1] = overall_l1.get(s1, 0) + 1
                    clusters[cl] = clusters.get(cl, 0) + 1
                    projects[pr] = projects.get(pr, 0) + 1
                    vlans[vl] = vlans.get(vl, 0) + 1
                if l2v:
                    l2_values[l2v] = l2_values.get(l2v, 0) + 1
                for cat in vm.get("categories", []):
                    kd = cat.get("keyDisplayName", "?")
                    cat_key_counts[kd] = cat_key_counts.get(kd, 0) + 1

            total = len(vms)
            assigned_l2 = p_l2.get("ASSIGNED", 0)
            pairs_summary.append({
                "level1": l1_name,
                "level2": l2_name,
                "total_vms": total,
                "l1_statuses": p_l1,
                "l2_statuses": p_l2,
                "l2_assigned_pct": round(assigned_l2 / total * 100, 1) if total else 0,
                "error": p.get("error"),
            })

        total_unique = len(seen_vms)
        total_l2_any = len(vm_l2_any_assigned)
        overall_l2 = {"ASSIGNED": total_l2_any, "UNCATEGORIZED": total_unique - total_l2_any}
        vm_analysis = {
            "total_l1_categories": len(l1_cats),
            "total_l2_categories": len(l2_cats),
            "total_pairs": len(pairs),
            "total_unique_vms": total_unique,
            "overall_l1_statuses": overall_l1,
            "overall_l2_statuses": overall_l2,
            "l2_assignment_rate_pct": round(total_l2_any / total_unique * 100, 2) if total_unique else 0,
            "clusters": dict(sorted(clusters.items(), key=lambda x: -x[1])),
            "projects": dict(sorted(projects.items(), key=lambda x: -x[1])),
            "vlans": dict(sorted(vlans.items(), key=lambda x: -x[1])),
            "l2_assigned_values": dict(sorted(l2_values.items(), key=lambda x: -x[1])),
            "category_key_usage": dict(sorted(cat_key_counts.items(), key=lambda x: -x[1])),
            "pairs_summary": pairs_summary,
        }
    result["vm_assignment"] = vm_analysis

    # ── 2. audits_list.json ───────────────────────────────────────────────────
    audits_path = data_dir / "audits_list.json"
    audits_analysis: dict[str, Any] = {}
    if audits_path.is_file():
        result["files_found"]["audits_list"] = True
        aud_data = json.loads(audits_path.read_text())
        items = aud_data.get("items", [])
        by_sev: dict[str, int] = {}
        by_cat: dict[str, int] = {}
        by_type: dict[str, int] = {}
        by_rule_type: dict[str, int] = {}
        policies: dict[str, int] = {}
        for it in items:
            sev = it.get("severity", "?")
            cat = it.get("category", "?")
            tp = it.get("type", "?")
            rt = it.get("ruleType", "?")
            by_sev[sev] = by_sev.get(sev, 0) + 1
            by_cat[cat] = by_cat.get(cat, 0) + 1
            by_type[tp] = by_type.get(tp, 0) + 1
            by_rule_type[rt] = by_rule_type.get(rt, 0) + 1
            for pol in it.get("policies", []):
                pn = pol.get("policyName", "?")
                policies[pn] = policies.get(pn, 0) + 1
        audits_analysis = {
            "total": len(items),
            "by_severity": dict(sorted(by_sev.items(), key=lambda x: -x[1])),
            "by_category": dict(sorted(by_cat.items(), key=lambda x: -x[1])),
            "by_type": dict(sorted(by_type.items(), key=lambda x: -x[1])),
            "by_rule_type": dict(sorted(by_rule_type.items(), key=lambda x: -x[1])),
            "policy_coverage": dict(sorted(policies.items(), key=lambda x: -x[1])),
            "unique_policies": len(policies),
        }
    result["audits"] = audits_analysis

    # ── 3. query_results.json ─────────────────────────────────────────────────
    qr_path = data_dir / "query_results.json"
    query_analysis: dict[str, Any] = {}
    if qr_path.is_file():
        result["files_found"]["query_results"] = True
        qr_data = json.loads(qr_path.read_text())
        success_items = qr_data.get("success", [])
        failed_items = qr_data.get("failed", {})
        total_failed = sum(len(v) if isinstance(v, list) else 1 for v in failed_items.values()) if isinstance(failed_items, dict) else len(failed_items)
        total_success = len(success_items)
        total = total_success + total_failed

        by_dataset: dict[str, int] = {}
        entity_counts: dict[str, int] = {}
        for it in success_items:
            ds = it.get("dataset", "?")
            by_dataset[ds] = by_dataset.get(ds, 0) + 1
            q = it.get("query", "")
            m = _re.search(r'FROM\s+(NX\.\w+)', q, _re.I) or _re.search(r'SELECT\s+(NX\.\w+)', q, _re.I)
            entity = m.group(1) if m else "other"
            entity_counts[entity] = entity_counts.get(entity, 0) + 1

        failed_reasons: dict[str, int] = {}
        if isinstance(failed_items, dict):
            for reason, items_list in failed_items.items():
                cnt = len(items_list) if isinstance(items_list, list) else 1
                failed_reasons[reason[:120]] = cnt

        query_analysis = {
            "total_success": total_success,
            "total_failed": total_failed,
            "total": total,
            "success_rate_pct": round(total_success / total * 100, 1) if total else 0,
            "by_dataset": dict(sorted(by_dataset.items(), key=lambda x: -x[1])),
            "top_entities": [
                {"entity": k, "count": v}
                for k, v in sorted(entity_counts.items(), key=lambda x: -x[1])[:20]
            ],
            "unique_entities": len(entity_counts),
            "failed_reasons": failed_reasons,
        }
    result["queries"] = query_analysis

    # ── 4. autocomplete_queries.json ──────────────────────────────────────────
    ac_path = data_dir / "autocomplete_queries.json"
    if ac_path.is_file():
        result["files_found"]["autocomplete_queries"] = True
        try:
            ac_data = json.loads(ac_path.read_text())
            if isinstance(ac_data, list):
                entities_ac: dict[str, int] = {}
                for q in ac_data:
                    if not isinstance(q, str):
                        continue
                    m = _re.search(r'FROM\s+(NX\.\w+)', q, _re.I)
                    if m:
                        e = m.group(1)
                        entities_ac[e] = entities_ac.get(e, 0) + 1
                result["autocomplete_queries"] = {
                    "total": len(ac_data),
                    "top_entities": [
                        {"entity": k, "count": v}
                        for k, v in sorted(entities_ac.items(), key=lambda x: -x[1])[:15]
                    ],
                }
        except Exception:
            result["files_found"]["autocomplete_queries"] = "parse_error"

    return result


def _enqueue_sc_network_analyzer_run(payload: dict) -> str:
    """Create and start a background SC network-log-analyzer job."""
    run_id, log_path = _allocate_run_id_and_path("sc_na")
    queued_at = dt.datetime.now(dt.timezone.utc).isoformat()
    cancel_ev = threading.Event()
    pc_ip = str(payload.get("pc_ip") or "").strip()
    summary_init: dict[str, Any] = {
        "pc_ip": pc_ip,
        "fetch_fresh": bool(payload.get("fetch_fresh", False)),
        "log_file": str(payload.get("log_file") or ""),
    }
    with runs_lock:
        runs[run_id] = {
            "status": "queued",
            "log_path": str(log_path),
            "error": "",
            "base_url": "",
            "pc_host": pc_ip,
            "pc_host_key": _pc_host_key(pc_ip),
            "queued_at": queued_at,
            "cancel_event": cancel_ev,
            "job_kind": "sc_network_analyzer",
            "job_details": dict(payload),
            "summary": dict(summary_init),
        }

    def _worker() -> None:
        with runs_lock:
            if run_id in runs:
                runs[run_id]["status"] = "running"
                runs[run_id]["running_started_at"] = dt.datetime.now(dt.timezone.utc).isoformat()
        start_ts = dt.datetime.now(dt.timezone.utc)
        exit_code = 1
        proc: subprocess.Popen | None = None

        try:
            _fetch_fresh = bool(payload.get("fetch_fresh", False))
            _pc_ip       = str(payload.get("pc_ip") or "").strip()
            _pc_user     = str(payload.get("username") or "nutanix").strip()
            _pc_pass     = str(payload.get("password") or "")
            _log_file    = str(payload.get("log_file") or "").strip()
            _proc_file   = str(payload.get("processor_file") or "").strip()
            _kubeconfig  = str(payload.get("kubeconfig") or "").strip()

            out_dir = RUN_LOG_DIR / run_id
            out_dir.mkdir(parents=True, exist_ok=True)

            cmd: list[str] = [sys.executable, str(SC_ANALYZER_SCRIPT_PATH)]
            if _fetch_fresh:
                cmd += ["--fetch-fresh", "--pc-ip", _pc_ip, "--pc-user", _pc_user, "--pc-pass", _pc_pass]
                kc_path = _kubeconfig if _kubeconfig else str(out_dir / "pc_kube.txt")
                cmd += ["--kubeconfig", kc_path]
                cmd += ["--receiver", str(out_dir / "file.log")]
                _pod_kws = str(payload.get("pod_keywords") or "").strip()
                if _pod_kws:
                    cmd += ["--pod-keywords", _pod_kws]
            else:
                cmd += ["--no-fetch-fresh"]
                if _log_file:
                    cmd += ["--receiver", _log_file]
                if _kubeconfig:
                    cmd += ["--kubeconfig", _kubeconfig]
            if _proc_file:
                cmd += ["--processor", _proc_file]
            cmd += ["--out-dir", str(out_dir)]

            _since = str(payload.get("since") or "").strip()
            _until = str(payload.get("until") or "").strip()
            if _since:
                cmd += ["--since", _since]
            if _until:
                cmd += ["--until", _until]

            env = dict(os.environ)
            env["PYTHONUNBUFFERED"] = "1"

            with open(log_path, "w", encoding="utf-8") as log_fh:
                log_fh.write(
                    f"{start_ts.isoformat()} [INFO] SC Network Log Analyzer job started\n"
                    f"{start_ts.isoformat()} [INFO] PC IP: {_pc_ip}\n"
                    f"{start_ts.isoformat()} [INFO] Fetch fresh: {_fetch_fresh}\n"
                    f"{start_ts.isoformat()} [INFO] Output dir: {out_dir}\n"
                    + (f"{start_ts.isoformat()} [INFO] Time range: since={_since or 'start'}  until={_until or 'now'}\n" if _since or _until else "")
                    + "\n"
                )
                log_fh.flush()

                proc = subprocess.Popen(
                    cmd,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.STDOUT,
                    text=True,
                    bufsize=1,
                    env=env,
                )
                with runs_lock:
                    if run_id in runs:
                        runs[run_id]["process"] = proc

                for line in (proc.stdout or []):
                    log_fh.write(line)
                    log_fh.flush()
                    if cancel_ev.is_set() and proc.poll() is None:
                        proc.terminate()
                        break

                try:
                    exit_code = proc.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    exit_code = proc.wait()

            if exit_code == 0:
                json_out = out_dir / "network_receiver_analysis.json"
                if json_out.is_file():
                    try:
                        analysis = json.loads(json_out.read_text(encoding="utf-8"))
                        with runs_lock:
                            if run_id in runs:
                                runs[run_id]["summary"] = {
                                    "pc_ip": _pc_ip,
                                    "fetch_fresh": _fetch_fresh,
                                    "analysis_result": analysis,
                                    "output_dir": str(out_dir),
                                    "json_output": str(json_out),
                                    "hourly_csv": str(out_dir / "network_receiver_hourly.csv"),
                                    "batches_csv": str(out_dir / "network_receiver_batches.csv"),
                                    "markdown_report": str(out_dir / "network_receiver_analysis.md"),
                                }
                    except Exception as parse_exc:
                        SC_LOGGER.warning("Could not parse analysis JSON: %s", parse_exc)

        except Exception as exc:
            SC_LOGGER.exception("SC network analyzer job failed")
            with open(log_path, "a", encoding="utf-8") as fh:
                fh.write(f"\n{dt.datetime.now(dt.timezone.utc).isoformat()} [ERROR] {exc}\n")
            with runs_lock:
                if run_id in runs:
                    runs[run_id]["status"] = "error"
                    runs[run_id]["error"] = str(exc)
                    runs[run_id]["finished_at"] = dt.datetime.now(dt.timezone.utc).isoformat()
            return
        finally:
            duration_sec = max(0.0, (dt.datetime.now(dt.timezone.utc) - start_ts).total_seconds())
            finished_at = dt.datetime.now(dt.timezone.utc).isoformat()
            with runs_lock:
                row = runs.get(run_id)
                if row is not None:
                    if row.get("status") not in ("error", "aborted"):
                        if cancel_ev.is_set():
                            row["status"] = "aborted"
                            row["error"] = "Cancelled by user."
                        elif exit_code == 0:
                            row["status"] = "complete"
                        else:
                            row["status"] = "error"
                            if not row.get("error"):
                                row["error"] = f"Analyzer script exited with code {exit_code}"
                    row["finished_at"] = finished_at
                    row["timing"] = {"duration_sec": float(duration_sec)}
                    row.pop("process", None)
                    row.pop("cancel_event", None)

                    try:
                        append_record(SC_JOBS_HISTORY_FILE, {
                            "run_id": run_id,
                            "status": row.get("status", "complete"),
                            "error": row.get("error", ""),
                            "queued_at": row.get("queued_at", ""),
                            "running_started_at": row.get("running_started_at", ""),
                            "finished_at": finished_at,
                            "duration_sec": float(duration_sec),
                            "job_kind": "sc_network_analyzer",
                            "summary": _compact_sc_summary(row.get("summary") or {}),
                            "log_path": str(log_path),
                        })
                    except Exception:
                        pass
                    append_record(HISTORY_FILE, {
                        "run_id": run_id,
                        "job_kind": "sc_network_analyzer",
                        "pc_host": pc_ip,
                        "pc_host_key": _pc_host_key(pc_ip),
                        "at": finished_at,
                        "duration_sec": float(duration_sec),
                        "succeeded": 1 if exit_code == 0 and not cancel_ev.is_set() else 0,
                        "failed": 0 if exit_code == 0 and not cancel_ev.is_set() else 1,
                    })

    t = threading.Thread(target=_worker, daemon=True, name=f"sc-na-{run_id}")
    t.start()
    with runs_lock:
        if run_id in runs:
            runs[run_id]["thread"] = t
    return run_id


def _enqueue_sc_security_analyzer_run(payload: dict) -> str:
    """Create and start a background SC security-reports analyzer job (runs in thread)."""
    run_id, log_path = _allocate_run_id_and_path("sc_sec")
    queued_at = dt.datetime.now(dt.timezone.utc).isoformat()
    data_dir_str = str(payload.get("data_dir") or SC_SECURITY_DATA_DIR)
    summary_init: dict[str, Any] = {
        "data_dir": data_dir_str,
        "files": list(payload.get("files", [])),
    }
    with runs_lock:
        runs[run_id] = {
            "status": "queued",
            "log_path": str(log_path),
            "error": "",
            "base_url": "",
            "pc_host": "",
            "pc_host_key": "",
            "queued_at": queued_at,
            "job_kind": "sc_security_analyzer",
            "job_details": dict(payload),
            "summary": dict(summary_init),
        }

    def _worker() -> None:
        with runs_lock:
            if run_id in runs:
                runs[run_id]["status"] = "running"
                runs[run_id]["running_started_at"] = dt.datetime.now(dt.timezone.utc).isoformat()
        start_ts = dt.datetime.now(dt.timezone.utc)
        try:
            data_dir = Path(data_dir_str)
            with open(log_path, "w", encoding="utf-8") as fh:
                fh.write(f"{start_ts.isoformat()} [INFO] SC Security Reports Analyzer started\n")
                fh.write(f"{start_ts.isoformat()} [INFO] Data directory: {data_dir}\n")
                fh.flush()

                # Run analysis
                analysis = _analyze_sc_reports(data_dir)

                fh.write(f"{dt.datetime.now(dt.timezone.utc).isoformat()} [INFO] Analysis complete\n")
                # Write summary to log
                vm = analysis.get("vm_assignment", {})
                aud = analysis.get("audits", {})
                qr = analysis.get("queries", {})
                fh.write(f"  VM data: {vm.get('total_unique_vms', 0)} unique VMs, "
                         f"{vm.get('total_pairs', 0)} pairs, "
                         f"L2 assignment rate: {vm.get('l2_assignment_rate_pct', 0):.1f}%\n")
                fh.write(f"  Audits: {aud.get('total', 0)} rules\n")
                fh.write(f"  Queries: {qr.get('total_success', 0)} success / {qr.get('total_failed', 0)} failed\n")
                fh.flush()

            with runs_lock:
                if run_id in runs:
                    runs[run_id]["summary"] = {
                        "data_dir": data_dir_str,
                        "analysis_result": analysis,
                    }
                    runs[run_id]["status"] = "complete"
                    runs[run_id]["finished_at"] = dt.datetime.now(dt.timezone.utc).isoformat()

        except Exception as exc:
            SC_LOGGER.exception("SC security analyzer job failed")
            with open(log_path, "a", encoding="utf-8") as fh:
                fh.write(f"\n{dt.datetime.now(dt.timezone.utc).isoformat()} [ERROR] {exc}\n")
            with runs_lock:
                if run_id in runs:
                    runs[run_id]["status"] = "error"
                    runs[run_id]["error"] = str(exc)
                    runs[run_id]["finished_at"] = dt.datetime.now(dt.timezone.utc).isoformat()
        finally:
            duration_sec = max(0.0, (dt.datetime.now(dt.timezone.utc) - start_ts).total_seconds())
            finished_at = dt.datetime.now(dt.timezone.utc).isoformat()
            with runs_lock:
                row = runs.get(run_id)
                if row is not None:
                    row["timing"] = {"duration_sec": float(duration_sec)}
                    row.pop("cancel_event", None)
                    try:
                        append_record(SC_JOBS_HISTORY_FILE, {
                            "run_id": run_id,
                            "status": row.get("status", "complete"),
                            "error": row.get("error", ""),
                            "queued_at": row.get("queued_at", ""),
                            "running_started_at": row.get("running_started_at", ""),
                            "finished_at": finished_at,
                            "duration_sec": float(duration_sec),
                            "job_kind": "sc_security_analyzer",
                            "summary": {
                                "data_dir": data_dir_str,
                                "analysis_result": row.get("summary", {}).get("analysis_result", {}),
                            },
                            "log_path": str(log_path),
                        })
                    except Exception:
                        pass
                    append_record(HISTORY_FILE, {
                        "run_id": run_id,
                        "job_kind": "sc_security_analyzer",
                        "at": finished_at,
                        "duration_sec": float(duration_sec),
                    })

    t = threading.Thread(target=_worker, daemon=True, name=f"sc-sec-{run_id}")
    t.start()
    with runs_lock:
        if run_id in runs:
            runs[run_id]["thread"] = t
    return run_id
    """Create and start a background SC network-log-analyzer job."""
    run_id, log_path = _allocate_run_id_and_path("sc_na")
    queued_at = dt.datetime.now(dt.timezone.utc).isoformat()
    cancel_ev = threading.Event()
    pc_ip = str(payload.get("pc_ip") or "").strip()
    summary_init: dict[str, Any] = {
        "pc_ip": pc_ip,
        "fetch_fresh": bool(payload.get("fetch_fresh", False)),
        "log_file": str(payload.get("log_file") or ""),
    }
    with runs_lock:
        runs[run_id] = {
            "status": "queued",
            "log_path": str(log_path),
            "error": "",
            "base_url": "",
            "pc_host": pc_ip,
            "pc_host_key": _pc_host_key(pc_ip),
            "queued_at": queued_at,
            "cancel_event": cancel_ev,
            "job_kind": "sc_network_analyzer",
            "job_details": dict(payload),
            "summary": dict(summary_init),
        }

    def _worker() -> None:
        with runs_lock:
            if run_id in runs:
                runs[run_id]["status"] = "running"
                runs[run_id]["running_started_at"] = dt.datetime.now(dt.timezone.utc).isoformat()
        start_ts = dt.datetime.now(dt.timezone.utc)
        exit_code = 1
        proc: subprocess.Popen | None = None

        try:
            _fetch_fresh = bool(payload.get("fetch_fresh", False))
            _pc_ip       = str(payload.get("pc_ip") or "").strip()
            _pc_user     = str(payload.get("username") or "nutanix").strip()
            _pc_pass     = str(payload.get("password") or "")
            _log_file    = str(payload.get("log_file") or "").strip()
            _proc_file   = str(payload.get("processor_file") or "").strip()
            _kubeconfig  = str(payload.get("kubeconfig") or "").strip()

            # Per-job output directory inside the runs log dir
            out_dir = RUN_LOG_DIR / run_id
            out_dir.mkdir(parents=True, exist_ok=True)

            cmd: list[str] = [sys.executable, str(SC_ANALYZER_SCRIPT_PATH)]
            if _fetch_fresh:
                cmd += ["--fetch-fresh", "--pc-ip", _pc_ip, "--pc-user", _pc_user, "--pc-pass", _pc_pass]
                kc_path = _kubeconfig if _kubeconfig else str(out_dir / "pc_kube.txt")
                cmd += ["--kubeconfig", kc_path]
                cmd += ["--receiver", str(out_dir / "file.log")]
            else:
                cmd += ["--no-fetch-fresh"]
                if _log_file:
                    cmd += ["--receiver", _log_file]
                if _kubeconfig:
                    cmd += ["--kubeconfig", _kubeconfig]
            if _proc_file:
                cmd += ["--processor", _proc_file]
            cmd += ["--out-dir", str(out_dir)]

            env = dict(os.environ)
            env["PYTHONUNBUFFERED"] = "1"

            with open(log_path, "w", encoding="utf-8") as log_fh:
                log_fh.write(
                    f"{start_ts.isoformat()} [INFO] SC Network Log Analyzer job started\n"
                    f"{start_ts.isoformat()} [INFO] PC IP: {_pc_ip}\n"
                    f"{start_ts.isoformat()} [INFO] Fetch fresh: {_fetch_fresh}\n"
                    f"{start_ts.isoformat()} [INFO] Output dir: {out_dir}\n"
                    f"{start_ts.isoformat()} [INFO] Command: {' '.join(cmd[:5])} ...\n\n"
                )
                log_fh.flush()

                proc = subprocess.Popen(
                    cmd,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.STDOUT,
                    text=True,
                    bufsize=1,
                    env=env,
                )
                with runs_lock:
                    if run_id in runs:
                        runs[run_id]["process"] = proc

                for line in (proc.stdout or []):
                    log_fh.write(line)
                    log_fh.flush()
                    if cancel_ev.is_set() and proc.poll() is None:
                        proc.terminate()
                        break

                try:
                    exit_code = proc.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    exit_code = proc.wait()

            # Read analysis results if script succeeded
            if exit_code == 0:
                json_out = out_dir / "network_receiver_analysis.json"
                if json_out.is_file():
                    try:
                        analysis = json.loads(json_out.read_text(encoding="utf-8"))
                        with runs_lock:
                            if run_id in runs:
                                runs[run_id]["summary"] = {
                                    "pc_ip": _pc_ip,
                                    "fetch_fresh": _fetch_fresh,
                                    "analysis_result": analysis,
                                    "output_dir": str(out_dir),
                                    "json_output": str(json_out),
                                    "hourly_csv": str(out_dir / "network_receiver_hourly.csv"),
                                    "batches_csv": str(out_dir / "network_receiver_batches.csv"),
                                    "markdown_report": str(out_dir / "network_receiver_analysis.md"),
                                }
                    except Exception as parse_exc:
                        SC_LOGGER.warning("Could not parse analysis JSON: %s", parse_exc)

        except Exception as exc:
            SC_LOGGER.exception("SC network analyzer job failed")
            with open(log_path, "a", encoding="utf-8") as fh:
                fh.write(f"\n{dt.datetime.now(dt.timezone.utc).isoformat()} [ERROR] {exc}\n")
            with runs_lock:
                if run_id in runs:
                    runs[run_id]["status"] = "error"
                    runs[run_id]["error"] = str(exc)
                    runs[run_id]["finished_at"] = dt.datetime.now(dt.timezone.utc).isoformat()
            return
        finally:
            duration_sec = max(0.0, (dt.datetime.now(dt.timezone.utc) - start_ts).total_seconds())
            finished_at = dt.datetime.now(dt.timezone.utc).isoformat()
            with runs_lock:
                row = runs.get(run_id)
                if row is not None:
                    if row.get("status") not in ("error", "aborted"):
                        if cancel_ev.is_set():
                            row["status"] = "aborted"
                            row["error"] = "Cancelled by user."
                        elif exit_code == 0:
                            row["status"] = "complete"
                        else:
                            row["status"] = "error"
                            if not row.get("error"):
                                row["error"] = f"Analyzer script exited with code {exit_code}"
                    row["finished_at"] = finished_at
                    row["timing"] = {"duration_sec": float(duration_sec)}
                    row.pop("process", None)
                    row.pop("cancel_event", None)

                    history_record = {
                        "run_id": run_id,
                        "status": row.get("status", "complete"),
                        "error": row.get("error", ""),
                        "queued_at": row.get("queued_at", ""),
                        "running_started_at": row.get("running_started_at", ""),
                        "finished_at": finished_at,
                        "duration_sec": float(duration_sec),
                        "job_kind": "sc_network_analyzer",
                        "summary": _compact_sc_summary(row.get("summary") or {}),
                        "log_path": str(log_path),
                    }
                    try:
                        append_record(SC_JOBS_HISTORY_FILE, history_record)
                    except Exception:
                        pass
                    append_record(
                        HISTORY_FILE,
                        {
                            "run_id": run_id,
                            "job_kind": "sc_network_analyzer",
                            "pc_host": pc_ip,
                            "pc_host_key": _pc_host_key(pc_ip),
                            "at": finished_at,
                            "duration_sec": float(duration_sec),
                            "succeeded": 1 if exit_code == 0 and not cancel_ev.is_set() else 0,
                            "failed": 0 if exit_code == 0 and not cancel_ev.is_set() else 1,
                        },
                    )

    t = threading.Thread(target=_worker, daemon=True, name=f"sc-na-{run_id}")
    t.start()
    with runs_lock:
        if run_id in runs:
            runs[run_id]["thread"] = t
    return run_id


def _enqueue_sc_pipeline_analyzer_run(payload: dict) -> str:
    """Create and start a background SC pipeline pod-log-analyzer job."""
    run_id, log_path = _allocate_run_id_and_path("sc_pl")
    queued_at = dt.datetime.now(dt.timezone.utc).isoformat()
    cancel_ev = threading.Event()
    summary_init: dict[str, Any] = {
        "pc_ip": str(payload.get("pc_ip") or ""),
        "fetch_fresh": bool(payload.get("fetch_fresh", False)),
        "pod_logs_dir": str(payload.get("pod_logs_dir") or ""),
    }
    with runs_lock:
        runs[run_id] = {
            "status": "queued",
            "log_path": str(log_path),
            "error": "",
            "queued_at": queued_at,
            "cancel_event": cancel_ev,
            "job_kind": "sc_pipeline_analyzer",
            "job_details": dict(payload),
            "summary": dict(summary_init),
        }

    def _worker() -> None:
        with runs_lock:
            if run_id in runs:
                runs[run_id]["status"] = "running"
                runs[run_id]["running_started_at"] = dt.datetime.now(dt.timezone.utc).isoformat()
        start_ts = dt.datetime.now(dt.timezone.utc)
        exit_code = 1
        proc: subprocess.Popen | None = None
        try:
            out_dir = RUN_LOG_DIR / run_id
            out_dir.mkdir(parents=True, exist_ok=True)
            out_json = out_dir / "sc_pipeline_analysis.json"

            _fetch_fresh  = bool(payload.get("fetch_fresh", False))
            _pc_ip        = str(payload.get("pc_ip") or "").strip()
            _pc_user      = str(payload.get("username") or "nutanix").strip()
            _pc_pass      = str(payload.get("password") or "")
            _since        = str(payload.get("since") or "").strip()
            _until        = str(payload.get("until") or "").strip()
            _pod_logs_dir = str(payload.get("pod_logs_dir") or "").strip()
            # kubeconfig is saved per-run; reused on subsequent runs from same out_dir
            _kc_path      = str(out_dir / "pc_kube.txt")

            cmd = [sys.executable, str(SC_PIPELINE_ANALYZER_SCRIPT_PATH)]
            if _fetch_fresh:
                # Fetch kubeconfig from PC via mspctl (same as Network Log Analyzer)
                # then copy logs from Fluentd aggregator pod
                cmd += ["--fetch-fresh", "--pc-ip", _pc_ip,
                        "--pc-user", _pc_user, "--pc-pass", _pc_pass,
                        "--kubeconfig", _kc_path]
                # cluster defaults to "nc" inside the script; only pass if overridden
                _cluster = str(payload.get("cluster") or "").strip()
                if _cluster:
                    cmd += ["--cluster", _cluster]
            else:
                cmd += ["--pod-logs-dir", _pod_logs_dir]

            if _since:
                cmd += ["--since", _since]
            if _until:
                cmd += ["--until", _until]

            cmd += ["--out-dir", str(out_dir), "--out", "sc_pipeline_analysis.json"]

            env = dict(os.environ)
            env["PYTHONUNBUFFERED"] = "1"
            with open(log_path, "w", encoding="utf-8") as log_fh:
                log_fh.write(
                    f"{start_ts.isoformat()} [INFO] SC Pipeline Pod Log Analyzer started\n"
                    f"{start_ts.isoformat()} [INFO] Fetch fresh: {_fetch_fresh}\n"
                    + (f"{start_ts.isoformat()} [INFO] PC IP: {_pc_ip} (kubeconfig via mspctl → Fluentd kubectl cp)\n" if _fetch_fresh else "")
                    + (f"{start_ts.isoformat()} [INFO] Pod logs dir: {_pod_logs_dir}\n" if not _fetch_fresh else "")
                    + f"{start_ts.isoformat()} [INFO] Output dir: {out_dir}\n\n"
                )
                log_fh.flush()
                proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                        text=True, bufsize=1, env=env)
                with runs_lock:
                    if run_id in runs:
                        runs[run_id]["process"] = proc
                for line in (proc.stdout or []):
                    log_fh.write(line)
                    log_fh.flush()
                    if cancel_ev.is_set() and proc.poll() is None:
                        proc.terminate()
                        break
                try:
                    exit_code = proc.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    exit_code = proc.wait()
            if exit_code == 0 and out_json.is_file():
                try:
                    analysis = json.loads(out_json.read_text(encoding="utf-8"))
                    with runs_lock:
                        if run_id in runs:
                            runs[run_id]["summary"] = {
                                "pc_ip": _pc_ip,
                                "fetch_fresh": _fetch_fresh,
                                "pod_logs_dir": analysis.get("pod_logs_dir") or analysis.get("logs_dir") or _pod_logs_dir,
                                "total_pods": analysis.get("total_pods", 0),
                                "status_counts": analysis.get("status_counts", {}),
                                "issues": len(analysis.get("issues", [])),
                                "output_dir": str(out_dir),
                                "output_json": str(out_json),
                                "analysis_result": analysis,
                            }
                except Exception:
                    pass
        except Exception as exc:
            with runs_lock:
                if run_id in runs:
                    runs[run_id]["error"] = str(exc)
        finally:
            status = "done" if exit_code == 0 else "error"
            finished_at = dt.datetime.now(dt.timezone.utc).isoformat()
            rec: dict[str, Any] = {}
            with runs_lock:
                if run_id in runs:
                    runs[run_id]["status"] = status
                    runs[run_id]["finished_at"] = finished_at
                    runs[run_id]["exit_code"] = exit_code
                    rec = dict(runs[run_id])
                    rec.pop("cancel_event", None)
                    rec.pop("process", None)
                    rec.pop("thread", None)
            if rec:
                try:
                    append_record(SC_JOBS_HISTORY_FILE, {k: v for k, v in rec.items()
                                                         if k not in ("cancel_event", "process", "thread")})
                except Exception:
                    pass

    t = threading.Thread(target=_worker, daemon=True)
    t.start()
    with runs_lock:
        if run_id in runs:
            runs[run_id]["thread"] = t
    return run_id


@app.route("/sc")
def sc_page():
    """Render the SC — Network Log Analyzer page."""
    rows: list[dict[str, Any]] = []
    seen_ids: set[str] = set()

    # 1. Include currently active (queued / running) SC jobs from in-memory runs
    with runs_lock:
        active = list(runs.items())
    for rid, info in active:
        jk = str(info.get("job_kind") or "")
        if jk not in ("sc_network_analyzer", "sc_security_analyzer", "sc_pipeline_analyzer"):
            continue
        status_v = str(info.get("status") or "")
        if status_v not in ("queued", "running"):
            continue
        rows.append({
            "run_id": rid,
            "job_kind": jk,
            "status": status_v,
            "started_at": info.get("running_started_at") or info.get("queued_at") or "",
            "summary": dict(info.get("summary") or {}),
            "job_url": url_for("job_status", run_id=rid),
        })
        seen_ids.add(rid)

    # 2. Load completed SC jobs from the history file (contains full summary data)
    try:
        for rec in load_records(SC_JOBS_HISTORY_FILE, max_lines=200):
            rid = str(rec.get("run_id") or "").strip()
            if not rid or rid in seen_ids:
                continue
            rr = dict(rec)
            rr["job_url"] = url_for("job_status", run_id=rid)
            rr.setdefault(
                "started_at",
                rec.get("running_started_at") or rec.get("queued_at") or rec.get("finished_at") or "",
            )
            rows.append(rr)
            seen_ids.add(rid)
    except Exception:
        pass

    # Newest first, cap at 30
    rows.sort(key=lambda x: x.get("started_at") or x.get("finished_at") or "", reverse=True)
    return render_template("sc.html", sc_recent_jobs=rows[:30])


@app.route("/api/sc/security_reports/start", methods=["POST"])
def api_sc_security_reports_start():
    """Start an SC security-reports analysis job."""
    payload = request.get_json(silent=True) or {}
    data_dir = str(payload.get("data_dir") or SC_SECURITY_DATA_DIR)
    if not Path(data_dir).is_dir():
        return jsonify({"ok": False, "message": f"Data directory not found: {data_dir}"}), 400
    try:
        run_id = _enqueue_sc_security_analyzer_run({"data_dir": data_dir})
    except Exception as exc:
        SC_LOGGER.exception("Failed to enqueue SC security analyzer")
        return jsonify({"ok": False, "message": str(exc)}), 500
    return jsonify({"ok": True, "run_id": run_id, "job_url": url_for("job_status", run_id=run_id)})


@app.route("/api/sc/test_connection", methods=["POST"])
def api_sc_test_connection():
    """Validate SSH connectivity to Prism Central (shared logic with CG test connection)."""
    payload = request.get_json(silent=True) or {}
    pc_ip = _resolve_pc_ip(str(payload.get("pc_ip") or "").strip())
    username = str(payload.get("username") or "").strip()
    password = str(payload.get("password") or "")
    if not pc_ip or not username or not password:
        return jsonify({"success": False, "error": "pc_ip, username, and password are required"}), 400

    cmd = [
        "sshpass", "-p", password,
        "ssh",
        *CG_SSH_OPTIONS,
        f"{username}@{pc_ip}",
        "date",
    ]
    started = time.perf_counter()
    try:
        res = subprocess.run(cmd, capture_output=True, text=True, timeout=15, check=False)
    except subprocess.TimeoutExpired:
        return jsonify({"success": False, "error": "SSH connection timed out after 15 seconds"}), 408
    except FileNotFoundError as exc:
        if "sshpass" in str(exc):
            return jsonify({"success": False, "error": "sshpass is not installed on the server"}), 500
        return jsonify({"success": False, "error": f"Required binary missing: {exc}"}), 500
    except Exception as exc:
        SC_LOGGER.exception("SC test connection failed")
        return jsonify({"success": False, "error": str(exc)}), 500

    connection_time = round(time.perf_counter() - started, 3)
    if res.returncode != 0:
        err = (res.stderr or res.stdout or "").strip() or "SSH command failed"
        return jsonify({"success": False, "error": err, "connection_time": connection_time}), 400
    return jsonify({
        "success": True,
        "pc_ip": pc_ip,
        "connection_time": connection_time,
        "remote_date": (res.stdout or "").strip(),
    })


@app.route("/api/sc/detect_clusters", methods=["POST"])
def api_sc_detect_clusters():
    """SSH into PC and run 'mspctl cls list' to discover available MSP cluster names."""
    payload = request.get_json(silent=True) or {}
    pc_ip    = _resolve_pc_ip(str(payload.get("pc_ip") or "").strip())
    username = str(payload.get("username") or "").strip()
    password = str(payload.get("password") or "")
    if not pc_ip or not username or not password:
        return jsonify({"ok": False, "message": "pc_ip, username, and password are required"}), 400

    cmd = [
        "sshpass", "-p", password,
        "ssh",
        *CG_SSH_OPTIONS,
        f"{username}@{pc_ip}",
        "/usr/local/nutanix/cluster/bin/mspctl cls list",
    ]
    try:
        res = subprocess.run(cmd, capture_output=True, text=True, timeout=20, check=False)
    except subprocess.TimeoutExpired:
        return jsonify({"ok": False, "message": "SSH timed out"}), 408
    except Exception as exc:
        return jsonify({"ok": False, "message": str(exc)}), 500

    raw = (res.stdout or "").strip()
    # Parse cluster names: first column of each non-header line
    clusters: list[str] = []
    for line in raw.splitlines():
        line = line.strip()
        if not line or line.startswith("NAME") or line.startswith("---") or line.startswith("Prism Central"):
            continue
        name = line.split()[0]
        if name:
            clusters.append(name)

    return jsonify({
        "ok": True,
        "clusters": clusters,
        "raw": raw,
        "exit_code": res.returncode,
    })


@app.route("/api/sc/network_log_analyzer/start", methods=["POST"])
def api_sc_network_log_analyzer_start():
    """Start a SC network-log-analyzer background job."""
    payload = request.get_json(silent=True) or {}
    fetch_fresh = bool(payload.get("fetch_fresh", False))
    pc_ip = str(payload.get("pc_ip") or "").strip()
    log_file = str(payload.get("log_file") or "").strip()

    if fetch_fresh and not pc_ip:
        return jsonify({"ok": False, "message": "pc_ip is required when fetch_fresh is true"}), 400
    if not fetch_fresh and not log_file:
        return jsonify({"ok": False, "message": "log_file is required when fetch_fresh is false"}), 400
    if not SC_ANALYZER_SCRIPT_PATH.is_file():
        return jsonify({"ok": False, "message": f"Analyzer script not found: {SC_ANALYZER_SCRIPT_PATH}"}), 500

    try:
        run_id = _enqueue_sc_network_analyzer_run(payload)
    except Exception as exc:
        SC_LOGGER.exception("Failed to enqueue SC analyzer job")
        return jsonify({"ok": False, "message": str(exc)}), 500

    return jsonify({
        "ok": True,
        "run_id": run_id,
        "job_url": url_for("job_status", run_id=run_id),
    })


@app.route("/api/sc/pipeline_analyzer/start", methods=["POST"])
def api_sc_pipeline_analyzer_start():
    """Start an SC pipeline pod-log-analyzer job."""
    payload = request.get_json(silent=True) or {}
    fetch_fresh = bool(payload.get("fetch_fresh", False))
    pc_ip = str(payload.get("pc_ip") or "").strip()
    pod_logs_dir = str(payload.get("pod_logs_dir") or "").strip()

    if fetch_fresh:
        if not pc_ip:
            return jsonify({"ok": False, "message": "pc_ip is required when fetch_fresh is enabled"}), 400
    else:
        if not pod_logs_dir:
            return jsonify({"ok": False, "message": "pod_logs_dir is required when not using fetch_fresh"}), 400
        if not Path(pod_logs_dir).is_dir():
            return jsonify({"ok": False, "message": f"Directory not found: {pod_logs_dir}"}), 400
    if not SC_PIPELINE_ANALYZER_SCRIPT_PATH.is_file():
        return jsonify({"ok": False, "message": f"Analyzer script not found: {SC_PIPELINE_ANALYZER_SCRIPT_PATH}"}), 500
    try:
        run_id = _enqueue_sc_pipeline_analyzer_run(payload)
    except Exception as exc:
        return jsonify({"ok": False, "message": str(exc)}), 500
    return jsonify({"ok": True, "run_id": run_id, "job_url": url_for("job_status", run_id=run_id)})


@app.route("/api/sc/jobs/recent")
def api_sc_jobs_recent():
    """Return recent SC jobs."""
    rows = [r for r in _index_recent_runs(100)
            if str(r.get("job_kind") or "") in (
                "sc_network_analyzer", "sc_security_analyzer", "sc_pipeline_analyzer"
            )][:20]
    return jsonify({"ok": True, "jobs": rows})


# ─────────────────────────────────────────────────────────────────────────────
#  Data Platform Analyzer
# ─────────────────────────────────────────────────────────────────────────────

DP_PIPELINE_SCRIPT = Path(__file__).parent / "analyze_pipeline_flow.sh"
DP_REQUEST_TRACKER_SCRIPT = Path(__file__).parent / "track_request.sh"
DP_THROUGHPUT_SCRIPT = Path(__file__).parent / "hourly_throughput.sh"


def _enqueue_data_platform_analyzer_run(payload: dict) -> str:
    """Create and start a background data platform analyzer job."""
    analysis_type = str(payload.get("analysis_type", "pipeline"))
    run_id, log_path = _allocate_run_id_and_path(f"dp_{analysis_type}")
    queued_at = dt.datetime.now(dt.timezone.utc).isoformat()
    cancel_ev = threading.Event()
    pc_ip = str(payload.get("pc_ip") or "").strip()
    
    summary_init: dict[str, Any] = {
        "pc_ip": pc_ip,
        "fetch_fresh": bool(payload.get("fetch_fresh", False)),
        "analysis_type": analysis_type,
        "time_range": str(payload.get("time_range", "1h")),
    }
    
    with runs_lock:
        runs[run_id] = {
            "status": "queued",
            "log_path": str(log_path),
            "error": "",
            "pc_host": pc_ip,
            "pc_host_key": _pc_host_key(pc_ip),
            "queued_at": queued_at,
            "cancel_event": cancel_ev,
            "job_kind": "data_platform_analyzer",
            "job_details": dict(payload),
            "summary": dict(summary_init),
        }

    def _worker() -> None:
        with runs_lock:
            if run_id in runs:
                runs[run_id]["status"] = "running"
                runs[run_id]["running_started_at"] = dt.datetime.now(dt.timezone.utc).isoformat()
        
        start_ts = dt.datetime.now(dt.timezone.utc)
        exit_code = 1
        proc: subprocess.Popen | None = None

        try:
            _fetch_fresh = bool(payload.get("fetch_fresh", False))
            _pc_ip = str(payload.get("pc_ip") or "").strip()
            _pc_user = str(payload.get("username") or "nutanix").strip()
            _pc_pass = str(payload.get("password") or "")
            _log_dir = str(payload.get("log_dir") or "").strip()
            _time_range = str(payload.get("time_range", "1h"))
            _request_uuid = str(payload.get("request_uuid") or "").strip()
            
            out_dir = RUN_LOG_DIR / run_id
            out_dir.mkdir(parents=True, exist_ok=True)
            
            # Use Python analysis script (much richer than bash)
            python_script = Path(__file__).parent / "analyze_data_platform.py"
            
            if not python_script.is_file():
                raise FileNotFoundError(f"Python analyzer not found: {python_script}")
            
            # Build command
            cmd: list[str] = [sys.executable, str(python_script)]
            
            # Open log file for writing
            with open(log_path, "w", encoding="utf-8") as log_fh:
                # If fetching fresh logs
                if _fetch_fresh:
                    # Fetch logs from PC first
                    logs_dir = out_dir / "logs"
                    logs_dir.mkdir(exist_ok=True)
                    
                    log_fh.write(f"Fetching data platform logs from PC: {_pc_ip}\n")
                    log_fh.flush()
                    
                    # Step 1: Fetch kubeconfig to shared kubeconfigs directory
                    # (Same as network log analyzer)
                    kubeconfig_path = KUBECONFIG_DIR / f"{_pc_ip}_kubeconfig"
                    
                    if kubeconfig_path.exists():
                        log_fh.write(f"Using existing kubeconfig: {kubeconfig_path}\n")
                    else:
                        log_fh.write(f"Fetching kubeconfig from PC...\n")
                        log_fh.flush()
                        
                        kc_cmd = [
                            "sshpass", "-p", _pc_pass,
                            "ssh",
                            "-o", "StrictHostKeyChecking=no",
                            "-o", "UserKnownHostsFile=/dev/null",
                            "-o", "LogLevel=ERROR",
                            "-o", "ConnectTimeout=10",
                            f"{_pc_user}@{_pc_ip}",
                            "--",
                            "/usr/local/nutanix/cluster/bin/mspctl", "cls", "kubeconfig", "nc",
                        ]
                        
                        with open(kubeconfig_path, "w") as kc_f:
                            kc_result = subprocess.run(kc_cmd, stdout=kc_f, stderr=subprocess.PIPE, timeout=60, text=True)
                        
                        if kc_result.returncode != 0:
                            log_fh.write(f"❌ Failed to fetch kubeconfig: {kc_result.stderr}\n")
                            raise RuntimeError(f"Failed to fetch kubeconfig: {kc_result.stderr}")
                        
                        kc_size = kubeconfig_path.stat().st_size
                        log_fh.write(f"✅ Kubeconfig saved: {kubeconfig_path} ({kc_size} bytes)\n")
                    
                    log_fh.flush()
                    
                    # Step 2: Fetch logs from fluentd pod using kubectl exec + kubectl cp
                    # (Same approach as network log analyzer)
                    fluentd_namespace = "ntnx-system"
                    fluentd_pod = "fluentd-aggregator-0"
                    fluentd_base = "/fluentd/data/logs"
                    log_filename = "file.log.log"
                    
                    log_fh.write(f"Discovering log paths in fluentd pod: {fluentd_pod}\n")
                    log_fh.flush()
                    
                    # Define component keywords to search for in fluentd
                    # IMPORTANT: Use pod name only, NOT namespace.pod-name
                    # Fluentd path structure: /fluentd/data/logs/kube.{namespace}.{pod-name}.{uid}.{container}.{node}/file.log.log
                    components = [
                        ("nats-0", "nats-0", "nats-0.log"),
                        ("nats-1", "nats-1", "nats-1.log"),
                        ("nats-2", "nats-2", "nats-2.log"),
                        ("nutanix-infra-data-receiver", "nutanix-infra-data-receiver", "nutanix-infra-data-receiver.log"),
                        ("ncm-data-processor", "ncm-data-processor", "ncm-data-processor.log"),
                        ("dcis", "dcis", "dcis.log"),
                        ("idf-statefulset", "idf-statefulset", "idf.log"),
                        ("chi-clickhouse", "chi-clickhouse", "chi-clickhouse.log"),
                        ("ncm-platform-arcadedb", "ncm-platform-arcadedb", "ncm-platform-arcadedb.log"),
                    ]
                    
                    for component_name, keyword, local_filename in components:
                        log_fh.write(f"  - Searching for {component_name} (keyword: {keyword})...\n")
                        log_fh.flush()
                        
                        # Find the log path using kubectl exec
                        find_cmd = [
                            "kubectl", "--kubeconfig", str(kubeconfig_path),
                            "exec", "-n", fluentd_namespace, fluentd_pod,
                            "--", "find", fluentd_base, "-name", log_filename, "-path", f"*{keyword}*"
                        ]
                        
                        try:
                            find_result = subprocess.run(
                                find_cmd, 
                                stdout=subprocess.PIPE, 
                                stderr=subprocess.PIPE, 
                                timeout=30, 
                                text=True
                            )
                            
                            if find_result.returncode != 0:
                                log_fh.write(f"    ⚠️ Warning: kubectl exec failed: {find_result.stderr}\n")
                                continue
                            
                            paths = [p.strip() for p in find_result.stdout.splitlines() if p.strip()]
                            
                            if not paths:
                                log_fh.write(f"    ⚠️ Warning: No log paths found for {component_name}\n")
                                continue
                            
                            log_fh.write(f"    ✓ Found {len(paths)} log path(s) for '{keyword}'\n")
                            
                            # Use the last path (most recent replica)
                            remote_path = paths[-1]
                            log_fh.write(f"    Using: {remote_path}\n")
                            
                            # Copy the log file from fluentd pod
                            local_log = logs_dir / local_filename
                            cp_cmd = [
                                "kubectl", "--kubeconfig", str(kubeconfig_path),
                                "cp", "-n", fluentd_namespace,
                                f"{fluentd_pod}:{remote_path}",
                                str(local_log)
                            ]
                            
                            cp_result = subprocess.run(
                                cp_cmd, 
                                stdout=subprocess.PIPE, 
                                stderr=subprocess.PIPE, 
                                timeout=120, 
                                text=True
                            )
                            
                            if cp_result.returncode != 0:
                                log_fh.write(f"    ❌ Failed to copy log: {cp_result.stderr}\n")
                                continue
                            
                            size_kb = local_log.stat().st_size / 1024
                            log_fh.write(f"    ✅ Copied to {local_filename} ({size_kb:.1f} KB)\n")
                            
                        except subprocess.TimeoutExpired:
                            log_fh.write(f"    ❌ Timeout while fetching {component_name}\n")
                        except Exception as e:
                            log_fh.write(f"    ❌ Error: {e}\n")
                        
                        log_fh.flush()
                    
                    log_fh.write(f"\n✅ All logs fetched to: {logs_dir}\n")
                    
                    # Summary of fetched files
                    log_fh.write(f"\nFetched log files:\n")
                    for log_file in sorted(logs_dir.glob("*.log")):
                        size_kb = log_file.stat().st_size / 1024
                        log_fh.write(f"  - {log_file.name}: {size_kb:.1f} KB\n")
                    
                    log_fh.flush()
                    _log_dir = str(logs_dir)
                
                # Add log directory and output directory arguments for Python script
                if _log_dir:
                    cmd.append(str(_log_dir))  # First positional arg: log_dir
                    cmd.append(str(out_dir))   # Second positional arg: output_dir
                
                log_fh.write(f"Running command: {' '.join(cmd)}\n")
                log_fh.flush()
            
                # Run the analysis script
                # Python script writes JSON to data_platform_analysis.json
                result_file = out_dir / "data_platform_analysis.json"
                proc_log = out_dir / "analysis_process.log"
                with open(proc_log, "w") as f:
                    proc = subprocess.Popen(
                        cmd,
                        stdout=f,
                        stderr=subprocess.STDOUT,
                        text=True,
                        cwd=str(out_dir),
                    )
                    exit_code = proc.wait(timeout=600)  # 10 min timeout
                
                if exit_code == 0:
                    log_fh.write(f"✅ Analysis completed successfully\n")
                    
                    # Load analysis result JSON (Python script outputs clean JSON)
                    analysis_data = {}
                    if result_file.is_file():
                        try:
                            with open(result_file, 'r') as f:
                                analysis_data = json.load(f)
                            log_fh.write(f"✅ Analysis JSON loaded successfully\n")
                            summary = analysis_data.get('summary', {})
                            log_fh.write(f"   Total requests: {summary.get('total_requests', 0)}\n")
                            log_fh.write(f"   Success rate: {summary.get('success_rate', 0):.2f}%\n")
                            log_fh.write(f"   Total entities: {summary.get('total_entities', 0)}\n")
                            log_fh.write(f"   Total errors: {summary.get('total_errors', 0)}\n")
                        except Exception as e:
                            log_fh.write(f"⚠️ Could not load analysis JSON: {e}\n")
                    
                    with runs_lock:
                        if run_id in runs:
                            runs[run_id]["status"] = "completed"
                            runs[run_id]["summary"]["result_file"] = str(result_file)
                            runs[run_id]["summary"]["output_dir"] = str(out_dir)
                            runs[run_id]["summary"]["analysis_result"] = analysis_data
                else:
                    log_fh.write(f"❌ Analysis failed with exit code: {exit_code}\n")
                    with runs_lock:
                        if run_id in runs:
                            runs[run_id]["status"] = "failed"
                            runs[run_id]["error"] = f"Script exited with code {exit_code}"
        
        except Exception as exc:
            with open(log_path, "a", encoding="utf-8") as log_fh:
                log_fh.write(f"❌ Error: {exc}\n")
            with runs_lock:
                if run_id in runs:
                    runs[run_id]["status"] = "failed"
                    runs[run_id]["error"] = str(exc)
        
        finally:
            end_ts = dt.datetime.now(dt.timezone.utc)
            duration_sec = (end_ts - start_ts).total_seconds()
            
            with runs_lock:
                if run_id in runs:
                    runs[run_id]["finished_at"] = end_ts.isoformat()
                    runs[run_id]["timing"] = {"duration_sec": duration_sec}
            
            # Save to history
            append_record(HISTORY_FILE, {
                "run_id": run_id,
                "status": runs.get(run_id, {}).get("status", "failed"),
                "job_kind": "data_platform_analyzer",
                "job_details": payload,
                "queued_at": queued_at,
                "finished_at": end_ts.isoformat(),
                "duration_sec": duration_sec,
                "log_path": str(log_path),
            })
    
    t = threading.Thread(target=_worker, daemon=True)
    t.start()
    return run_id


@app.route("/api/data_platform/analyze", methods=["POST"])
def api_data_platform_analyze():
    """Start a data platform analyzer job."""
    payload = request.get_json(silent=True) or {}
    
    analysis_type = str(payload.get("analysis_type", "pipeline"))
    fetch_fresh = bool(payload.get("fetch_fresh", False))
    pc_ip = str(payload.get("pc_ip") or "").strip()
    log_dir = str(payload.get("log_dir") or "").strip()
    
    # Validation
    if fetch_fresh and not pc_ip:
        return jsonify({"ok": False, "error": "pc_ip is required when fetch_fresh is enabled"}), 400
    
    if not fetch_fresh and not log_dir:
        return jsonify({"ok": False, "error": "log_dir is required when not fetching fresh"}), 400
    
    if analysis_type == "request":
        request_uuid = str(payload.get("request_uuid") or "").strip()
        if not request_uuid:
            return jsonify({"ok": False, "error": "request_uuid is required for request tracking"}), 400
    
    try:
        job_id = _enqueue_data_platform_analyzer_run(payload)
    except Exception as exc:
        APP_LOGGER.exception("Failed to enqueue data platform analyzer job")
        return jsonify({"ok": False, "error": str(exc)}), 500
    
    return jsonify({
        "ok": True,
        "job_id": job_id,
        "job_url": url_for("job_status", run_id=job_id),
    })


@app.route("/api/data_platform/jobs", methods=["GET"])
def api_data_platform_jobs():
    """Return recent data platform analyzer jobs."""
    rows = [r for r in _index_recent_runs(100)
            if str(r.get("job_kind") or "") == "data_platform_analyzer"][:20]
    
    # Add friendly labels and job_id alias
    for row in rows:
        analysis_type = (row.get("job_details") or {}).get("analysis_type", "pipeline")
        row["analysis_type_label"] = {
            "pipeline": "📊 Complete Pipeline Flow",
            "request": "🔍 Request UUID Tracker",
            "throughput": "📈 Hourly Throughput"
        }.get(analysis_type, analysis_type)
        row["timestamp"] = row.get("queued_at", "")[:19].replace("T", " ")
        # Add job_id as alias for run_id for frontend compatibility
        row["job_id"] = row.get("run_id", "")
    
    return jsonify({"ok": True, "jobs": rows})


@app.route("/api/data_platform/result/<run_id>")
def api_data_platform_result(run_id: str):
    """View the analysis result for a data platform job."""
    info = _get_run_info(run_id)
    if not info or str(info.get("job_kind") or "") != "data_platform_analyzer":
        abort(404)
    
    result_file = Path(str((info.get("summary") or {}).get("result_file") or ""))
    if not result_file.is_file():
        abort(404)
    
    # Return JSON result
    with open(result_file, "r") as f:
        result_data = f.read()
    
    return Response(result_data, mimetype="application/json")


@app.route("/download/sc_analysis/<run_id>/<filename>")
def download_sc_analysis_file(run_id: str, filename: str):
    """Download a generated analysis file (json / csv / md) for a SC job."""
    ALLOWED = {"network_receiver_analysis.json", "network_receiver_hourly.csv",
               "network_receiver_batches.csv", "network_receiver_analysis.md"}
    if filename not in ALLOWED:
        abort(400)
    info = _get_run_info(run_id)
    if not info or str(info.get("job_kind") or "") != "sc_network_analyzer":
        abort(404)
    out_dir = Path(str((info.get("summary") or {}).get("output_dir") or ""))
    if not out_dir.is_dir():
        abort(404)
    file_path = out_dir / filename
    if not file_path.is_file():
        abort(404)
    return send_file(str(file_path), as_attachment=True, download_name=filename)


@app.route("/download/dp_analysis/<run_id>/<filename>")
def download_dp_analysis_file(run_id: str, filename: str):
    """Download a generated analysis file for a Data Platform job."""
    ALLOWED = {
        "data_platform_analysis.json",
        "data_platform_hourly.csv",
        "data_platform_flows.csv",
        "data_platform_analysis.md",
        "analysis_result.json",  # Legacy support
    }
    if filename not in ALLOWED:
        abort(400)
    info = _get_run_info(run_id)
    if not info or str(info.get("job_kind") or "") != "data_platform_analyzer":
        abort(404)
    out_dir = Path(str((info.get("summary") or {}).get("output_dir") or ""))
    if not out_dir.is_dir():
        abort(404)
    file_path = out_dir / filename
    if not file_path.is_file():
        abort(404)
    return send_file(str(file_path), as_attachment=True, download_name=filename)


def _sc_pipeline_to_markdown(analysis: dict, run_id: str) -> str:
    """Generate a Markdown summary from sc_pipeline_analysis.json."""
    import datetime as _dt2
    now = _dt2.datetime.now(_dt2.timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    sc = analysis.get("status_counts") or {}
    families = analysis.get("families") or {}
    issues = analysis.get("issues") or []

    lines: list[str] = [
        f"# SC Pipeline Pod Log Analysis",
        f"",
        f"**Run ID:** `{run_id}`  ",
        f"**Generated:** {now}  ",
        f"**Pod logs dir:** `{analysis.get('pod_logs_dir') or analysis.get('logs_dir', '—')}`",
        f"",
        f"---",
        f"",
        f"## Overview",
        f"",
        f"| Metric | Value |",
        f"|--------|-------|",
        f"| Total pods | **{analysis.get('total_pods', 0)}** |",
        f"| Running | {sc.get('Running', 0)} |",
        f"| Succeeded | {sc.get('Succeeded', 0)} |",
        f"| Failed | {sc.get('Failed', 0)} |",
        f"| Pod families | {len(families)} |",
        f"| Issues detected | {len(issues)} |",
        f"",
        f"---",
        f"",
        f"## Issues",
        f"",
    ]
    if issues:
        for issue in issues:
            lines.append(f"- ⚠️  {issue}")
    else:
        lines.append("*No issues detected.*")

    lines += ["", "---", "", "## Pod Families", ""]
    for fam_name, fam in sorted(families.items()):
        pod_count = fam.get("pod_count", 0)
        fam_sc = fam.get("status_counts") or {}
        status_parts = [f"{k}: {v}" for k, v in fam_sc.items() if v]
        err = fam.get("error_count") or fam.get("total_errors") or 0

        lines.append(f"### `{fam_name}`  ({pod_count} pod{'s' if pod_count != 1 else ''})")
        if status_parts:
            lines.append(f"**Status:** {' · '.join(status_parts)}")
        # Key metrics
        for key, label in [
            ("bql_queries_ok",     "BQL queries ok"),
            ("queries_received",   "Queries received"),
            ("queries_responded",  "Queries responded"),
            ("total_rows_returned","Total rows returned"),
            ("ch_connected_pods",  "ClickHouse connected pods"),
            ("workers_started",    "Workers started"),
            ("metrics_inserted",   "Metrics inserted"),
            ("total_ingested",     "Total ingested"),
            ("reconciliations",    "Reconciliations"),
            ("fully_reconciled",   "Fully reconciled"),
        ]:
            val = fam.get(key)
            if val is not None and val != 0:
                lines.append(f"- {label}: **{val}**")
        if err:
            lines.append(f"- ⚠️  Error lines: **{err}**")
        # Missing account types
        mat = fam.get("missing_account_by_type") or {}
        if mat:
            lines.append(f"- Missing account types: " + ", ".join(f"{t}={c}" for t, c in sorted(mat.items())))
        lines.append("")

    return "\n".join(lines)


@app.route("/download/sc_pipeline/<run_id>/<fmt>")
def download_sc_pipeline_report(run_id: str, fmt: str):
    """Download SC Pipeline analysis report as JSON or Markdown."""
    if fmt not in ("json", "md"):
        abort(400)
    info = _get_run_info(run_id)
    if not info or str(info.get("job_kind") or "") != "sc_pipeline_analyzer":
        abort(404)
    summ = info.get("summary") or {}
    out_json_path = Path(str(summ.get("output_json") or ""))
    if not out_json_path.is_file():
        abort(404)

    if fmt == "json":
        return send_file(str(out_json_path), as_attachment=True,
                         download_name=f"sc_pipeline_{run_id}.json",
                         mimetype="application/json")

    # Generate Markdown on the fly
    try:
        analysis = json.loads(out_json_path.read_text(encoding="utf-8"))
    except Exception:
        abort(500)
    md_text = _sc_pipeline_to_markdown(analysis, run_id)
    return Response(
        md_text,
        mimetype="text/markdown; charset=utf-8",
        headers={"Content-Disposition": f'attachment; filename="sc_pipeline_{run_id}.md"'},
    )


@app.route("/download/sc_pipeline_pod_log/<run_id>/<pod_name>")
def download_sc_pipeline_pod_log(run_id: str, pod_name: str):
    """Download individual pod log file for a SC Pipeline Analyzer run."""
    info = _get_run_info(run_id)
    jk = str((info or {}).get("job_kind") or "")
    if not info or (jk != "sc_pipeline_analyzer" and not run_id.startswith(("sc-pl_", "sc_pl_"))):
        abort(404)
    summ = info.get("summary") or {}

    raw_name = Path(pod_name).name
    file_name = raw_name if raw_name.endswith(".log") else f"{raw_name}.log"

    pod_file = None

    # 1. Search in RUN_LOG_DIR / run_id
    run_dir = RUN_LOG_DIR / run_id
    if run_dir.is_dir():
        for d in sorted(run_dir.glob("pod-logs_*")):
            cand = d / file_name
            if cand.is_file():
                pod_file = cand
                break
        if not pod_file:
            cand = run_dir / file_name
            if cand.is_file():
                pod_file = cand

    # 2. Search in summary pod_logs_dir / output_dir
    if not pod_file:
        pld = summ.get("pod_logs_dir") or summ.get("logs_dir")
        if pld and Path(pld).is_dir():
            cand = Path(pld) / file_name
            if cand.is_file():
                pod_file = cand

    if not pod_file and summ.get("output_dir"):
        out_dir = Path(summ["output_dir"])
        for d in sorted(out_dir.glob("pod-logs_*")):
            cand = d / file_name
            if cand.is_file():
                pod_file = cand
                break

    if not pod_file or not pod_file.is_file():
        abort(404)

    return send_file(str(pod_file), as_attachment=True, download_name=file_name)


@app.route("/api/sc/pipeline/<run_id>/logs", methods=["GET"])
@app.route("/api/sc/pipeline/<run_id>/parsed_logs", methods=["GET"])
def api_sc_pipeline_parsed_logs(run_id: str):
    """
    Ingest target run logs for an sc-pl_* run directory and return structured JSON:
    timestamps, log levels, pod names, error counts, signatures, and time series.
    """
    level = request.args.get("level", "").strip().upper() or None
    if level == "ALL":
        level = None
    pod = request.args.get("pod", "").strip() or None
    family = request.args.get("family", "").strip() or None
    search = request.args.get("search", "").strip() or None
    since = request.args.get("since", "").strip() or None
    until = request.args.get("until", "").strip() or None
    force = request.args.get("force", "").strip() in ("1", "true", "yes")
    limit = int(request.args.get("limit", 200))
    offset = int(request.args.get("offset", 0))

    try:
        from analyze_sc_pipeline_logs import ingest_sc_pipeline_run_logs
        payload = ingest_sc_pipeline_run_logs(
            target=run_id,
            runs_dir=RUN_LOG_DIR,
            force=force,
            since=since,
            until=until,
            level=level,
            pod=pod,
            family=family,
            search=search,
            limit=limit,
            offset=offset,
        )
        return jsonify(payload)
    except FileNotFoundError as exc:
        return jsonify({"ok": False, "error": str(exc), "run_id": run_id}), 404
    except Exception as exc:
        SC_LOGGER.exception("Failed to ingest SC pipeline run logs for %s", run_id)
        return jsonify({"ok": False, "error": str(exc), "run_id": run_id}), 500


@app.route("/api/sc/pipeline/parse", methods=["POST", "GET"])
def api_sc_pipeline_parse():
    """Ingest and parse any target SC pipeline run directory or logs directory."""
    req_data = request.get_json(silent=True) or {}
    target = req_data.get("run_id") or req_data.get("target") or req_data.get("pod_logs_dir") or request.args.get("target") or ""
    if not target:
        return jsonify({"ok": False, "error": "Target run_id or directory path is required"}), 400
    level = req_data.get("level") or request.args.get("level") or None
    search = req_data.get("search") or request.args.get("search") or None
    limit = int(req_data.get("limit") or request.args.get("limit") or 200)
    offset = int(req_data.get("offset") or request.args.get("offset") or 0)
    force = bool(req_data.get("force") or request.args.get("force") in ("1", "true"))
    try:
        from analyze_sc_pipeline_logs import ingest_sc_pipeline_run_logs
        payload = ingest_sc_pipeline_run_logs(
            target=target,
            runs_dir=RUN_LOG_DIR,
            force=force,
            level=level,
            search=search,
            limit=limit,
            offset=offset,
        )
        return jsonify(payload)
    except Exception as exc:
        return jsonify({"ok": False, "error": str(exc)}), 500


################################################################################
# NATS Stream Monitoring Routes
################################################################################

def _load_nats_pc_configs():
    """Load PC configurations from JSON file."""
    if not NATS_PC_CONFIG_FILE.exists():
        return []
    try:
        with open(NATS_PC_CONFIG_FILE, "r") as f:
            return json.load(f)
    except Exception:
        return []

def _save_nats_pc_configs(configs):
    """Save PC configurations to JSON file."""
    with open(NATS_PC_CONFIG_FILE, "w") as f:
        json.dump(configs, f, indent=2)

def _get_kubeconfig_path(pc_ip):
    """Get the kubeconfig file path for a PC."""
    return KUBECONFIG_DIR / f"{pc_ip}_kubeconfig"

def _create_kubeconfig(pc_ip, username, password):
    """Create kubeconfig file for a PC if it doesn't exist."""
    kubeconfig_path = _get_kubeconfig_path(pc_ip)
    
    if kubeconfig_path.exists():
        return True, "Kubeconfig already exists"
    
    try:
        # Create kubeconfig using kubectl
        cmd = [
            "kubectl", "config", "set-cluster", f"pc-{pc_ip}",
            f"--server=https://{pc_ip}:9440",
            "--insecure-skip-tls-verify=true",
            f"--kubeconfig={kubeconfig_path}"
        ]
        subprocess.run(cmd, check=True, capture_output=True, text=True)
        
        cmd = [
            "kubectl", "config", "set-credentials", f"{username}@{pc_ip}",
            f"--username={username}",
            f"--password={password}",
            f"--kubeconfig={kubeconfig_path}"
        ]
        subprocess.run(cmd, check=True, capture_output=True, text=True)
        
        cmd = [
            "kubectl", "config", "set-context", f"pc-{pc_ip}",
            f"--cluster=pc-{pc_ip}",
            f"--user={username}@{pc_ip}",
            f"--kubeconfig={kubeconfig_path}"
        ]
        subprocess.run(cmd, check=True, capture_output=True, text=True)
        
        cmd = [
            "kubectl", "config", "use-context", f"pc-{pc_ip}",
            f"--kubeconfig={kubeconfig_path}"
        ]
        subprocess.run(cmd, check=True, capture_output=True, text=True)
        
        return True, "Kubeconfig created successfully"
    except subprocess.CalledProcessError as e:
        return False, f"Failed to create kubeconfig: {e.stderr}"
    except Exception as e:
        return False, f"Error creating kubeconfig: {str(e)}"

def _ensure_nats_box_pod(pc_ip):
    """Ensure cpaas-nats-box pod exists and is running."""
    kubeconfig_path = _get_kubeconfig_path(pc_ip)
    if not kubeconfig_path.exists():
        return False, "Kubeconfig not found", None
    
    NS = "ntnx-ncm-datastore"
    
    try:
        # Check if deployment exists
        cmd = ["kubectl", "get", "deploy", "cpaas-nats-box", "-n", NS, 
               f"--kubeconfig={kubeconfig_path}"]
        result = subprocess.run(cmd, capture_output=True, text=True, timeout=30)
        
        if result.returncode != 0:
            # Deployment not found - provide detailed diagnostics
            error_parts = ["cpaas-nats-box deployment not found in namespace ntnx-ncm-datastore"]
            
            # Check if namespace exists
            cmd_ns = ["kubectl", "get", "namespace", NS, f"--kubeconfig={kubeconfig_path}"]
            ns_result = subprocess.run(cmd_ns, capture_output=True, text=True, timeout=10)
            if ns_result.returncode != 0:
                error_parts.append(f"Namespace '{NS}' does not exist on this cluster")
            
            # Try to list all deployments in the namespace
            try:
                cmd_list = ["kubectl", "get", "deploy", "-n", NS, "-o", "name", 
                           f"--kubeconfig={kubeconfig_path}"]
                list_result = subprocess.run(cmd_list, capture_output=True, text=True, timeout=10)
                if list_result.returncode == 0 and list_result.stdout.strip():
                    deployments = [d.replace("deployment.apps/", "") for d in list_result.stdout.strip().split('\n')]
                    error_parts.append(f"Available deployments: {', '.join(deployments[:10])}")
                elif list_result.returncode == 0:
                    error_parts.append("No deployments found in namespace")
            except:
                pass
            
            # Check if any NATS-related pods exist directly
            try:
                cmd_pods = ["kubectl", "get", "pods", "-n", NS, 
                           f"--kubeconfig={kubeconfig_path}", "-o", "name"]
                pods_result = subprocess.run(cmd_pods, capture_output=True, text=True, timeout=10)
                if pods_result.returncode == 0 and "nats" in pods_result.stdout.lower():
                    nats_pods = [p for p in pods_result.stdout.split('\n') if 'nats' in p.lower()]
                    if nats_pods:
                        error_parts.append(f"Found NATS-related pods: {', '.join(nats_pods[:5])}")
            except:
                pass
            
            return False, " | ".join(error_parts), None
        
        # Scale to 1 replica
        cmd = ["kubectl", "scale", "deployment/cpaas-nats-box", "-n", NS, 
               "--replicas=1", f"--kubeconfig={kubeconfig_path}"]
        subprocess.run(cmd, check=True, capture_output=True, text=True, timeout=30)
        
        # Wait for rollout
        cmd = ["kubectl", "rollout", "status", "deployment/cpaas-nats-box", "-n", NS,
               f"--kubeconfig={kubeconfig_path}", "--timeout=60s"]
        subprocess.run(cmd, check=True, capture_output=True, text=True, timeout=90)
        
        # Get pod name
        cmd = ["kubectl", "get", "pods", "-n", NS, "-l", "app=cpaas-nats-box",
               "-o", "jsonpath={.items[0].metadata.name}", f"--kubeconfig={kubeconfig_path}"]
        result = subprocess.run(cmd, check=True, capture_output=True, text=True, timeout=30)
        pod_name = result.stdout.strip()
        
        if not pod_name:
            # Try alternative label selector
            cmd_alt = ["kubectl", "get", "pods", "-n", NS, 
                      "-o", "jsonpath={.items[*].metadata.name}", f"--kubeconfig={kubeconfig_path}"]
            result_alt = subprocess.run(cmd_alt, capture_output=True, text=True, timeout=30)
            all_pods = result_alt.stdout.strip().split()
            nats_pods = [p for p in all_pods if 'nats-box' in p.lower() or 'cpaas-nats' in p.lower()]
            
            if nats_pods:
                return True, "Pod found (alternative search)", nats_pods[0]
            
            return False, "No pod found after scaling. Deployment may be misconfigured.", None
        
        return True, "Pod is ready", pod_name
    
    except subprocess.TimeoutExpired:
        return False, "Timeout waiting for pod. The pod may be slow to start or the cluster is under heavy load.", None
    except subprocess.CalledProcessError as e:
        error_msg = e.stderr if e.stderr else str(e)
        return False, f"kubectl command failed: {error_msg}", None
    except Exception as e:
        return False, f"Unexpected error: {str(e)}", None

def _fetch_nats_streams(pc_ip, pod_name):
    """Fetch NATS stream list from the pod."""
    kubeconfig_path = _get_kubeconfig_path(pc_ip)
    NS = "ntnx-ncm-datastore"
    
    try:
        cmd = [
            "kubectl", "exec", "-ti", "-n", NS, pod_name,
            f"--kubeconfig={kubeconfig_path}",
            "--", "nats", "stream", "ls"
        ]
        result = subprocess.run(cmd, capture_output=True, text=True, timeout=60)
        
        if result.returncode != 0:
            return None, f"Command failed: {result.stderr}"
        
        return result.stdout, None
    
    except subprocess.TimeoutExpired:
        return None, "Timeout fetching streams"
    except Exception as e:
        return None, f"Error: {str(e)}"

def _parse_nats_stream_output(output):
    """Parse the NATS stream ls output into structured data."""
    streams = []
    lines = output.split('\n')
    
    # Find the data section (after the header)
    data_started = False
    for line in lines:
        line = line.strip()
        if not line or line.startswith('╭') or line.startswith('╰'):
            continue
        
        if '│' not in line:
            continue
        
        # Check if this is the header row
        if 'Name' in line and 'Description' in line and 'Created' in line:
            data_started = True
            continue
        
        if '─' in line and '┼' in line:
            continue
        
        if data_started and line.startswith('│'):
            # Parse data row
            parts = [p.strip() for p in line.split('│')[1:-1]]
            if len(parts) >= 6:
                name, description, created, messages, size, last_message = parts[:6]
                
                # Skip if this looks like a header separator
                if '─' in name:
                    continue
                
                streams.append({
                    'name': name,
                    'description': description,
                    'created': created,
                    'messages': messages,
                    'size': size,
                    'last_message': last_message
                })
    
    return streams

def _parse_last_message_to_seconds(last_msg):
    """Convert last message time string to seconds ago."""
    if last_msg == 'never':
        return float('inf')
    
    # Parse formats like "19.85s", "1m7s", "1h47m12s", "19d16h23m8s"
    total_seconds = 0
    
    # Extract days
    if 'd' in last_msg:
        days_part = last_msg.split('d')[0]
        try:
            total_seconds += int(days_part) * 86400
            last_msg = last_msg.split('d')[1]
        except:
            pass
    
    # Extract hours
    if 'h' in last_msg:
        hours_part = last_msg.split('h')[0]
        try:
            total_seconds += int(hours_part) * 3600
            last_msg = last_msg.split('h')[1]
        except:
            pass
    
    # Extract minutes
    if 'm' in last_msg:
        minutes_part = last_msg.split('m')[0]
        try:
            total_seconds += int(minutes_part) * 60
            last_msg = last_msg.split('m')[1]
        except:
            pass
    
    # Extract seconds
    if 's' in last_msg:
        seconds_part = last_msg.split('s')[0]
        try:
            total_seconds += float(seconds_part)
        except:
            pass
    
    return total_seconds

def _filter_streams_by_time(streams, hours=6):
    """Filter streams to show only those updated within the last N hours."""
    cutoff_seconds = hours * 3600
    filtered = []
    
    for stream in streams:
        last_msg_seconds = _parse_last_message_to_seconds(stream['last_message'])
        if last_msg_seconds <= cutoff_seconds:
            filtered.append(stream)
    
    return filtered

@app.route("/nats_streams")
def nats_streams_page():
    """Render the NATS Stream monitoring page."""
    return render_template("nats_streams.html")

@app.route("/data_platform")
def data_platform_page():
    """Render the Data Platform Analyzer page."""
    return render_template("data_platform.html")

@app.route("/api/nats/pcs", methods=["GET"])
def api_nats_get_pcs():
    """Get all configured PCs."""
    configs = _load_nats_pc_configs()
    return jsonify({"ok": True, "pcs": configs})

@app.route("/api/nats/pc", methods=["POST"])
def api_nats_add_pc():
    """Add a new PC configuration."""
    data = request.get_json() or {}
    
    pc_ip = data.get("pc_ip", "").strip()
    description = data.get("description", "").strip()
    username = data.get("username", "nutanix").strip()
    password = data.get("password", "nutanix/4u").strip()
    frequency = int(data.get("frequency", 5))
    
    if not pc_ip:
        return jsonify({"ok": False, "error": "PC IP is required"}), 400
    
    # Load existing configs
    configs = _load_nats_pc_configs()
    
    # Check if PC already exists
    for config in configs:
        if config["pc_ip"] == pc_ip:
            return jsonify({"ok": False, "error": "PC already exists"}), 400
    
    # Create kubeconfig
    success, message = _create_kubeconfig(pc_ip, username, password)
    if not success:
        return jsonify({"ok": False, "error": message}), 500
    
    # Add new config
    new_config = {
        "pc_ip": pc_ip,
        "description": description,
        "username": username,
        "password": password,
        "frequency": frequency,
        "added_at": dt.datetime.now().isoformat(),
        "last_fetch": None,
        "status": "active"
    }
    
    configs.append(new_config)
    _save_nats_pc_configs(configs)
    
    return jsonify({"ok": True, "message": "PC added successfully", "pc": new_config})

@app.route("/api/nats/pc/<pc_ip>", methods=["DELETE"])
def api_nats_delete_pc(pc_ip):
    """Delete a PC configuration."""
    configs = _load_nats_pc_configs()
    
    # Remove the PC
    configs = [c for c in configs if c["pc_ip"] != pc_ip]
    _save_nats_pc_configs(configs)
    
    # Optionally delete kubeconfig file
    kubeconfig_path = _get_kubeconfig_path(pc_ip)
    if kubeconfig_path.exists():
        try:
            kubeconfig_path.unlink()
        except:
            pass
    
    return jsonify({"ok": True, "message": "PC deleted successfully"})

@app.route("/api/nats/streams/<pc_ip>", methods=["GET"])
def api_nats_get_streams(pc_ip):
    """Get NATS streams for a specific PC."""
    # Check if PC exists
    configs = _load_nats_pc_configs()
    pc_config = None
    for config in configs:
        if config["pc_ip"] == pc_ip:
            pc_config = config
            break
    
    if not pc_config:
        return jsonify({"ok": False, "error": "PC not found"}), 404
    
    # Get kubeconfig or create it
    kubeconfig_path = _get_kubeconfig_path(pc_ip)
    if not kubeconfig_path.exists():
        success, message = _create_kubeconfig(
            pc_ip, 
            pc_config["username"], 
            pc_config["password"]
        )
        if not success:
            return jsonify({"ok": False, "error": message}), 500
    
    # Ensure NATS box pod is running
    success, message, pod_name = _ensure_nats_box_pod(pc_ip)
    if not success:
        return jsonify({"ok": False, "error": message}), 500
    
    # Fetch streams
    output, error = _fetch_nats_streams(pc_ip, pod_name)
    if error:
        return jsonify({"ok": False, "error": error}), 500
    
    # Parse streams
    streams = _parse_nats_stream_output(output)
    
    # Save to file with timestamp
    stream_file = NATS_STREAM_DATA_DIR / f"{pc_ip.replace('.', '_')}_streams.json"
    stream_data = {
        "pc_ip": pc_ip,
        "timestamp": dt.datetime.now().isoformat(),
        "pod_name": pod_name,
        "streams": streams,
        "raw_output": output
    }
    
    with open(stream_file, "w") as f:
        json.dump(stream_data, f, indent=2)
    
    # Update last fetch time
    for config in configs:
        if config["pc_ip"] == pc_ip:
            config["last_fetch"] = dt.datetime.now().isoformat()
            break
    _save_nats_pc_configs(configs)
    
    # Filter streams by 6 hours
    hours_filter = int(request.args.get("hours", 6))
    filtered_streams = _filter_streams_by_time(streams, hours_filter)
    
    return jsonify({
        "ok": True,
        "pc_ip": pc_ip,
        "timestamp": stream_data["timestamp"],
        "pod_name": pod_name,
        "total_streams": len(streams),
        "filtered_streams": len(filtered_streams),
        "streams": filtered_streams,
        "all_streams": streams
    })

@app.route("/api/nats/streams/<pc_ip>/history", methods=["GET"])
def api_nats_get_stream_history(pc_ip):
    """Get historical data for a specific stream."""
    stream_name = request.args.get("stream_name")
    if not stream_name:
        return jsonify({"ok": False, "error": "stream_name parameter required"}), 400
    
    # Read historical data from file
    stream_file = NATS_STREAM_DATA_DIR / f"{pc_ip.replace('.', '_')}_streams.json"
    
    if not stream_file.exists():
        return jsonify({"ok": False, "error": "No data available"}), 404
    
    try:
        with open(stream_file, "r") as f:
            data = json.load(f)
        
        # Find the specific stream
        stream_data = None
        for stream in data.get("streams", []):
            if stream["name"] == stream_name:
                stream_data = stream
                break
        
        if not stream_data:
            return jsonify({"ok": False, "error": "Stream not found"}), 404
        
        return jsonify({
            "ok": True,
            "stream": stream_data,
            "timestamp": data.get("timestamp")
        })
    
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)}), 500

################################################################################
# Data Platform Analyzer Routes
################################################################################

@app.route("/api/data_platform/logs", methods=["POST"])
def api_data_platform_logs():
    """Fetch logs from data platform components."""
    data = request.get_json() or {}
    
    pc_ip = data.get("pc_ip", "").strip()
    namespace = data.get("namespace", "ntnx-ncm-common")
    pods = data.get("pods", [])
    minutes = int(data.get("minutes", 15))
    
    if not pods:
        return jsonify({"ok": False, "error": "No pods selected"}), 400
    
    # Determine kubeconfig to use
    if pc_ip:
        kubeconfig_path = KUBECONFIG_DIR / f"{pc_ip}_kubeconfig"
        if not kubeconfig_path.exists():
            return jsonify({"ok": False, "error": f"Kubeconfig not found for {pc_ip}"}), 404
        kubeconfig_arg = f"--kubeconfig={kubeconfig_path}"
    else:
        kubeconfig_arg = ""
    
    all_logs = []
    pod_names = []
    error_count = 0
    warning_count = 0
    
    try:
        # Calculate time window
        since_time = f"{minutes}m"
        
        for pod_prefix in pods:
            # Get actual pod name
            cmd = ["kubectl", "get", "pods", "-n", namespace, "-o", "name"]
            if kubeconfig_arg:
                cmd.append(kubeconfig_arg)
            
            result = subprocess.run(cmd, capture_output=True, text=True, timeout=30)
            
            if result.returncode != 0:
                all_logs.append(f"[ERROR] Failed to list pods in namespace {namespace}: {result.stderr}")
                continue
            
            # Find matching pods
            matching_pods = [
                line.replace("pod/", "").strip()
                for line in result.stdout.split('\n')
                if pod_prefix in line
            ]
            
            if not matching_pods:
                all_logs.append(f"[WARNING] No pods found matching '{pod_prefix}' in namespace {namespace}")
                continue
            
            # Fetch logs from each matching pod
            for pod_name in matching_pods:
                pod_names.append(pod_name)
                all_logs.append(f"\n{'='*80}")
                all_logs.append(f"Pod: {pod_name} (namespace: {namespace})")
                all_logs.append(f"{'='*80}\n")
                
                cmd = ["kubectl", "logs", pod_name, "-n", namespace, f"--since={since_time}", "--tail=1000"]
                if kubeconfig_arg:
                    cmd.append(kubeconfig_arg)
                
                result = subprocess.run(cmd, capture_output=True, text=True, timeout=60)
                
                if result.returncode != 0:
                    all_logs.append(f"[ERROR] Failed to fetch logs from {pod_name}: {result.stderr}")
                else:
                    logs = result.stdout
                    all_logs.append(logs)
                    
                    # Count errors and warnings
                    for line in logs.split('\n'):
                        if 'ERROR' in line.upper():
                            error_count += 1
                        if 'WARN' in line.upper():
                            warning_count += 1
        
        combined_logs = '\n'.join(all_logs)
        line_count = len(combined_logs.split('\n'))
        
        return jsonify({
            "ok": True,
            "logs": combined_logs,
            "line_count": line_count,
            "stats": {
                "total_lines": line_count,
                "errors": error_count,
                "warnings": warning_count,
                "pods": pod_names
            }
        })
    
    except subprocess.TimeoutExpired:
        return jsonify({"ok": False, "error": "Timeout while fetching logs"}), 500
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)}), 500

@app.route("/api/restart-service", methods=["POST"])
def api_restart_service():
    """
    Restart the bulk-snapshots-ui service.
    Checks for running jobs first and requires confirmation if jobs exist.
    """
    data = request.get_json() or {}
    force = data.get("force", False)  # User confirmed despite running jobs
    
    # Check for running jobs
    running_jobs = []
    with _log_jobs_lock:
        for job_id, job_info in _log_jobs.items():
            if job_info.get("status") == "running":
                running_jobs.append({
                    "job_id": job_id,
                    "feature": job_info.get("feature", "unknown"),
                    "run_id": job_info.get("run_id", job_id),
                    "status": job_info.get("status"),
                    "pc_host": job_info.get("pc_host", ""),
                    "started_at": job_info.get("started_at", "")
                })
    
    # If jobs are running and not forced, return warning
    if running_jobs and not force:
        return jsonify({
            "success": False,
            "needs_confirmation": True,
            "running_jobs": running_jobs,
            "message": f"There are {len(running_jobs)} job(s) currently running. Restarting will terminate them."
        }), 200
    
    # Proceed with restart - use background thread to delay restart after sending response
    def delayed_restart():
        """Restart service after a small delay to allow response to be sent"""
        import time
        time.sleep(0.5)  # Give time for response to be sent
        try:
            subprocess.run(
                ["sudo", "systemctl", "restart", "bulk-snapshots-ui"],
                capture_output=True,
                text=True,
                timeout=10
            )
        except Exception as e:
            app.logger.error(f"Background restart failed: {e}")
    
    # Start restart in background thread
    import threading
    restart_thread = threading.Thread(target=delayed_restart, daemon=True)
    restart_thread.start()
    
    # Send response immediately (before restart kills the process)
    return jsonify({
        "success": True,
        "message": "Service restart initiated. Page will reload automatically."
    }), 200


if __name__ == "__main__":
    # 0.0.0.0: reachable via host FQDN/IP from other machines (firewall permitting).
    # Local-only: BULK_SNAP_HOST=127.0.0.1 python app.py
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
    )
    host = os.environ.get("BULK_SNAP_HOST", "0.0.0.0")
    port = int(os.environ.get("BULK_SNAP_PORT", "8765"))
    # threaded=False serializes HTTP handlers so Werkzeug access lines don't interleave on the terminal.
    threaded = os.environ.get("BULK_SNAP_THREADED", "1").strip().lower() not in ("0", "false", "no")
    socketio.run(app, host=host, port=port, debug=False, allow_unsafe_werkzeug=True)
