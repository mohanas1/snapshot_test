"""
Open real TCP and UDP sessions between VMs.

Each direction is repeated for every destination port. Python sockets send a
random size on every write unless payload mode is fixed. iperf3 is used only
when both VMs have it.

Example:
  python3 vm_ipfix_traffic.py --vm-ips 10.37.53.39,10.37.49.190 --duration 30
  python3 vm_ipfix_traffic.py --vm-ips 10.37.53.39,10.37.49.190 --ports 80,443,5201 --proto both
"""

import argparse
import base64
import ipaddress
import json
import os
import random
import re
import shlex
import signal
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from dateutil import tz

try:
    import paramiko
except ImportError:
    sys.exit("paramiko is required: pip install paramiko")

from ipfix_ssh_pool import ManagedSSHHandle, SSHConnectionManager
from ipfix_controller import (
    AgentPool,
    AgentUnavailableError,
    BackendMetrics,
    DistributedScheduler,
    FlowLease,
    FlowStartRateController,
    create_agent_pool,
)
from ipfix_controller.agent_client import AgentClientError


# Lazy-load default IPs to avoid FileNotFoundError at import time
DEFAULT_IPS = []
def _load_default_ips():
    global DEFAULT_IPS
    if not DEFAULT_IPS:
        ips_file = os.path.join(os.path.dirname(os.path.abspath(__file__)), "ips_on_host.txt")
        if os.path.exists(ips_file):
            DEFAULT_IPS = open(ips_file).read().split()
    return DEFAULT_IPS

# "random" picks a new length on every write. "fixed" repeats PAYLOAD_FIXED.
PAYLOAD_MODE = "random"
PAYLOAD_FIXED = 1400
PAYLOAD_RANDOM_MIN = 1
PAYLOAD_RANDOM_MAX = 1400

# Active schedule. Set this to one name from the blocks below.
#   sequential, same_vm, unique_vms, fan_out, fan_in, spread,
#   first_to_all, all_to_first, randomized_mesh, client_server_pair, port_scan_burst
PARALLEL_MODE = "unique_vms"
# Stop further batches. SIGUSR1 and SIGTERM set this during keep-alive.
_TEARDOWN_REQUESTED = threading.Event()

# sequential — one flow finishes before the next starts
SEQUENTIAL_PARALLEL = False
SEQUENTIAL_THREAD_COUNT = 1

# same_vm — one source and one destination, several ports at once
SAME_VM_PARALLEL = True
SAME_VM_THREAD_COUNT = 5

# unique_vms — each running flow uses two VMs that no other flow is using
UNIQUE_VMS_PARALLEL = True
UNIQUE_VMS_THREAD_COUNT = 20

# fan_out — one source sends to several destinations at once
FAN_OUT_PARALLEL = True
FAN_OUT_THREAD_COUNT = 5

# fan_in — several sources send to one destination at once, each on its own port
FAN_IN_PARALLEL = True
FAN_IN_THREAD_COUNT = 10

# spread — any flows at once; a VM may be in more than one flow
SPREAD_PARALLEL = True
SPREAD_THREAD_COUNT = 5

# first_to_all — first IP sends every port to every other VM
FIRST_TO_ALL_PARALLEL = True
FIRST_TO_ALL_THREAD_COUNT = 10

# all_to_first — every other VM sends every port to the first IP
ALL_TO_FIRST_PARALLEL = True
ALL_TO_FIRST_THREAD_COUNT = 10

# randomized_mesh — the built flows run in a random order
RANDOMIZED_MESH_PARALLEL = True
RANDOMIZED_MESH_THREAD_COUNT = 10

# client_server_pair — first half of the VM list sends to the second half
CLIENT_SERVER_PAIR_PARALLEL = True
CLIENT_SERVER_PAIR_THREAD_COUNT = 10

# port_scan_burst — one source and destination, ports spread across the batch
PORT_SCAN_BURST_PARALLEL = True
PORT_SCAN_BURST_THREAD_COUNT = 10

#nn mode - all source IPs to all destination IPs, all source ports to all destination ports
NN_PARALLEL = True
NN_THREAD_COUNT = 50

PARALLEL_OPTIONS = {
    "sequential": {
        "parallel": SEQUENTIAL_PARALLEL,
        "thread_count": SEQUENTIAL_THREAD_COUNT,
        "detail": "one flow at a time",
    },
    "same_vm": {
        "parallel": SAME_VM_PARALLEL,
        "thread_count": SAME_VM_THREAD_COUNT,
        "detail": "one source and one destination, several ports at once",
    },
    "unique_vms": {
        "parallel": UNIQUE_VMS_PARALLEL,
        "thread_count": UNIQUE_VMS_THREAD_COUNT,
        "detail": "each flow uses two VMs that no other flow is using",
    },
    "fan_out": {
        "parallel": FAN_OUT_PARALLEL,
        "thread_count": FAN_OUT_THREAD_COUNT,
        "detail": "one source sends to several destinations at once",
    },
    "fan_in": {
        "parallel": FAN_IN_PARALLEL,
        "thread_count": FAN_IN_THREAD_COUNT,
        "detail": "several sources send to one destination at once, each on its own port",
    },
    "spread": {
        "parallel": SPREAD_PARALLEL,
        "thread_count": SPREAD_THREAD_COUNT,
        "detail": "any flows at once; a VM may be in more than one flow",
    },
    "first_to_all": {
        "parallel": FIRST_TO_ALL_PARALLEL,
        "thread_count": FIRST_TO_ALL_THREAD_COUNT,
        "detail": "first IP sends every port to every other VM",
    },
    "all_to_first": {
        "parallel": ALL_TO_FIRST_PARALLEL,
        "thread_count": ALL_TO_FIRST_THREAD_COUNT,
        "detail": "every other VM sends every port to the first IP",
    },
    "randomized_mesh": {
        "parallel": RANDOMIZED_MESH_PARALLEL,
        "thread_count": RANDOMIZED_MESH_THREAD_COUNT,
        "detail": "built flows run in a random order",
    },
    "client_server_pair": {
        "parallel": CLIENT_SERVER_PAIR_PARALLEL,
        "thread_count": CLIENT_SERVER_PAIR_THREAD_COUNT,
        "detail": "first half of the VM list sends to the second half",
    },
        "port_scan_burst": {
            "parallel": PORT_SCAN_BURST_PARALLEL,
            "thread_count": PORT_SCAN_BURST_THREAD_COUNT,
            "detail": "one source and destination, ports spread across the batch",
        },
        "nn": {
            "parallel": NN_PARALLEL,
            "thread_count": NN_THREAD_COUNT,
            "detail": "all source IPs to all destination IPs, all source ports to all destination ports",
        },
}
PRINT_LOCK = threading.Lock()

# Listener readiness / wait_pid tuning (not CLI — keep CLI unchanged).
# Under rate-controlled SSH storms, a short ready window plus per-poll SSH
# execs exhausts MaxSessions and yields empty "failed to start background"
# / "alive but not bound" failures. Prefer one guest-side wait and a longer
# ready budget so small VMs can finish bind under load.
LISTENER_READY_TIMEOUT_SEC = 15.0
LISTENER_READY_POLL_SEC = 0.1
WAIT_PID_POLL_SEC = 0.05
START_BACKGROUND_ATTEMPTS = 3

# Guest-side worker scripts (deployed once per VM instead of huge python -c).
REMOTE_WORKER_DIR = "/tmp/ipfix_live_workers"
REMOTE_SERVER_SCRIPT = "%s/server.py" % REMOTE_WORKER_DIR
REMOTE_CLIENT_SCRIPT = "%s/client.py" % REMOTE_WORKER_DIR
_DEPLOYED_WORKER_HOSTS = set()
_DEPLOYED_WORKER_GUARD = threading.Lock()

# Never use these as SSH-backed traffic listen ports: start_server runs
# `fuser -k <port>/tcp` which would kill sshd when port=22 and brick the
# control plane mid-run.
SSH_CONTROL_PLANE_PORTS = frozenset({22})

# SSH connection pool defaults (overridable via CLI)
SSH_MAX_CONNECTIONS_PER_VM = 1
SSH_MAX_CHANNELS_PER_CONNECTION = 4
SSH_RECONNECT_ATTEMPTS = 2
SSH_HEALTH_CHECK_INTERVAL_SEC = 30.0

# Scheduler: max concurrent flows that may touch one VM in a single wave.
# Aligns with typical pooled SSH channel budget (connections × channels).
SCHEDULER_MAX_FLOWS_PER_VM = SSH_MAX_CONNECTIONS_PER_VM * SSH_MAX_CHANNELS_PER_CONNECTION


def log_line(message):
    """Print one status line without interleaving it with another thread."""
    with PRINT_LOCK:
        now = datetime.now(tz=tz.tzlocal())
        print("%s %s" % (now.isoformat(), message), flush=True)
CLIENT_LOCKS = {}
PORT_LOCKS = {}
PORT_LOCKS_GUARD = threading.Lock()
# Set in main(); used by run()/_open_exec_channel for ManagedSSHHandle clients.
_SSH_MANAGER = None
# Last build_waves metrics (for tests / end-of-plan logging).
_LAST_SCHEDULER_METRICS = None
# Execution backend: "ssh" (legacy Paramiko) or "agent" (guest HTTP agents).
_EXECUTION_BACKEND = "ssh"
_AGENT_POOL = None
_BACKEND_METRICS = None
_DIST_SCHEDULER = None


def parse_vm_ips(raw_values, ip_file):
    """Return a de-duplicated list of VM IPv4 addresses."""
    tokens = []
    for value in raw_values or []:
        tokens.extend(value.replace(",", " ").split())
    if not tokens and ip_file:
        with open(ip_file) as handle:
            tokens = handle.read().replace(",", " ").split()
    addresses = []
    seen = set()
    for token in tokens:
        ip = str(ipaddress.ip_address(token))
        if ip not in seen:
            seen.add(ip)
            addresses.append(ip)
    if len(addresses) < 2:
        sys.exit("Need at least two VM IPs via --vm-ips or --ip-file")
    return addresses


def connect(ip, user, password, key_file, ssh_timeout):
    """Open an SSH session. Password and key are optional together.

    Prefer SSHConnectionManager for production paths; this helper remains for
    direct/legacy callers and compatibility.
    """
    client = paramiko.SSHClient()
    client.set_missing_host_key_policy(paramiko.AutoAddPolicy())
    kwargs = {"hostname": ip, "username": user, "timeout": ssh_timeout, "banner_timeout": ssh_timeout}
    if key_file:
        kwargs["key_filename"] = key_file
    if password:
        kwargs["password"] = password
    try:
        client.connect(**kwargs)
    except Exception:
        client.close()
        raise
    return client


def run(client, command, timeout):
    """Run a remote command and return exit code, stdout, stderr.

    ManagedSSHHandle routes through the connection pool (bounded channels,
    reconnect). Raw Paramiko clients keep the legacy CLIENT_LOCKS path used by
    unit tests. Locks cover only channel open / command completion, never the
    full multi-step flow.
    """
    if isinstance(client, ManagedSSHHandle):
        return client.manager.exec_command(client.host, command, timeout)
    with CLIENT_LOCKS[client]:
        _, stdout, stderr = client.exec_command(command, timeout=timeout)
        exit_code = stdout.channel.recv_exit_status()
        out = stdout.read().decode("utf-8", "replace")
        err = stderr.read().decode("utf-8", "replace")
    return exit_code, out, err


def _open_exec_channel(client, command, channel_timeout):
    """Open one exec channel; caller waits outside any short open lock."""
    if isinstance(client, ManagedSSHHandle):
        return client.manager.open_exec_channel(client.host, command, channel_timeout)
    with CLIENT_LOCKS[client]:
        transport = client.get_transport()
        if transport is None or not transport.is_active():
            raise RuntimeError("SSH transport is inactive")
        channel = transport.open_session()
        channel.settimeout(channel_timeout)
        channel.exec_command(command)
        return channel


def dest_port_lock(ip, proto, port):
    """One listener per destination, protocol, and port."""
    key = (ip, proto, port)
    with PORT_LOCKS_GUARD:
        if key not in PORT_LOCKS:
            PORT_LOCKS[key] = threading.Lock()
        return PORT_LOCKS[key]


def remote_python(client):
    """
    Pick a usable Python binary on the VM.

    Prefer python3, but accept python (including 2.7). Probe PATH names and
    common absolute paths so non-interactive SSH (minimal PATH) still works.
    """
    candidates = (
        "python3",
        "python",
        "/usr/bin/python3",
        "/usr/bin/python",
        "/bin/python3",
        "/bin/python",
        "/usr/local/bin/python3",
        "/usr/local/bin/python",
    )
    seen = set()
    for binary in candidates:
        try:
            if binary.startswith("/"):
                code, out, _ = run(
                    client, "test -x %s && printf '%%s' %s" % (shlex.quote(binary), shlex.quote(binary)),
                    timeout=15)
            else:
                code, out, _ = run(client, "command -v %s" % shlex.quote(binary), timeout=15)
        except Exception:
            continue
        if code != 0 or not (out or "").strip():
            continue
        resolved = out.strip().splitlines()[-1].strip()
        if not resolved or resolved in seen:
            continue
        seen.add(resolved)
        # Confirm the binary actually runs (broken symlink / wrong interpreter).
        try:
            vcode, vout, _ = run(
                client,
                "%s -c %s" % (
                    shlex.quote(resolved),
                    shlex.quote("import sys; sys.stdout.write(str(sys.version_info[0]))")),
                timeout=15)
        except Exception:
            continue
        if vcode == 0 and (vout or "").strip() in ("2", "3"):
            return resolved
    return None


def has_iperf3(client):
    for binary in ("iperf3", "/usr/bin/iperf3", "/usr/local/bin/iperf3"):
        try:
            if binary.startswith("/"):
                code, out, _ = run(
                    client, "test -x %s && printf '%%s' %s" % (shlex.quote(binary), shlex.quote(binary)),
                    timeout=15)
            else:
                code, out, _ = run(client, "command -v %s" % shlex.quote(binary), timeout=15)
        except Exception:
            continue
        if code == 0 and (out or "").strip():
            return True
    return False


PYTHON_SERVER = r"""
import socket, sys, time
proto = sys.argv[1]
port = int(sys.argv[2])
timeout = int(sys.argv[3])
if proto == "udp":
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    try:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEPORT, 1)
    except (AttributeError, OSError):
        pass  # SO_REUSEPORT not available on all platforms
    sock.bind(("0.0.0.0", port))
    sock.settimeout(2)
    total = 0
    packets = 0
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            data, _addr = sock.recvfrom(65535)
        except socket.timeout:
            if packets:
                break
            continue
        total += len(data)
        packets += 1
    sock.close()
    sys.stdout.write("proto udp bytes_received %s packets %s\n" % (total, packets))
else:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    try:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEPORT, 1)
    except (AttributeError, OSError):
        pass  # SO_REUSEPORT not available on all platforms
    sock.bind(("0.0.0.0", port))
    sock.listen(1)
    sock.settimeout(timeout)
    try:
        conn, _addr = sock.accept()
    except socket.timeout:
        sys.stderr.write("timeout waiting for connection\n")
        sys.exit(1)
    total = 0
    packets = 0
    conn.settimeout(timeout)
    while True:
        try:
            data = conn.recv(65536)
        except socket.timeout:
            break
        if not data:
            break
        total += len(data)
        packets += 1
    conn.close()
    sock.close()
    sys.stdout.write("proto tcp bytes_received %s packets %s\n" % (total, packets))
"""

PYTHON_CLIENT = r"""
import random, socket, sys, time
proto = sys.argv[1]
dest = sys.argv[2]
port = int(sys.argv[3])
duration = int(sys.argv[4])
payload_mode = sys.argv[5]
payload_min = int(sys.argv[6])
payload_max = int(sys.argv[7])
buffer = b"x" * payload_max
if payload_mode == "fixed":
    payload_label = str(payload_min)
else:
    payload_label = "random %s-%s" % (payload_min, payload_max)

def next_payload():
    if payload_mode == "fixed":
        size = payload_min
    else:
        size = random.randint(payload_min, payload_max)
    return buffer[:size]

def report_source_port(sock):
    src_port = sock.getsockname()[1]
    sys.stdout.write("src_port %s\n" % src_port)
    sys.stdout.flush()
    return src_port

sport = int(sys.argv[8]) if len(sys.argv) > 8 else 0
if proto == "udp":
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    try:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEPORT, 1)
    except (AttributeError, OSError):
        pass  # SO_REUSEPORT not available on all platforms
    sock.bind(("", sport))
    src_port = report_source_port(sock)
    end = time.time() + duration
    sent = 0
    packets = 0
    # duration 0 => one datagram then close; otherwise send until end
    while True:
        payload = next_payload()
        sock.sendto(payload, (dest, port))
        sent += len(payload)
        packets += 1
        if duration <= 0 or time.time() >= end:
            break
        time.sleep(0.01)
    sock.close()
    sys.stdout.write("proto udp src_port %s dst_port %s payload %s bytes_sent %s packets %s\n" % (
        src_port, port, payload_label, sent, packets))
else:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    try:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEPORT, 1)
    except (AttributeError, OSError):
        pass  # SO_REUSEPORT not available on all platforms
    sock.bind(("", sport))
    sock.settimeout(15)
    sock.connect((dest, port))
    sock.settimeout(None)
    src_port = report_source_port(sock)
    end = time.time() + duration
    sent = 0
    packets = 0
    # duration 0 => one write then close; otherwise write until end
    while True:
        payload = next_payload()
        sent += sock.send(payload)
        packets += 1
        if duration <= 0 or time.time() >= end:
            break
    sock.close()
    sys.stdout.write("proto tcp src_port %s dst_port %s payload %s bytes_sent %s packets %s\n" % (
        src_port, port, payload_label, sent, packets))
"""


def _client_host_key(client):
    """Stable key for per-VM caches (deploy markers, etc.)."""
    host = getattr(client, "host", None)
    if host:
        return str(host)
    return "id:%s" % id(client)


def ensure_remote_workers(client):
    """
    Deploy PYTHON_SERVER / PYTHON_CLIENT to guest files once per VM.

    Avoids multi-KB `python -c` on every flow start (fragile under SSH storms
    and slower to compile on small VMs).
    """
    key = _client_host_key(client)
    with _DEPLOYED_WORKER_GUARD:
        if key in _DEPLOYED_WORKER_HOSTS:
            return
    # Encode without newlines so a single remote shell line stays intact.
    server_b64 = base64.b64encode(PYTHON_SERVER.encode("utf-8")).decode("ascii")
    client_b64 = base64.b64encode(PYTHON_CLIENT.encode("utf-8")).decode("ascii")
    deploy_cmd = (
        "mkdir -p %(dir)s && "
        "printf '%%s' %(server_b64)s | base64 -d > %(server)s && "
        "printf '%%s' %(client_b64)s | base64 -d > %(client)s && "
        "chmod 755 %(server)s %(client)s && "
        "test -s %(server)s && test -s %(client)s"
    ) % {
        "dir": shlex.quote(REMOTE_WORKER_DIR),
        "server_b64": shlex.quote(server_b64),
        "client_b64": shlex.quote(client_b64),
        "server": shlex.quote(REMOTE_SERVER_SCRIPT),
        "client": shlex.quote(REMOTE_CLIENT_SCRIPT),
    }
    code, out, err = run(client, deploy_cmd, timeout=60)
    if code != 0:
        raise RuntimeError(
            "failed to deploy guest worker scripts: code=%s err=%s out=%s" % (
                code, (err or "").strip()[:300], (out or "").strip()[:200]))
    with _DEPLOYED_WORKER_GUARD:
        _DEPLOYED_WORKER_HOSTS.add(key)


def clear_remote_worker_deploy_cache(host=None):
    """Test helper: forget deploy markers (all hosts, or one)."""
    with _DEPLOYED_WORKER_GUARD:
        if host is None:
            _DEPLOYED_WORKER_HOSTS.clear()
        else:
            _DEPLOYED_WORKER_HOSTS.discard(str(host))


def start_background(client, command, log_path, attempts=None):
    """Start a remote process that survives the SSH channel. Return its pid."""
    attempts = START_BACKGROUND_ATTEMPTS if attempts is None else max(1, int(attempts))
    log_q = shlex.quote(log_path)
    pid_path = "%s.pid" % log_path
    pid_q = shlex.quote(pid_path)
    # Write pid to a file first so empty SSH stdout under load is recoverable.
    wrapped = (
        "rm -f %(pid)s; "
        "nohup %(cmd)s > %(log)s 2>&1 & echo $! > %(pid)s; "
        "pid=$(cat %(pid)s 2>/dev/null || true); "
        "if [ -n \"$pid\" ] && kill -0 \"$pid\" 2>/dev/null; then "
        "  printf '%%s\\n' \"$pid\"; exit 0; "
        "fi; "
        "printf 'start_failed pid=%%s\\n' \"$pid\"; "
        "tail -n 40 %(log)s 2>/dev/null || true; "
        "exit 1"
    ) % {"cmd": command, "log": log_q, "pid": pid_q}

    last_detail = ""
    for attempt in range(attempts):
        try:
            code, out, err = run(client, wrapped, timeout=30)
        except Exception as exc:
            last_detail = "ssh_error=%s" % exc
            time.sleep(0.15 * (attempt + 1))
            continue
        text = ((out or "") + "\n" + (err or "")).strip()
        pid = None
        for token in (out or "").strip().split():
            if token.isdigit():
                pid = int(token)
        if pid is None:
            # Recover from pidfile if stdout was truncated/empty.
            try:
                pcode, pout, _ = run(
                    client, "cat %s 2>/dev/null" % pid_q, timeout=10)
                if pcode == 0 and (pout or "").strip().split():
                    cand = (pout or "").strip().split()[-1]
                    if cand.isdigit():
                        alive, _, _ = run(
                            client, "kill -0 %s 2>/dev/null" % cand, timeout=10)
                        if alive == 0:
                            pid = int(cand)
            except Exception:
                pass
        if code == 0 and pid is not None:
            return pid
        last_detail = "code=%s attempt=%s/%s detail=%s" % (
            code, attempt + 1, attempts, (text or "empty")[:400])
        time.sleep(0.15 * (attempt + 1))
    raise RuntimeError("failed to start background command: %s" % last_detail)


def _port_bound_check_command(proto, port):
    """Shell snippet that exits 0 only if proto/port is bound on the guest.

    Do not use `ss -H`: older iproute (CentOS/RHEL 7 guests) reject -H as
    invalid, which made every readiness check fail with "alive but not bound"
    even while the listener was LISTENing.
    """
    port = int(port)
    if proto == "tcp":
        # Prefer LISTEN lines; fall back to :port match / netstat.
        return (
            "(ss -ltn 'sport = :%(port)d' 2>/dev/null | grep -E -q 'LISTEN') || "
            "(ss -ltn 2>/dev/null | grep -E -q 'LISTEN[^[:space:]]*[[:space:]].*:%(port)d[[:space:]]') || "
            "(ss -ltn 2>/dev/null | grep -E -q ':%(port)d[[:space:]]') || "
            "(netstat -ltn 2>/dev/null | grep -E -q ':%(port)d[[:space:]].*LISTEN')"
        ) % {"port": port}
    # UDP has no LISTEN state; require a UDP socket on the port.
    return (
        "(ss -uln 'sport = :%(port)d' 2>/dev/null | grep -E -q 'UNCONN|UDP|:%(port)d') || "
        "(ss -uln 2>/dev/null | grep -E -q ':%(port)d[[:space:]]') || "
        "(netstat -uln 2>/dev/null | grep -E -q ':%(port)d[[:space:]]')"
    ) % {"port": port}


def wait_listener_ready(client, proto, port, pid, log_path, timeout=None, poll_interval=None):
    """
    Block until the remote listener process is alive AND the port is bound.

    Uses one guest-side wait loop (single SSH exec) so readiness does not open
    a new channel every poll under high concurrency. Returns seconds waited.
    """
    timeout = LISTENER_READY_TIMEOUT_SEC if timeout is None else float(timeout)
    poll_interval = LISTENER_READY_POLL_SEC if poll_interval is None else float(poll_interval)
    timeout = max(0.05, timeout)
    poll_interval = max(0.01, poll_interval)
    port_check = _port_bound_check_command(proto, port)
    max_iters = max(1, int(timeout / poll_interval) + 1)
    # Exit 0 = bound, 1 = timeout still alive, 2 = process died.
    ready_cmd = (
        "pid=%(pid)d; n=0; max=%(max)d; "
        "while kill -0 \"$pid\" 2>/dev/null; do "
        "if %(port_check)s; then exit 0; fi; "
        "n=$((n+1)); [ \"$n\" -ge \"$max\" ] && exit 1; "
        "sleep %(poll).2f; "
        "done; exit 2"
    ) % {
        "pid": int(pid),
        "max": max_iters,
        "port_check": port_check,
        "poll": poll_interval,
    }

    started = time.time()
    try:
        code, _, _ = run(client, ready_cmd, timeout=timeout + 30)
    except Exception as exc:
        # Fall back to short poll loop if the long wait exec fails to open.
        code = None
        deadline = started + timeout
        while time.time() < deadline:
            poll_cmd = (
                "if ! kill -0 %(pid)d 2>/dev/null; then exit 2; fi; "
                "if %(port_check)s; then exit 0; else exit 1; fi"
            ) % {"pid": int(pid), "port_check": port_check}
            try:
                code, _, _ = run(client, poll_cmd, timeout=15)
            except Exception:
                time.sleep(poll_interval)
                continue
            if code == 0:
                return time.time() - started
            if code == 2:
                break
            time.sleep(poll_interval)
        if code is None:
            raise RuntimeError(
                "listener ready wait failed (ssh): %s" % exc) from exc

    elapsed = time.time() - started
    if code == 0:
        return elapsed

    detail = read_remote_file(client, log_path).strip()
    if code == 2:
        raise RuntimeError(
            "listener exited before port was ready: %s" % (detail or "no log"))

    alive_code, _, _ = run(client, "kill -0 %d 2>/dev/null" % int(pid), timeout=15)
    if alive_code != 0:
        raise RuntimeError(
            "listener exited before ready (timeout %.1fs): %s" % (timeout, detail or "no log"))
    raise RuntimeError(
        "listener pid %s alive but %s port %s not bound within %.1fs: %s" % (
            pid, proto, port, timeout, detail or "no log"))


def _wait_pid_poll(client, pid, timeout, poll_interval):
    """Fallback: short-interval kill -0 polls (lock released between polls)."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        code, _, _ = run(client, "kill -0 %s 2>/dev/null" % pid, timeout=15)
        if code != 0:
            return True
        time.sleep(poll_interval)
    run(client, "kill %s 2>/dev/null || true" % pid, timeout=15)
    return False


def wait_pid(client, pid, timeout, poll_interval=None):
    """
    Block until the remote pid exits or the timeout elapses.

    Uses one SSH exec channel that polls on the guest, so the controller does
    not open a new connection per check. The SSH open lock / channel slot is
    held only for channel setup and while the wait channel is in flight;
    waiting for exit/EOF does not hold the per-VM pool lock.
    """
    if not pid:
        return True
    timeout = max(0.1, float(timeout))
    poll_interval = WAIT_PID_POLL_SEC if poll_interval is None else float(poll_interval)
    poll_interval = max(0.01, poll_interval)
    max_iters = max(1, int(timeout / poll_interval) + 1)

    remote = (
        "pid=%d; n=0; max=%d; "
        "while kill -0 \"$pid\" 2>/dev/null; do "
        "n=$((n+1)); "
        "[ \"$n\" -ge \"$max\" ] && { kill \"$pid\" 2>/dev/null || true; exit 1; }; "
        "sleep %.2f; "
        "done; exit 0"
    ) % (int(pid), max_iters, poll_interval)

    try:
        channel = _open_exec_channel(client, remote, timeout + 15)
    except Exception:
        return _wait_pid_poll(client, pid, timeout, poll_interval)

    deadline = time.time() + timeout + 5
    try:
        while not channel.exit_status_ready():
            if time.time() >= deadline:
                try:
                    channel.close()
                except Exception:
                    pass
                run(client, "kill %s 2>/dev/null || true" % pid, timeout=15)
                return False
            time.sleep(min(poll_interval, 0.05))
        status = channel.recv_exit_status()
        try:
            channel.recv(65535)
            channel.recv_stderr(65535)
        except Exception:
            pass
        return status == 0
    except Exception:
        try:
            channel.close()
        except Exception:
            pass
        run(client, "kill %s 2>/dev/null || true" % pid, timeout=15)
        return False


def stop_pid(client, pid):
    if pid:
        run(client, "kill %s 2>/dev/null || true" % pid, timeout=15)


def read_remote_file(client, path):
    code, out, _ = run(client, "cat %s" % shlex.quote(path), timeout=20)
    return out if code == 0 else ""


def start_server(client, python_bin, use_iperf, proto, port, ready_timeout,
                 ready_timeout_sec=None):
    """
    Listen on the destination VM.

    Returns (pid, log_path, listener_ready_sec) where listener_ready_sec is the
    time from process start until the port was observed bound.
    """
    # Never displace sshd / control-plane listeners (check before any SSH exec).
    if int(port) in SSH_CONTROL_PLANE_PORTS:
        raise RuntimeError(
            "refusing traffic listener on port %s (SSH control plane); "
            "remove it from --ports / --tcp-ports" % port)

    log_path = "/tmp/vm_flow_srv_%s_%s.log" % (proto, port)
    run(client, "rm -f %s %s" % (shlex.quote(log_path), shlex.quote(log_path + ".pid")), timeout=15)

    # Kill any existing process on this port to prevent "Address already in use".
    proto_flag = "tcp" if proto == "tcp" else "udp"
    run(client, "fuser -k %s/%s 2>/dev/null || true" % (port, proto_flag), timeout=10)
    time.sleep(0.3)  # Give kernel time to release the port

    if use_iperf:
        command = "iperf3 -s -1 -p %s" % port
    else:
        ensure_remote_workers(client)
        command = "%s %s %s %s %s" % (
            shlex.quote(python_bin), shlex.quote(REMOTE_SERVER_SCRIPT),
            proto, port, ready_timeout)
    pid = start_background(client, command, log_path)
    ready_sec = wait_listener_ready(
        client, proto, port, pid, log_path,
        timeout=LISTENER_READY_TIMEOUT_SEC if ready_timeout_sec is None else ready_timeout_sec)
    return pid, log_path, ready_sec


def start_client(client, python_bin, use_iperf, proto, dest_ip, port, duration, payload_mode, payload_min, payload_max, sport=0):
    """Send traffic from the source VM. Return pid and log path."""
    log_path = "/tmp/vm_flow_cli_%s_%s_%s_%s.log" % (proto, dest_ip.replace(".", "_"), port, sport or 0)
    run(client, "rm -f %s %s" % (shlex.quote(log_path), shlex.quote(log_path + ".pid")), timeout=15)
    if use_iperf:
        command = "iperf3 -c %s -t %s -p %s" % (dest_ip, duration, port)
        if sport:
            command += " --cport %s" % sport
        if proto == "udp":
            command += " -u -b 1M"
    else:
        ensure_remote_workers(client)
        command = "%s %s %s %s %s %s %s %s %s %s" % (
            shlex.quote(python_bin), shlex.quote(REMOTE_CLIENT_SCRIPT),
            proto, dest_ip, port, duration,
            payload_mode, payload_min, payload_max, sport or 0)
    pid = start_background(client, command, log_path)
    return pid, log_path


def read_source_port(client, log_path, timeout=25):
    """Return the client source port once the remote log records it."""
    pattern = re.compile(r"(?:^|\n)src_port (\d+)\b|local \S+ port (\d+)")
    deadline = time.time() + timeout
    attempts = 0
    while time.time() < deadline:
        # Force filesystem sync on every 5th attempt
        if attempts > 0 and attempts % 5 == 0:
            run(client, "sync", timeout=5)
        match = pattern.search(read_remote_file(client, log_path))
        if match:
            return int(match.group(1) or match.group(2))
        time.sleep(0.3)
        attempts += 1
    return None


def payload_label(payload_mode, payload_min, payload_max):
    """Text for logs. Fixed is one size. Random is a new size on every write."""
    if payload_mode == "fixed":
        return "%s bytes every write" % payload_min
    return "random %s-%s bytes every write" % (payload_min, payload_max)


def _group_in_order(jobs, keyfn):
    """Bucket jobs in the order their keys first appear."""
    order = []
    buckets = {}
    for job in jobs:
        key = keyfn(job)
        if key not in buckets:
            buckets[key] = []
            order.append(key)
        buckets[key].append(job)
    return [buckets[key] for key in order]


def _interleave(jobs, keyfn):
    """Take one job from each key in turn."""
    groups = _group_in_order(jobs, keyfn)
    mixed = []
    pending = True
    while pending:
        pending = False
        for group in groups:
            if group:
                mixed.append(group.pop(0))
                pending = True
    return mixed


def _chunk(items, size):
    return [items[index:index + size] for index in range(0, len(items), size)]


def _job_endpoints(job):
    """Return (src_ip, dst_ip, proto, port, sport) from a job tuple."""
    src, dst, proto, port = job[0], job[1], job[2], job[3]
    sport = job[4] if len(job) > 4 else 0
    return src["ip"], dst["ip"], proto, port, sport


def _dest_port_key(job):
    """Key matching dest_port_lock(ip, proto, port) — one listener per triple."""
    _src_ip, dst_ip, proto, port, _sport = _job_endpoints(job)
    return ("dport", dst_ip, proto, port)


class SchedulerMetrics(object):
    """Batch packing stats for one build_waves() call."""

    def __init__(self, mode, requested_batch_size):
        self.mode = mode
        self.requested_batch_size = int(requested_batch_size)
        self.actual_batch_sizes = []
        self.unique_sources_per_batch = []
        self.unique_destinations_per_batch = []
        self.deferred_flows = 0
        self.port_conflict_deferrals = 0
        self.vm_capacity_deferrals = 0
        self.scheduler_execution_sec = 0.0

    def record_wave(self, wave):
        self.actual_batch_sizes.append(len(wave))
        srcs = {job[0]["ip"] for job in wave}
        dsts = {job[1]["ip"] for job in wave}
        self.unique_sources_per_batch.append(len(srcs))
        self.unique_destinations_per_batch.append(len(dsts))

    def snapshot(self):
        sizes = self.actual_batch_sizes or [0]
        return {
            "mode": self.mode,
            "requested_batch_size": self.requested_batch_size,
            "batch_count": len(self.actual_batch_sizes),
            "actual_batch_sizes": list(self.actual_batch_sizes),
            "avg_batch_size": round(sum(sizes) / float(len(sizes)), 3),
            "min_batch_size": min(sizes),
            "max_batch_size": max(sizes),
            "unique_sources_per_batch": list(self.unique_sources_per_batch),
            "unique_destinations_per_batch": list(self.unique_destinations_per_batch),
            "deferred_flows": self.deferred_flows,
            "port_conflict_deferrals": self.port_conflict_deferrals,
            "vm_capacity_deferrals": self.vm_capacity_deferrals,
            "scheduler_execution_sec": round(self.scheduler_execution_sec, 4),
        }


def _select_waves(jobs, width, join_keys, metrics=None):
    """Pack jobs into waves. join_keys returns keys, None, or ('defer', reason)."""
    remaining = list(jobs)
    waves = []
    while remaining:
        used = set()
        wave = []
        deferred = []
        for job in remaining:
            if len(wave) >= width:
                deferred.append(job)
                if metrics is not None:
                    metrics.deferred_flows += 1
                continue
            keys = join_keys(job, used)
            if keys is None or (isinstance(keys, tuple) and keys and keys[0] == "defer"):
                deferred.append(job)
                if metrics is not None:
                    metrics.deferred_flows += 1
                    reason = keys[1] if isinstance(keys, tuple) and len(keys) > 1 else None
                    if reason == "port":
                        metrics.port_conflict_deferrals += 1
                    elif reason == "vm_capacity":
                        metrics.vm_capacity_deferrals += 1
                continue
            wave.append(job)
            used.update(keys)
        if not wave:
            # Progress guarantee: emit one deferred job alone (still subject to runtime locks).
            forced = deferred.pop(0)
            wave.append(forced)
            if metrics is not None:
                # That forced job was counted as deferred above; credit it back.
                metrics.deferred_flows = max(0, metrics.deferred_flows - 1)
        waves.append(wave)
        if metrics is not None:
            metrics.record_wave(wave)
        remaining = deferred
    return waves


def _vm_flow_count(used, ip):
    """How many in-wave flows already touch this VM (used is a set of markers)."""
    count = 0
    prefix = ("vm_flow", ip)
    for marker in used:
        if isinstance(marker, tuple) and len(marker) == 3 and marker[:2] == prefix:
            count = max(count, marker[2])
    return count


def _vm_capacity_keys(job, used, max_flows_per_vm):
    """
    Track per-VM in-wave flow counts via unique marker keys in the used set.
    Returns (keys_to_add, defer_reason_or_None).
    """
    src_ip, dst_ip, _proto, _port, _sport = _job_endpoints(job)
    keys = []
    # If src and dst are the same IP, only consume one capacity slot.
    endpoints = (src_ip,) if src_ip == dst_ip else (src_ip, dst_ip)
    for ip in endpoints:
        count = _vm_flow_count(used, ip)
        if count >= max_flows_per_vm:
            return None, "vm_capacity"
        keys.append(("vm_flow", ip, count + 1))
    return keys, None


def _fan_out_join_keys(job, used, max_flows_per_vm=SCHEDULER_MAX_FLOWS_PER_VM):
    """
    Fan-out packing (global):
    - One listener per (dst_ip, proto, port) in a wave.
    - A source may not target the same destination twice in one wave
      (preserves "fan to several destinations", not duplicate dests).
    - Bound concurrent flows per VM.
    Multiple sources may share a wave when those rules allow (fixes 1:1
    one-flow batches caused by packing each source group in isolation).
    """
    src_ip, dst_ip, _proto, _port, _sport = _job_endpoints(job)
    port_key = _dest_port_key(job)
    if port_key in used:
        return ("defer", "port")
    # Same source must not reuse a destination IP concurrently (classic fan_out).
    src_dst_ip_key = ("fan_src_dst", src_ip, dst_ip)
    if src_dst_ip_key in used:
        return None
    capacity_keys, reason = _vm_capacity_keys(job, used, max_flows_per_vm)
    if reason:
        return ("defer", reason)
    return (port_key, src_dst_ip_key) + tuple(capacity_keys)


def _fan_in_join_keys(job, used, max_flows_per_vm=SCHEDULER_MAX_FLOWS_PER_VM):
    """Fan-in: unique sources into one dest wave; dest port unique; VM capacity."""
    src_ip, dst_ip, proto, port, _sport = _job_endpoints(job)
    port_key = _dest_port_key(job)
    if port_key in used:
        return ("defer", "port")
    if ("fan_in_src", src_ip) in used:
        return None
    # One flow per (src,dst) in the wave.
    if ("fan_pair", src_ip, dst_ip) in used:
        return None
    capacity_keys, reason = _vm_capacity_keys(job, used, max_flows_per_vm)
    if reason:
        return ("defer", reason)
    return (port_key, ("fan_in_src", src_ip), ("fan_pair", src_ip, dst_ip)) + tuple(capacity_keys)


def _port_aware_spread_keys(job, used, max_flows_per_vm=SCHEDULER_MAX_FLOWS_PER_VM):
    """Allow any pair mix but never collide on dest listener or VM capacity."""
    port_key = _dest_port_key(job)
    if port_key in used:
        return ("defer", "port")
    capacity_keys, reason = _vm_capacity_keys(job, used, max_flows_per_vm)
    if reason:
        return ("defer", reason)
    return (port_key,) + tuple(capacity_keys)


def build_waves_fan_out_legacy(jobs, width):
    """Pre-optimization fan_out: pack each source IP in isolation (for comparisons)."""
    waves = []
    for group in _group_in_order(jobs, lambda job: job[0]["ip"]):
        mixed = _interleave(group, lambda job: job[1]["ip"])

        def fan_out_keys(job, used):
            dst_ip = job[1]["ip"]
            if dst_ip in used:
                return None
            return (dst_ip,)
        waves.extend(_select_waves(mixed, width, fan_out_keys))
    return waves


def build_waves(mode, jobs, width, max_flows_per_vm=None):
    """Group flows so concurrent ones match the selected schedule."""
    global _LAST_SCHEDULER_METRICS
    started = time.time()
    if max_flows_per_vm is None:
        max_flows_per_vm = SCHEDULER_MAX_FLOWS_PER_VM
    metrics = SchedulerMetrics(mode, width)

    if mode == "sequential" or width <= 1:
        waves = [[job] for job in jobs]
        for wave in waves:
            metrics.record_wave(wave)
    elif mode == "same_vm":
        waves = []
        for group in _group_in_order(jobs, lambda job: (job[0]["ip"], job[1]["ip"])):
            waves.extend(_chunk(group, width))
        for wave in waves:
            metrics.record_wave(wave)
    elif mode == "unique_vms":
        def unique_vm_keys(job, used):
            src_ip = job[0]["ip"]
            dst_ip = job[1]["ip"]
            port_key = _dest_port_key(job)
            if port_key in used:
                return ("defer", "port")
            if src_ip in used or dst_ip in used:
                return None
            return (src_ip, dst_ip, port_key)
        waves = _select_waves(jobs, width, unique_vm_keys, metrics=metrics)
    elif mode == "fan_out":
        # Interleave across sources and destinations so 1:1 pairs pack densely
        # instead of emitting one-flow batches per source group.
        if _DIST_SCHEDULER is not None:
            waves = _DIST_SCHEDULER.build_waves("fan_out", jobs, width, shuffle=False)
            for wave in waves:
                metrics.record_wave(wave)
        else:
            mixed = _interleave(jobs, lambda job: (job[0]["ip"], job[1]["ip"]))

            def fan_out_keys(job, used):
                return _fan_out_join_keys(job, used, max_flows_per_vm=max_flows_per_vm)
            waves = _select_waves(mixed, width, fan_out_keys, metrics=metrics)
    elif mode == "fan_in":
        mixed = _interleave(jobs, lambda job: (job[1]["ip"], job[0]["ip"]))

        def fan_in_keys(job, used):
            return _fan_in_join_keys(job, used, max_flows_per_vm=max_flows_per_vm)
        waves = _select_waves(mixed, width, fan_in_keys, metrics=metrics)
    elif mode == "spread":
        mixed = _interleave(jobs, lambda job: (job[0]["ip"], job[1]["ip"]))

        def spread_keys(job, used):
            return _port_aware_spread_keys(job, used, max_flows_per_vm=max_flows_per_vm)
        waves = _select_waves(mixed, width, spread_keys, metrics=metrics)
    elif mode == "first_to_all":
        mixed = _interleave(jobs, lambda job: job[1]["ip"])

        def first_to_all_keys(job, used):
            # Hub source fans out: unique dest IPs + dest port uniqueness.
            dst_ip = job[1]["ip"]
            port_key = _dest_port_key(job)
            if port_key in used:
                return ("defer", "port")
            if ("dst_ip", dst_ip) in used:
                return None
            capacity_keys, reason = _vm_capacity_keys(job, used, max_flows_per_vm)
            if reason:
                return ("defer", reason)
            return (port_key, ("dst_ip", dst_ip)) + tuple(capacity_keys)
        waves = _select_waves(mixed, width, first_to_all_keys, metrics=metrics)
    elif mode == "all_to_first":
        mixed = _interleave(jobs, lambda job: job[0]["ip"])

        def all_to_first_keys(job, used):
            src_ip = job[0]["ip"]
            port_key = _dest_port_key(job)
            if port_key in used:
                return ("defer", "port")
            if ("src_ip", src_ip) in used:
                return None
            capacity_keys, reason = _vm_capacity_keys(job, used, max_flows_per_vm)
            if reason:
                return ("defer", reason)
            return (port_key, ("src_ip", src_ip)) + tuple(capacity_keys)
        waves = _select_waves(mixed, width, all_to_first_keys, metrics=metrics)
    elif mode == "randomized_mesh":
        # Preserve random diversity order, but pack with dest-port + per-VM
        # capacity awareness to avoid unnecessary in-batch serialization.
        if _DIST_SCHEDULER is not None:
            waves = _DIST_SCHEDULER.build_waves(
                "randomized_mesh", jobs, width, shuffle=True)
            for wave in waves:
                metrics.record_wave(wave)
        else:
            shuffled = list(jobs)
            random.shuffle(shuffled)

            def mesh_keys(job, used):
                return _port_aware_spread_keys(
                    job, used, max_flows_per_vm=max_flows_per_vm)
            waves = _select_waves(shuffled, width, mesh_keys, metrics=metrics)
    elif mode == "client_server_pair":
        if not jobs:
            waves = []
        else:
            vm_list = sorted({job[0]["ip"] for job in jobs} | {job[1]["ip"] for job in jobs})
            midpoint = max(1, len(vm_list) // 2)
            clients = set(vm_list[:midpoint])
            servers = set(vm_list[midpoint:])
            filtered = [job for job in jobs if job[0]["ip"] in clients and job[1]["ip"] in servers]
            if not filtered:
                filtered = list(jobs)
            waves = _chunk(filtered, width)
        for wave in waves:
            metrics.record_wave(wave)
    elif mode == "port_scan_burst":
        waves = []
        for group in _group_in_order(jobs, lambda job: (job[0]["ip"], job[1]["ip"])):
            mixed = _interleave(group, lambda job: job[3])
            waves.extend(_chunk(mixed, width))
        for wave in waves:
            metrics.record_wave(wave)
    elif mode == "nn":
        waves = _chunk(jobs, width)
        for wave in waves:
            metrics.record_wave(wave)
    else:
        sys.exit("Unknown parallel mode %r. Choose one of: %s" % (
            mode, ", ".join(PARALLEL_OPTIONS)))

    metrics.scheduler_execution_sec = time.time() - started
    _LAST_SCHEDULER_METRICS = metrics
    return waves


def wave_has_dest_port_conflict(wave):
    """True if two jobs in the wave share the same dest_port_lock key."""
    seen = set()
    for job in wave:
        key = _dest_port_key(job)
        if key in seen:
            return True
        seen.add(key)
    return False


def flow_once(src, dst, python_bins, iperf_ok, proto, port, duration, payload_mode, payload_min, payload_max, traffic, sport=0):
    """One direction: server on dst, client on src."""
    with dest_port_lock(dst["ip"], proto, port):
        if _EXECUTION_BACKEND == "agent":
            return _flow_once_agent(
                src, dst, proto, port, duration, payload_mode, payload_min, payload_max, sport)
        return _flow_once(
            src, dst, python_bins, iperf_ok, proto, port, duration,
            payload_mode, payload_min, payload_max, traffic, sport)


def _flow_once(src, dst, python_bins, iperf_ok, proto, port, duration, payload_mode, payload_min, payload_max, traffic, sport=0):
    """Run one flow via legacy Paramiko SSH. Traffic itself overlaps across VMs."""
    use_iperf = traffic == "iperf3" or (traffic == "auto" and iperf_ok[src["ip"]] and iperf_ok[dst["ip"]])
    if traffic == "iperf3" and not use_iperf:
        raise RuntimeError("iperf3 is missing on %s or %s" % (src["ip"], dst["ip"]))
    tool = "iperf3" if use_iperf else "python"
    if use_iperf and proto == "udp":
        size = "1 Mbit/s iperf3"
    elif use_iperf:
        size = "iperf3 default block"
    else:
        size = payload_label(payload_mode, payload_min, payload_max)
    ready_timeout = max(duration, 0) + 20
    server_pid = None
    client_pid = None
    logged = False
    timings = {
        "listener_startup_sec": None,
        "listener_ready_sec": None,
        "client_startup_sec": None,
        "process_completion_sec": None,
        "cleanup_sec": None,
        "flow_execution_sec": None,
    }
    result = {
        "src": src["ip"],
        "dst": dst["ip"],
        "proto": proto.upper(),
        "tool": tool,
        "port": port,
        "src_port": None,
        "payload": size if tool == "python" else ("1 Mbit/s" if proto == "udp" else "iperf3 default"),
        "duration": duration,
        "client_log": "",
        "server_log": "",
        "finished": False,
        "error": "",
        "timings": timings,
    }
    flow_started = time.time()
    try:
        t0 = time.time()
        server_pid, server_log, listener_ready_sec = start_server(
            dst["client"], python_bins[dst["ip"]], use_iperf, proto, port, ready_timeout)
        timings["listener_startup_sec"] = round(time.time() - t0, 4)
        timings["listener_ready_sec"] = round(listener_ready_sec, 4)

        t0 = time.time()
        client_pid, client_log = start_client(
            src["client"], python_bins[src["ip"]], use_iperf, proto, dst["ip"], port, duration,
            payload_mode, payload_min, payload_max, sport)
        timings["client_startup_sec"] = round(time.time() - t0, 4)
        # Actual flow start: client process is up (not merely "SSH command submitted").
        if _BACKEND_METRICS is not None:
            _BACKEND_METRICS.record_flow_started()

        result["src_port"] = read_source_port(src["client"], client_log)
        src_port_text = result["src_port"] if result["src_port"] else "?"
        log_line("%s %s:%s -> %s:%s  %s  duration=%ss" % (
            proto.upper(), src["ip"], src_port_text, dst["ip"], port, size, duration))
        logged = True

        t0 = time.time()
        result["finished"] = wait_pid(src["client"], client_pid, max(duration, 0) + 25)
        timings["process_completion_sec"] = round(time.time() - t0, 4)

        t0 = time.time()
        result["client_log"] = read_remote_file(src["client"], client_log).strip()
        result["server_log"] = read_remote_file(dst["client"], server_log).strip()
        stop_pid(dst["client"], server_pid)
        stop_pid(src["client"], client_pid)
        server_pid = None
        client_pid = None
        timings["cleanup_sec"] = round(time.time() - t0, 4)
        if _BACKEND_METRICS is not None:
            if result["finished"] and not result["error"]:
                _BACKEND_METRICS.record_flow_completed()
            else:
                _BACKEND_METRICS.record_flow_failed()
    except Exception as exc:
        result["error"] = str(exc)
        if _BACKEND_METRICS is not None:
            _BACKEND_METRICS.record_flow_failed()
        if not logged:
            log_line("%s %s:? -> %s:%s  %s  duration=%ss  error=%s" % (
                proto.upper(), src["ip"], dst["ip"], port, size, duration, exc))
    finally:
        t0 = time.time()
        stop_pid(dst["client"], server_pid)
        stop_pid(src["client"], client_pid)
        if timings["cleanup_sec"] is None:
            timings["cleanup_sec"] = round(time.time() - t0, 4)
        else:
            timings["cleanup_sec"] = round(timings["cleanup_sec"] + (time.time() - t0), 4)
        timings["flow_execution_sec"] = round(time.time() - flow_started, 4)
        log_line(
            "TIMING %s %s->%s:%s listener=%.3fs ready=%.3fs client=%.3fs wait=%.3fs cleanup=%.3fs total=%.3fs" % (
                proto.upper(), src["ip"], dst["ip"], port,
                timings["listener_startup_sec"] or 0.0,
                timings["listener_ready_sec"] or 0.0,
                timings["client_startup_sec"] or 0.0,
                timings["process_completion_sec"] or 0.0,
                timings["cleanup_sec"] or 0.0,
                timings["flow_execution_sec"] or 0.0))
    return result


def _flow_once_agent(src, dst, proto, port, duration, payload_mode, payload_min, payload_max, sport=0,
                     cycle_number=None):
    """
    Run one flow via persistent guest agents (HTTP job API).

    Lifecycle accounting:
      submitted  — POST /v1/jobs returned (not a flow start)
      accepted   — agent state ACCEPTED/CREATED
      started    — send job reaches RUNNING (actual traffic)
      completed  — send COMPLETED (and listen not FAILED)
      failed     — terminal failure / agent unavailable
    """
    pool = _AGENT_POOL
    metrics = _BACKEND_METRICS
    if pool is None:
        raise RuntimeError("agent pool is not initialized")

    size = payload_label(payload_mode, payload_min, payload_max)
    tool = "python"
    timeout_sec = float(max(duration, 0) + 30)
    listen_id = AgentPool.new_job_id("listen")
    send_id = AgentPool.new_job_id("send")
    listen_job = None
    send_job = None
    logged = False
    flow_start_recorded = False

    timings = {
        "listener_startup_sec": None,
        "listener_ready_sec": None,
        "client_startup_sec": None,
        "process_completion_sec": None,
        "cleanup_sec": None,
        "flow_execution_sec": None,
        "listen_submit_sec": None,
        "send_submit_sec": None,
    }
    result = {
        "src": src["ip"],
        "dst": dst["ip"],
        "proto": proto.upper(),
        "tool": tool,
        "port": port,
        "src_port": None,
        "payload": size,
        "duration": duration,
        "client_log": "",
        "server_log": "",
        "finished": False,
        "error": "",
        "timings": timings,
        "execution_backend": "agent",
        "agent_listen_job_id": listen_id,
        "agent_send_job_id": send_id,
        "lifecycle": {
            "listen_submitted": False,
            "listen_accepted": False,
            "send_submitted": False,
            "send_accepted": False,
            "flow_started": False,
            "flow_completed": False,
            "flow_failed": False,
        },
    }
    if cycle_number is not None:
        result["cycle_number"] = cycle_number
        result["keepalive_mode"] = True

    flow_started_at = time.time()
    try:
        if pool.is_unavailable(dst["ip"]) or pool.is_unavailable(src["ip"]):
            raise AgentUnavailableError(
                "agent unavailable for %s or %s" % (src["ip"], dst["ip"]))

        # --- listen (destination) ---
        t0 = time.time()
        listen_body = {
            "job_id": listen_id,
            "role": "listen",
            "proto": proto,
            "port": int(port),
            "duration_sec": 0,  # wait up to timeout_sec for peer traffic
            "payload_mode": payload_mode,
            "payload_min": int(payload_min),
            "payload_max": int(payload_max),
            "timeout_sec": timeout_sec,
            "bind_ip": "0.0.0.0",
        }
        listen_job, _created, submit_lat = pool.submit_job(dst["ip"], listen_body)
        result["lifecycle"]["listen_submitted"] = True
        timings["listen_submit_sec"] = round(submit_lat, 4)
        state = str(listen_job.get("state", "")).upper()
        if state in ("CREATED", "ACCEPTED", "RUNNING"):
            result["lifecycle"]["listen_accepted"] = True
        timings["listener_startup_sec"] = round(time.time() - t0, 4)

        t0 = time.time()
        listen_job = pool.wait_job(
            dst["ip"], listen_id, ("RUNNING", "COMPLETED", "FAILED", "TIMED_OUT", "CANCELLED"),
            timeout_sec=min(15.0, timeout_sec))
        timings["listener_ready_sec"] = round(time.time() - t0, 4)
        if str(listen_job.get("state", "")).upper() not in ("RUNNING", "COMPLETED"):
            raise RuntimeError("listen job not ready: %s" % listen_job.get("state"))

        # --- send (source) ---
        t0 = time.time()
        send_body = {
            "job_id": send_id,
            "role": "send",
            "proto": proto,
            "port": int(port),
            "peer_ip": dst["ip"],
            "duration_sec": int(duration),
            "payload_mode": payload_mode,
            "payload_min": int(payload_min),
            "payload_max": int(payload_max),
            "timeout_sec": timeout_sec,
            "sport": int(sport or 0),
            "bind_ip": "0.0.0.0",
        }
        send_job, _created, submit_lat = pool.submit_job(src["ip"], send_body)
        result["lifecycle"]["send_submitted"] = True
        timings["send_submit_sec"] = round(submit_lat, 4)
        if str(send_job.get("state", "")).upper() in ("CREATED", "ACCEPTED", "RUNNING", "COMPLETED"):
            result["lifecycle"]["send_accepted"] = True
        timings["client_startup_sec"] = round(time.time() - t0, 4)

        send_job = pool.wait_job(
            src["ip"], send_id, ("RUNNING", "COMPLETED", "FAILED", "TIMED_OUT", "CANCELLED"),
            timeout_sec=min(15.0, timeout_sec))
        if str(send_job.get("state", "")).upper() in ("RUNNING", "COMPLETED"):
            result["lifecycle"]["flow_started"] = True
            flow_start_recorded = True
            if metrics is not None:
                metrics.record_flow_started()

        result["src_port"] = (send_job.get("result") or {}).get("src_port")
        src_port_text = result["src_port"] if result["src_port"] else "?"
        if cycle_number is None:
            log_line("%s %s:%s -> %s:%s  %s  duration=%ss  backend=agent" % (
                proto.upper(), src["ip"], src_port_text, dst["ip"], port, size, duration))
        else:
            log_line("%s %s:%s -> %s:%s  %s  duration=%ss  cycle=%d  backend=agent" % (
                proto.upper(), src["ip"], src_port_text, dst["ip"], port, size, duration, cycle_number))
        logged = True

        t0 = time.time()
        send_job = pool.wait_job(
            src["ip"], send_id, ("COMPLETED", "FAILED", "TIMED_OUT", "CANCELLED"),
            timeout_sec=timeout_sec)
        timings["process_completion_sec"] = round(time.time() - t0, 4)

        # Best-effort: wait for listen to finish receiving
        try:
            listen_job = pool.wait_job(
                dst["ip"], listen_id, ("COMPLETED", "FAILED", "TIMED_OUT", "CANCELLED"),
                timeout_sec=min(10.0, timeout_sec))
        except Exception:
            listen_job = pool.get_job(dst["ip"], listen_id)

        send_state = str(send_job.get("state", "")).upper()
        listen_state = str((listen_job or {}).get("state", "")).upper()
        send_result = send_job.get("result") or {}
        listen_result = (listen_job or {}).get("result") or {}
        result["src_port"] = send_result.get("src_port", result["src_port"])
        result["client_log"] = (
            "agent_send state=%s bytes_sent=%s packets_sent=%s note=%s" % (
                send_state, send_result.get("bytes_sent"), send_result.get("packets_sent"),
                send_result.get("note", "")))
        result["server_log"] = (
            "agent_listen state=%s bytes_received=%s packets_received=%s" % (
                listen_state, listen_result.get("bytes_received"),
                listen_result.get("packets_received")))
        if send_result.get("bytes_sent") is not None:
            result["bytes_sent"] = send_result.get("bytes_sent")
        if listen_result.get("bytes_received") is not None:
            result["bytes_received"] = listen_result.get("bytes_received")

        if send_state == "COMPLETED":
            result["finished"] = True
            result["lifecycle"]["flow_completed"] = True
            if metrics is not None:
                metrics.record_flow_completed()
        else:
            result["error"] = "send job %s" % send_state
            result["lifecycle"]["flow_failed"] = True
            if metrics is not None:
                metrics.record_flow_failed()

    except (AgentUnavailableError, AgentClientError, Exception) as exc:
        result["error"] = str(exc)
        result["lifecycle"]["flow_failed"] = True
        if metrics is not None and not result["lifecycle"].get("flow_completed"):
            # Only count failure once; avoid double-count if already recorded
            if not result.get("_failed_counted"):
                metrics.record_flow_failed()
                result["_failed_counted"] = True
        if isinstance(exc, AgentUnavailableError):
            for ip in (src["ip"], dst["ip"]):
                pool.mark_unavailable(ip, str(exc))
        if not logged:
            log_line("%s %s:? -> %s:%s  %s  duration=%ss  backend=agent error=%s" % (
                proto.upper(), src["ip"], dst["ip"], port, size, duration, exc))
    finally:
        t0 = time.time()
        for ip, jid in ((dst["ip"], listen_id), (src["ip"], send_id)):
            try:
                if jid:
                    st = pool.get_job(ip, jid)
                    if str(st.get("state", "")).upper() not in (
                            "COMPLETED", "FAILED", "CANCELLED", "TIMED_OUT"):
                        pool.cancel_job(ip, jid)
            except Exception:
                pass
        timings["cleanup_sec"] = round(time.time() - t0, 4)
        timings["flow_execution_sec"] = round(time.time() - flow_started_at, 4)
        log_line(
            "TIMING %s %s->%s:%s backend=agent listener=%.3fs ready=%.3fs client=%.3fs "
            "wait=%.3fs cleanup=%.3fs total=%.3fs" % (
                proto.upper(), src["ip"], dst["ip"], port,
                timings["listener_startup_sec"] or 0.0,
                timings["listener_ready_sec"] or 0.0,
                timings["client_startup_sec"] or 0.0,
                timings["process_completion_sec"] or 0.0,
                timings["cleanup_sec"] or 0.0,
                timings["flow_execution_sec"] or 0.0))
        result.pop("_failed_counted", None)
    return result


def _flow_once_persistent(src, dst, python_bins, iperf_ok, proto, port, duration, payload_mode, payload_min, payload_max, traffic, sport, cycle_number, keepalive_interval):
    """
    Run one flow cycle with connection persistence.
    For keep-alive mode: minimizes connection dropout by immediately reconnecting.
    """
    if _EXECUTION_BACKEND == "agent":
        return _flow_once_agent(
            src, dst, proto, port, duration, payload_mode, payload_min, payload_max, sport,
            cycle_number=cycle_number)

    # In persistent mode, we run _flow_once but with minimal gap before next cycle
    # The keepalive_interval sleep happens OUTSIDE this function in the worker loop
    # This ensures connections are re-established quickly after sleep completes
    
    use_iperf = traffic == "iperf3" or (traffic == "auto" and iperf_ok[src["ip"]] and iperf_ok[dst["ip"]])
    if traffic == "iperf3" and not use_iperf:
        raise RuntimeError("iperf3 is missing on %s or %s" % (src["ip"], dst["ip"]))
    
    tool = "iperf3" if use_iperf else "python"
    if use_iperf and proto == "udp":
        size = "1 Mbit/s iperf3"
    elif use_iperf:
        size = "iperf3 default block"
    else:
        size = payload_label(payload_mode, payload_min, payload_max)
    
    ready_timeout = max(duration, 0) + 20
    server_pid = None
    client_pid = None
    logged = False
    
    result = {
        "src": src["ip"],
        "dst": dst["ip"],
        "proto": proto.upper(),
        "tool": tool,
        "port": port,
        "src_port": None,
        "payload": size if tool == "python" else ("1 Mbit/s" if proto == "udp" else "iperf3 default"),
        "duration": duration,
        "client_log": "",
        "server_log": "",
        "finished": False,
        "error": "",
        "cycle_number": cycle_number,
        "keepalive_mode": True
    }
    
    timings = {
        "listener_startup_sec": None,
        "listener_ready_sec": None,
        "client_startup_sec": None,
        "process_completion_sec": None,
        "cleanup_sec": None,
        "flow_execution_sec": None,
    }
    result["timings"] = timings
    flow_started = time.time()
    try:
        t0 = time.time()
        server_pid, server_log, listener_ready_sec = start_server(
            dst["client"], python_bins[dst["ip"]], use_iperf, proto, port, ready_timeout)
        timings["listener_startup_sec"] = round(time.time() - t0, 4)
        timings["listener_ready_sec"] = round(listener_ready_sec, 4)

        t0 = time.time()
        client_pid, client_log = start_client(
            src["client"], python_bins[src["ip"]], use_iperf, proto, dst["ip"], port, duration,
            payload_mode, payload_min, payload_max, sport)
        timings["client_startup_sec"] = round(time.time() - t0, 4)

        result["src_port"] = read_source_port(src["client"], client_log)
        src_port_text = result["src_port"] if result["src_port"] else "?"
        
        # Log with cycle indicator for keep-alive mode
        log_line("%s %s:%s -> %s:%s  %s  duration=%ss  cycle=%d" % (
            proto.upper(), src["ip"], src_port_text, dst["ip"], port, size, duration, cycle_number))
        logged = True
        
        t0 = time.time()
        result["finished"] = wait_pid(src["client"], client_pid, max(duration, 0) + 25)
        timings["process_completion_sec"] = round(time.time() - t0, 4)

        t0 = time.time()
        result["client_log"] = read_remote_file(src["client"], client_log).strip()
        result["server_log"] = read_remote_file(dst["client"], server_log).strip()
        
        # Extract bytes sent/received for telemetry
        if result["client_log"]:
            bytes_match = re.search(r'bytes_sent (\d+)', result["client_log"])
            if bytes_match:
                result["bytes_sent"] = int(bytes_match.group(1))
        if result["server_log"]:
            bytes_match = re.search(r'bytes_received (\d+)', result["server_log"])
            if bytes_match:
                result["bytes_received"] = int(bytes_match.group(1))
        stop_pid(dst["client"], server_pid)
        stop_pid(src["client"], client_pid)
        server_pid = None
        client_pid = None
        timings["cleanup_sec"] = round(time.time() - t0, 4)
                
    except Exception as exc:
        result["error"] = str(exc)
        if not logged:
            log_line("%s %s:? -> %s:%s  %s  duration=%ss  cycle=%d  error=%s" % (
                proto.upper(), src["ip"], dst["ip"], port, size, duration, cycle_number, exc))
    finally:
        t0 = time.time()
        stop_pid(dst["client"], server_pid)
        stop_pid(src["client"], client_pid)
        if timings.get("cleanup_sec") is None:
            timings["cleanup_sec"] = round(time.time() - t0, 4)
        else:
            timings["cleanup_sec"] = round(timings["cleanup_sec"] + (time.time() - t0), 4)
        timings["flow_execution_sec"] = round(time.time() - flow_started, 4)
    
    return result


def print_summary(results):
    print("")
    print("Flow summary")
    for item in results:
        print("- %s %s:%s -> %s:%s  tool=%s payload=%s duration=%ss finished=%s" % (
            item["proto"], item["src"], item["src_port"] if item["src_port"] else "?",
            item["dst"], item["port"], item["tool"],
            item["payload"], item["duration"], item["finished"]))
        if item["error"]:
            print("  error: %s" % item["error"])
        if item["client_log"]:
            tail = item["client_log"].splitlines()[-2:]
            print("  sent: %s" % " | ".join(tail))
        if item["server_log"]:
            tail = item["server_log"].splitlines()[-2:]
            print("  received: %s" % " | ".join(tail))


def parse_port_list(raw):
    """Return ports from commas, spaces, or start-end ranges. Empty or 0 means none."""
    text = "" if raw is None else str(raw).strip()
    if text in ("", "0"):
        return []
    ports = []
    seen = set()
    limit = 1024
    for token in text.replace(",", " ").split():
        if "-" in token:
            ends = token.split("-")
            if len(ends) != 2:
                sys.exit("Port range %r is invalid" % token)
            try:
                start = int(ends[0])
                end = int(ends[1])
            except ValueError:
                sys.exit("Port range %r is invalid" % token)
            if not 1 <= start <= end <= 65535:
                sys.exit("Port range %s must stay inside 1-65535" % token)
            width = end - start + 1
            if len(ports) + width > limit:
                sys.exit("Port list is larger than %s ports" % limit)
            for port in range(start, end + 1):
                if port not in seen:
                    seen.add(port)
                    ports.append(port)
            continue
        try:
            port = int(token)
        except ValueError:
            sys.exit("Port %r is not an integer" % token)
        if not 1 <= port <= 65535:
            sys.exit("Port %s is outside 1-65535" % port)
        if len(ports) >= limit:
            sys.exit("Port list is larger than %s ports" % limit)
        if port not in seen:
            seen.add(port)
            ports.append(port)
    return ports


def ports_for_proto(proto, shared_ports, tcp_ports, udp_ports):
    """Destination ports for one protocol. A specific list wins over --ports."""
    if tcp_ports or udp_ports:
        chosen = list(tcp_ports or []) if proto == "tcp" else list(udp_ports or [])
        if chosen:
            return chosen
    return list(shared_ports)


def ssh_unsafe_traffic_ports(ports_by_proto):
    """
    Return sorted control-plane ports present in the traffic port plan.

    SSH backend must not listen/fuser-kill these (especially TCP/22).
    """
    bad = set()
    for _proto, ports in (ports_by_proto or {}).items():
        for port in ports or []:
            if int(port) in SSH_CONTROL_PLANE_PORTS:
                bad.add(int(port))
    return sorted(bad)


def build_directions(sessions, pattern, n):
    """VM pairs for one pass. mesh is every unique pair in both directions."""
    if len(sessions) < 2:
        sys.exit("Need at least two VM IPs via --vm-ips or --ip-file")
    if pattern == "mesh":
        directions = []
        for index, src in enumerate(sessions):
            for dst in sessions[index + 1:]:
                directions.append((src, dst))
                directions.append((dst, src))
        return directions
    n = max(1, min(n, len(sessions) - 1))
    if pattern == "1:1":
        return [(sessions[i * 2], sessions[i * 2 + 1]) for i in range(len(sessions) // 2)]
    if pattern == "1:n":
        return [(sessions[0], dst) for dst in sessions[1:1 + n]]
    if pattern == "n:1":
        return [(src, sessions[0]) for src in sessions[1:1 + n]]
    if pattern == "1:all":
        return [(sessions[0], dst) for dst in sessions[1:]]
    if pattern == "all:1":
        return [(src, sessions[0]) for src in sessions[1:]]
    if pattern == "nn":
        directions = []
        for src in sessions:
            for dst in sessions:
                directions.append((src, dst))
        return directions
    sys.exit("Unknown pattern %r" % pattern)


def _request_teardown(signum, _frame):
    log_line("Received signal %s, stopping after the current batch" % signum)
    _TEARDOWN_REQUESTED.set()


def main():
    parser = argparse.ArgumentParser(description="Generate real TCP and UDP flows between VMs")
    parser.add_argument("--vm-ips", action="append", default=[],
                        help="Comma-separated VM IPs. Repeat or combine. Default: --ip-file")
    parser.add_argument("--ip-file", default=os.path.join(os.path.dirname(os.path.abspath(__file__)), "ips_on_host.txt"),
                        help="Whitespace-separated VM IPs used when --vm-ips is omitted")
    parser.add_argument("--ssh-user", default="root", help="SSH user on every test VM")
    parser.add_argument("--ssh-password", default="nutanix/4u",
                        help="SSH password for the VMs. Defaults to $VM_SSH_PASSWORD")
    parser.add_argument("--ssh-key", default=None, help="Private key for the VMs")
    parser.add_argument("--pattern", choices=("mesh", "1:1", "1:n", "n:1", "1:all", "all:1", "nn"), default="mesh",
                        help="Which VM pairs talk. mesh is every pair in both directions. "
                             "1:all and all:1 use the first IP as the hub.")
    parser.add_argument("--n", type=int, default=10, help="How many peers for 1:n and n:1. Default: 10")
    parser.add_argument("--ports", default="80,443,53,123,5201",
                        help="Destination ports as commas or a start-end range. Default: 80,443,53,123,5201. "
                             "Do not use 22 with --execution-backend ssh (kills sshd via fuser).")
    parser.add_argument("--tcp-ports", default="",
                        help="TCP destination ports. Overrides --ports for TCP. "
                             "Port 22 is refused for SSH backend.")
    parser.add_argument("--udp-ports", default="", help="UDP destination ports. Overrides --ports for UDP.")
    parser.add_argument("--sports", default="",
                        help="Source ports as commas or a start-end range. Empty lets the VM pick a port.")
    parser.add_argument("--proto", choices=("tcp", "udp", "both"), default="both",
                        help="Transport to generate. Default: both")
    parser.add_argument("--payload-mode", choices=("random", "fixed"), default=PAYLOAD_MODE,
                        help="random picks a new size on every write. fixed repeats --payload. "
                             "Default: %s" % PAYLOAD_MODE)
    parser.add_argument("--payload", type=int, default=PAYLOAD_FIXED,
                        help="Bytes per socket write when --payload-mode is fixed "
                             "(on-wire between VMs, not guest disk). Max 1048576. Default: %s" % PAYLOAD_FIXED)
    parser.add_argument("--payload-min", type=int, default=PAYLOAD_RANDOM_MIN,
                        help="Smallest random socket write in bytes. Max 1048576. Default: %s" % PAYLOAD_RANDOM_MIN)
    parser.add_argument("--payload-max", type=int, default=PAYLOAD_RANDOM_MAX,
                        help="Largest random socket write in bytes. Max 1048576. Default: %s" % PAYLOAD_RANDOM_MAX)
    parser.add_argument("--duration", type=int, default=1,
                        help="Seconds of traffic per flow (0 = one write then close)")
    parser.add_argument("--timeout", type=int, default=20, help="SSH connection timeout in seconds")
    parser.add_argument("--ssh-max-connections-per-vm", type=int, default=SSH_MAX_CONNECTIONS_PER_VM,
                        help="Max pooled SSH TCP connections per VM. Default: %s" % SSH_MAX_CONNECTIONS_PER_VM)
    parser.add_argument("--ssh-max-channels-per-connection", type=int,
                        default=SSH_MAX_CHANNELS_PER_CONNECTION,
                        help="Max concurrent exec channels per SSH connection "
                             "(respect sshd MaxSessions). Default: %s" % SSH_MAX_CHANNELS_PER_CONNECTION)
    parser.add_argument("--ssh-reconnect-attempts", type=int, default=SSH_RECONNECT_ATTEMPTS,
                        help="Reconnect attempts after a dead transport. Default: %s" % SSH_RECONNECT_ATTEMPTS)
    parser.add_argument("--execution-backend", choices=("ssh", "agent"), default="ssh",
                        help="ssh = legacy Paramiko per-VM exec (default). "
                             "agent = persistent guest HTTP traffic agents.")
    parser.add_argument("--agent-token", default=os.environ.get("IPFIX_AGENT_TOKEN", ""),
                        help="Bearer token for guest agents (or $IPFIX_AGENT_TOKEN)")
    parser.add_argument("--agent-port", type=int, default=int(os.environ.get("IPFIX_AGENT_PORT", "8743")),
                        help="Guest agent HTTP port. Default: 8743")
    parser.add_argument("--agent-url-map", default="",
                        help="Optional JSON file mapping VM IP -> agent base URL "
                             "(for lab/port-forward setups)")
    parser.add_argument(
        "--agent-comm",
        choices=("asyncio", "threads"),
        default=os.environ.get("IPFIX_AGENT_COMM", "asyncio"),
        help="Controller↔agent HTTP transport: asyncio (default, measured faster "
             "for hundreds of agents) or threads (legacy keep-alive pool).",
    )
    parser.add_argument("--global-concurrency", type=int, default=None,
                        help="Distributed scheduler global in-flight flow cap "
                             "(default: --thread-count or mode thread count)")
    parser.add_argument("--per-vm-concurrency", type=int, default=SCHEDULER_MAX_FLOWS_PER_VM,
                        help="Max concurrent flows touching one VM. Default: %s" %
                             SCHEDULER_MAX_FLOWS_PER_VM)
    parser.add_argument("--scheduler-admit-timeout", type=float, default=30.0,
                        help="Seconds to wait for capacity/port lease before failing a flow")
    parser.add_argument("--traffic", choices=("auto", "iperf3", "python"), default="auto",
                        help="auto uses iperf3 when both VMs have it, otherwise Python sockets")
    parser.add_argument("--parallel-mode", default=PARALLEL_MODE, choices=tuple(PARALLEL_OPTIONS),
                        help="How flows share VMs. Default: %s. Edit the matching *_PARALLEL "
                             "and *_THREAD_COUNT variables to change each option." % PARALLEL_MODE)
    parser.add_argument("--parallel", action=argparse.BooleanOptionalAction, default=None,
                        help="Override the selected mode's *_PARALLEL flag")
    parser.add_argument("--thread-count", type=int, default=None,
                        help="Override the selected mode's *_THREAD_COUNT")
    parser.add_argument("--keep-alive", action="store_true",
                        help="Repeat the live flows until --duration-limit or a stop signal")
    parser.add_argument("--keepalive-interval", type=int, default=60,
                        help="Seconds to wait between keep-alive passes. Default: 60")
    parser.add_argument("--duration-limit", type=int, default=None,
                        help="Stop keep-alive after this many seconds")
    parser.add_argument("--loop-count", type=int, default=1,
                        help="Recurring mode: total number of full injection cycles (default: 1 = run once)")
    parser.add_argument("--loop-interval", type=int, default=30,
                        help="Recurring mode: seconds to wait between injection cycles (default: 30)")
    parser.add_argument("--rate", type=float, default=0.0,
                        help="Desired flow-start rate in flows/sec (0 = unlimited). "
                             "Paces individual flow starts independently of batch completion.")
    parser.add_argument("--rate-burst", type=float, default=None,
                        help="Token-bucket burst capacity for --rate (default: max(1, rate))")
    args = parser.parse_args()

    if args.parallel_mode not in PARALLEL_OPTIONS:
        sys.exit("Unknown --parallel-mode %r" % args.parallel_mode)
    option = PARALLEL_OPTIONS[args.parallel_mode]
    parallel = option["parallel"] if args.parallel is None else args.parallel
    mode = args.parallel_mode if parallel else "sequential"
    thread_count = option["thread_count"] if args.thread_count is None else args.thread_count
    if not parallel:
        thread_count = 1

    if args.duration < 0 or args.duration > 600:
        sys.exit("--duration must be between 0 and 600 (0 = one write then close)")
    _PAYLOAD_MAX = 1048576  # 1 MiB per write (on-wire between VMs; not guest disk)
    if args.payload_mode == "fixed":
        if not 1 <= args.payload <= _PAYLOAD_MAX:
            sys.exit("--payload must be between 1 and %s" % _PAYLOAD_MAX)
        payload_min = payload_max = args.payload
    else:
        if not 1 <= args.payload_min <= args.payload_max <= _PAYLOAD_MAX:
            sys.exit("--payload-min and --payload-max must satisfy 1 <= min <= max <= %s" % _PAYLOAD_MAX)
        payload_min = args.payload_min
        payload_max = args.payload_max
    size_label = payload_label(args.payload_mode, payload_min, payload_max)
    if thread_count < 1:
        sys.exit("--thread-count must be at least 1")
    if args.parallel_mode == "first_to_all":
        pattern = "1:all"
    elif args.parallel_mode == "all_to_first":
        pattern = "all:1"
    else:
        pattern = args.pattern
    shared_ports = parse_port_list(args.ports)
    tcp_ports = parse_port_list(args.tcp_ports)
    udp_ports = parse_port_list(args.udp_ports)
    sports = parse_port_list(args.sports)
    protos = ["tcp", "udp"] if args.proto == "both" else [args.proto]
    ports_by_proto = {}
    for proto in protos:
        chosen = ports_for_proto(proto, shared_ports, tcp_ports, udp_ports)
        if not chosen:
            sys.exit("No destination ports for %s. Set --ports or --%s-ports." % (proto, proto))
        ports_by_proto[proto] = chosen
    # SSH control plane uses TCP/22; traffic listeners call fuser -k on the
    # dest port and would kill sshd if 22 is included.
    if args.execution_backend == "ssh":
        unsafe = ssh_unsafe_traffic_ports(ports_by_proto)
        if unsafe:
            sys.exit(
                "Refusing SSH-backend traffic on control-plane port(s) %s. "
                "Those ports are used for Paramiko SSH; listening/fuser-kill "
                "there bricks guest management mid-run. "
                "Remove them from --ports/--tcp-ports (use e.g. 80,443,5201)."
                % (",".join(str(p) for p in unsafe)))
    if args.keep_alive and args.keepalive_interval < 0:
        sys.exit("--keepalive-interval must be 0 or greater")
    if args.duration_limit is not None and args.duration_limit < 1:
        sys.exit("--duration-limit must be at least 1")
    if args.execution_backend == "ssh" and not args.ssh_password and not args.ssh_key:
        sys.exit("Pass --ssh-password or --ssh-key (or set $VM_SSH_PASSWORD)")
    if args.execution_backend == "agent" and not args.agent_token:
        sys.exit("Pass --agent-token (or set $IPFIX_AGENT_TOKEN) for --execution-backend agent")
    if args.ssh_max_connections_per_vm < 1:
        sys.exit("--ssh-max-connections-per-vm must be at least 1")
    if args.ssh_max_channels_per_connection < 1:
        sys.exit("--ssh-max-channels-per-connection must be at least 1")
    if args.ssh_reconnect_attempts < 0:
        sys.exit("--ssh-reconnect-attempts must be 0 or greater")
    if args.agent_port < 1 or args.agent_port > 65535:
        sys.exit("--agent-port must be between 1 and 65535")

    if args.per_vm_concurrency < 1:
        sys.exit("--per-vm-concurrency must be at least 1")
    if args.scheduler_admit_timeout < 0:
        sys.exit("--scheduler-admit-timeout must be 0 or greater")
    if args.rate < 0:
        sys.exit("--rate must be 0 or greater")
    if args.rate_burst is not None and args.rate_burst < 1:
        sys.exit("--rate-burst must be at least 1")

    global _SSH_MANAGER, _EXECUTION_BACKEND, _AGENT_POOL, _BACKEND_METRICS, _DIST_SCHEDULER
    _EXECUTION_BACKEND = args.execution_backend
    _BACKEND_METRICS = BackendMetrics(backend=args.execution_backend)

    global_conc = args.global_concurrency if args.global_concurrency is not None else thread_count
    if global_conc < 1:
        sys.exit("--global-concurrency must be at least 1")
    dist_scheduler = DistributedScheduler(
        global_concurrency=global_conc,
        default_per_vm_concurrency=args.per_vm_concurrency,
        admit_timeout_sec=args.scheduler_admit_timeout,
    )
    _DIST_SCHEDULER = dist_scheduler

    url_map = {}
    if args.agent_url_map:
        with open(args.agent_url_map, "r", encoding="utf-8") as fh:
            loaded = json.load(fh)
        if not isinstance(loaded, dict):
            sys.exit("--agent-url-map must be a JSON object of ip -> url")
        url_map = {str(k): str(v) for k, v in loaded.items()}

    agent_pool = None
    if args.execution_backend == "agent":
        agent_pool = create_agent_pool(
            comm=args.agent_comm,
            token=args.agent_token,
            default_port=args.agent_port,
            timeout=float(args.timeout),
            url_map=url_map,
            metrics=_BACKEND_METRICS,
        )
        _AGENT_POOL = agent_pool
        log_line("agent communication mode=%s" % args.agent_comm)
        if args.traffic == "iperf3":
            log_line("NOTE: agent backend uses Python socket workers; --traffic iperf3 is ignored")

    ssh_manager = None
    if args.execution_backend == "ssh":
        ssh_manager = SSHConnectionManager(
            username=args.ssh_user,
            password=args.ssh_password,
            key_file=args.ssh_key,
            connect_timeout=args.timeout,
            max_connections_per_vm=args.ssh_max_connections_per_vm,
            max_channels_per_connection=args.ssh_max_channels_per_connection,
            reconnect_attempts=args.ssh_reconnect_attempts,
            health_check_interval_sec=SSH_HEALTH_CHECK_INTERVAL_SEC,
        )
        _SSH_MANAGER = ssh_manager

    vm_ips = parse_vm_ips(args.vm_ips, args.ip_file if not args.vm_ips else None)
    sessions = [{"ip": ip, "client": None} for ip in vm_ips]
    dist_scheduler.register_agents(vm_ips, max_inflight=args.per_vm_concurrency)
    python_bins = {}
    iperf_ok = {}
    skipped_vm_reasons = {}

    def close_session(session):
        """Drop the session handle. Pooled TCP connections stay until close_all."""
        client = session.get("client")
        if client is None:
            return
        if client is True or isinstance(client, ManagedSSHHandle):
            # agent mode uses client=True as a readiness marker
            session["client"] = None
            return
        try:
            client.close()
        finally:
            CLIENT_LOCKS.pop(client, None)
            session["client"] = None

    def connect_session(session):
        """Connect/health-check one VM for the selected execution backend."""
        if session["ip"] in skipped_vm_reasons:
            return
        if args.execution_backend == "agent":
            log_line("Checking agent on VM %s" % session["ip"])
            try:
                ok = agent_pool.health_check(session["ip"])
            except Exception as exc:
                skipped_vm_reasons[session["ip"]] = "agent health failed (%s)" % exc
                log_line("Skipping VM %s: agent health failed (%s)" % (session["ip"], exc))
                return
            if not ok:
                skipped_vm_reasons[session["ip"]] = "agent unhealthy"
                log_line("Skipping VM %s: agent unhealthy" % session["ip"])
                return
            session["client"] = True  # ready marker (no SSH client)
            python_bins[session["ip"]] = "agent"
            iperf_ok[session["ip"]] = False
            log_line("VM %s agent=ready url=%s" % (
                session["ip"], agent_pool.base_url_for(session["ip"])))
            return

        log_line("Connecting to VM %s" % session["ip"])
        try:
            client = ssh_manager.get_handle(session["ip"])
            # Force an authenticated TCP connection up-front (and cache it).
            ssh_manager.ensure_connected(session["ip"])
        except paramiko.AuthenticationException as exc:
            skipped_vm_reasons[session["ip"]] = f"authentication failed ({exc})"
            log_line("Skipping VM %s: authentication failed (%s)" % (session["ip"], exc))
            ssh_manager.close_host(session["ip"])
            return
        except (TimeoutError, Exception) as exc:
            root = exc
            while getattr(root, "__cause__", None) is not None:
                root = root.__cause__
            if isinstance(root, paramiko.AuthenticationException) or (
                    "Authentication" in type(root).__name__):
                skipped_vm_reasons[session["ip"]] = f"authentication failed ({root})"
                log_line("Skipping VM %s: authentication failed (%s)" % (session["ip"], root))
            else:
                skipped_vm_reasons[session["ip"]] = f"connection failed ({exc})"
                log_line("Skipping VM %s: connection failed (%s)" % (session["ip"], exc))
            ssh_manager.close_host(session["ip"])
            return
        session["client"] = client
        try:
            if session["ip"] not in python_bins:
                python_bin = remote_python(client)
                iperf = has_iperf3(client)
                if python_bin is None and not iperf:
                    # Skip — do not abort the whole rate-controlled run.
                    skipped_vm_reasons[session["ip"]] = "neither python nor iperf3"
                    log_line("Skipping VM %s: neither python nor iperf3" % session["ip"])
                    close_session(session)
                    ssh_manager.close_host(session["ip"])
                    return
                python_bins[session["ip"]] = python_bin
                iperf_ok[session["ip"]] = iperf
                log_line("VM %s python=%s iperf3=%s" % (session["ip"], python_bin, iperf))

                # Clean up any orphaned server processes from previous aborted runs
                log_line("Cleaning up orphaned processes on VM %s" % session["ip"])
                run(client, "pkill -9 -f 'ipfix_live_workers/server.py' 2>/dev/null || true", timeout=10)
                run(client, "pkill -9 -f 'ipfix_live_workers/client.py' 2>/dev/null || true", timeout=10)
                run(client, "pkill -9 -f 'python.*PYTHON_SERVER' 2>/dev/null || true", timeout=10)
                run(client, "pkill -9 -f 'iperf3 -s' 2>/dev/null || true", timeout=10)
                run(client, "pkill -9 -f 'python.*PYTHON_CLIENT' 2>/dev/null || true", timeout=10)
                # Deploy worker scripts once while the VM is quiet (before rate storm).
                if python_bin:
                    try:
                        ensure_remote_workers(client)
                    except Exception as deploy_exc:
                        log_line("WARN VM %s worker deploy deferred: %s" % (
                            session["ip"], deploy_exc))
        except Exception as exc:
            close_session(session)
            ssh_manager.close_host(session["ip"])
            skipped_vm_reasons[session["ip"]] = "tool probe failed (%s)" % exc
            log_line("Skipping VM %s: tool probe failed (%s)" % (session["ip"], exc))
            return

    def use_sessions(needed):
        """Keep SSH open for all VMs used in the entire job."""
        needed = [item for item in needed if item["ip"] not in skipped_vm_reasons]
        # Don't close any connections - keep them alive for reuse
        missing = [item for item in needed if item["client"] is None]
        if not missing:
            return
        log_line("Connecting to %s VM%s in this batch" % (len(missing), "" if len(missing) == 1 else "s"))
        # Cap connect fan-out so tool probes are less likely to time out under load.
        workers = min(64, max(1, len(missing)))
        with ThreadPoolExecutor(max_workers=workers) as pool:
            futures = [pool.submit(connect_session, item) for item in missing]
            for future in as_completed(futures):
                try:
                    future.result()
                except Exception as exc:
                    log_line("VM connect worker failed (continuing): %s" % exc)

    try:
        directions = build_directions(sessions, pattern, args.n)
        jobs = []
        for src_item, dst_item in directions:
            for proto in protos:
                for port in ports_by_proto[proto]:
                    if sports:
                        # Multiple explicit source ports: one job per sport → distinct 5-tuples
                        for sport in sports:
                            jobs.append((src_item, dst_item, proto, port, sport))
                    else:
                        # Auto source port (OS assigns): one job per (pair, dport, proto)
                        jobs.append((src_item, dst_item, proto, port, 0))
        port_text = ",".join(
            "%s:%s" % (proto, ",".join(str(port) for port in ports_by_proto[proto]))
            for proto in protos)
        print("Plan: %s flows, pattern=%s, protocols=%s, dest ports=%s, payload=%s, duration=%ss each" % (
            len(jobs), pattern, ",".join(proto.upper() for proto in protos),
            port_text, size_label, args.duration))
        if args.duration <= 0:
            print("Duration=0: each flow does one write then closes. Payload=%s." % size_label)
        else:
            print("UDP python sends one datagram every 10ms. TCP python writes until the duration ends. Each write is %s." % (
                size_label))

        # Probe agent health before packing so unavailable VMs are not scheduled.
        if args.execution_backend == "agent":
            total, healthy = dist_scheduler.sync_from_agent_pool(
                agent_pool, [s["ip"] for s in sessions])
            log_line("Pre-schedule agent availability: %s/%s healthy" % (healthy, total))
            for ip in list(dist_scheduler._agents.keys()):
                agent = dist_scheduler._agents[ip]
                if not agent.available:
                    skipped_vm_reasons.setdefault(ip, agent.last_error or "agent unhealthy")

        waves = []
        for wave in build_waves(mode, jobs, thread_count,
                                max_flows_per_vm=args.per_vm_concurrency):
            if len(wave) > thread_count:
                waves.extend(_chunk(wave, thread_count))
            else:
                waves.append(wave)
        print("Mode=%s parallel=%s thread_count=%s batches=%s" % (
            mode, parallel, thread_count, len(waves)))
        print(PARALLEL_OPTIONS[mode]["detail"])
        if _LAST_SCHEDULER_METRICS is not None:
            snap = _LAST_SCHEDULER_METRICS.snapshot()
            size_hist = {}
            for size in snap["actual_batch_sizes"]:
                size_hist[size] = size_hist.get(size, 0) + 1
            log_line(
                "Scheduler metrics: requested_batch_size=%s batches=%s "
                "avg_batch_size=%s min=%s max=%s deferred=%s port_conflict_deferrals=%s "
                "vm_capacity_deferrals=%s scheduler_sec=%s batch_size_hist=%s" % (
                    snap["requested_batch_size"],
                    snap["batch_count"],
                    snap["avg_batch_size"],
                    snap["min_batch_size"],
                    snap["max_batch_size"],
                    snap["deferred_flows"],
                    snap["port_conflict_deferrals"],
                    snap["vm_capacity_deferrals"],
                    snap["scheduler_execution_sec"],
                    size_hist,
                ))
            # Per-batch unique src/dst counts (compact summary).
            if snap["unique_sources_per_batch"]:
                avg_src = sum(snap["unique_sources_per_batch"]) / float(
                    len(snap["unique_sources_per_batch"]))
                avg_dst = sum(snap["unique_destinations_per_batch"]) / float(
                    len(snap["unique_destinations_per_batch"]))
                log_line(
                    "Scheduler VM mix: avg_unique_sources=%.2f avg_unique_destinations=%.2f" % (
                        avg_src, avg_dst))
        
        # Precompute all VMs used across all batches (for keep-alive mode)
        all_used_ips = set()
        if args.keep_alive:
            for wave in waves:
                for job in wave:
                    all_used_ips.add(job[0]["ip"])
                    all_used_ips.add(job[1]["ip"])
            all_used_ips.discard(None)
            log_line("Will use %s unique VM%s total across all batches - keeping connections alive" % 
                     (len(all_used_ips), "" if len(all_used_ips) == 1 else "s"))
        
        if args.execution_backend == "agent":
            print("Agent backend: HTTP jobs to guest agents (SSH traffic path disabled).")
            for ip, reason in list(skipped_vm_reasons.items()):
                dist_scheduler.set_available(ip, False, error=reason)
        else:
            print("SSH opens only for the VMs in the current batch.")
            for s in sessions:
                if s["ip"] not in skipped_vm_reasons:
                    dist_scheduler.set_available(s["ip"], True)

        def run_job(job, rate_ctrl=None):
            src_item, dst_item, proto, port, sport = job
            # Re-check agent health if previously marked unavailable mid-run.
            if args.execution_backend == "agent":
                for item in (src_item, dst_item):
                    if item["ip"] in skipped_vm_reasons:
                        if rate_ctrl is not None:
                            rate_ctrl.record_failure()
                        return {
                            "src": src_item["ip"], "dst": dst_item["ip"],
                            "proto": proto.upper(), "tool": "python", "port": port,
                            "src_port": None, "payload": "", "duration": args.duration,
                            "client_log": "", "server_log": "", "finished": False,
                            "error": "vm skipped: %s" % skipped_vm_reasons.get(item["ip"], ""),
                            "execution_backend": "agent",
                        }
                    if agent_pool.is_unavailable(item["ip"]):
                        if agent_pool.health_check(item["ip"]):
                            skipped_vm_reasons.pop(item["ip"], None)
                            dist_scheduler.set_available(item["ip"], True)
                        else:
                            skipped_vm_reasons[item["ip"]] = "agent unavailable"
                            dist_scheduler.set_available(item["ip"], False, "unavailable")
                            if rate_ctrl is not None:
                                rate_ctrl.record_backpressure("agent unavailable")
                                rate_ctrl.record_failure()
                            return {
                                "src": src_item["ip"], "dst": dst_item["ip"],
                                "proto": proto.upper(), "tool": "python", "port": port,
                                "src_port": None, "payload": "", "duration": args.duration,
                                "client_log": "", "server_log": "", "finished": False,
                                "error": "agent unavailable for %s" % item["ip"],
                                "execution_backend": "agent",
                            }
            # Capacity / dest-port lease (narrow) — not a broad VM lock for the whole wave.
            try:
                with FlowLease(dist_scheduler, job, timeout_sec=args.scheduler_admit_timeout) as lease:
                    if rate_ctrl is not None:
                        rate_ctrl.record_accepted()
                    result = flow_once(
                        src_item, dst_item, python_bins, iperf_ok, proto, port,
                        args.duration, args.payload_mode, payload_min, payload_max,
                        args.traffic, sport)
                    # Actual start: agent lifecycle or SSH evidence of traffic start.
                    life = result.get("lifecycle") or {}
                    started = bool(life.get("flow_started")) or (
                        result.get("src_port") is not None) or (
                        bool(result.get("finished")) and not result.get("error"))
                    if started:
                        lease.mark_started()
                        if rate_ctrl is not None:
                            rate_ctrl.record_actual_start()
                    ok = bool(result.get("finished")) and not result.get("error")
                    lease.mark_finished(ok)
                    if rate_ctrl is not None:
                        if ok:
                            rate_ctrl.record_completion()
                        else:
                            rate_ctrl.record_failure()
                    return result
            except RuntimeError as exc:
                if rate_ctrl is not None:
                    rate_ctrl.record_backpressure(str(exc))
                    rate_ctrl.record_failure()
                return {
                    "src": src_item["ip"], "dst": dst_item["ip"],
                    "proto": proto.upper(), "tool": "python", "port": port,
                    "src_port": None, "payload": "", "duration": args.duration,
                    "client_log": "", "server_log": "", "finished": False,
                    "error": str(exc),
                    "execution_backend": args.execution_backend,
                }

        results = []
        batch_total = len(waves)

        def usable_jobs(wave):
            return [job for job in wave
                    if job[0]["ip"] not in skipped_vm_reasons and job[1]["ip"] not in skipped_vm_reasons]

        def sessions_for(wave):
            needed = []
            seen = set()
            for job in wave:
                for session in (job[0], job[1]):
                    if session["ip"] in seen or session["ip"] in skipped_vm_reasons:
                        continue
                    seen.add(session["ip"])
                    needed.append(session)
            return needed

        def execute_keep_alive_mode():
            """
            Keep-alive mode: Each flow maintained by independent persistent worker.
            Workers run in autonomous loops: send traffic → wait → repeat.
            """
            # Keep-alive mode: background worker threads with ThreadPoolExecutor
            signal.signal(signal.SIGUSR1, _request_teardown)
            signal.signal(signal.SIGTERM, _request_teardown)
            log_line("Keep-alive mode: autonomous background workers with continuous refresh")
            log_line("Flow duration=%ss, Refresh interval=%ss. Send SIGUSR1 or SIGTERM to stop." % 
                     (args.duration, args.keepalive_interval))
            if args.duration_limit:
                log_line("Duration limit: %ss" % args.duration_limit)

            # Connect to all required VMs upfront for keep-alive mode
            all_sessions_needed = [s for s in sessions if s["ip"] in all_used_ips and s["ip"] not in skipped_vm_reasons]
            if all_sessions_needed:
                log_line("Opening SSH connections to all %s VM%s" % 
                         (len(all_sessions_needed), "" if len(all_sessions_needed) == 1 else "s"))
                use_sessions(all_sessions_needed)

            # Flatten all jobs into a single list for persistent workers
            all_jobs = []
            for wave in waves:
                all_jobs.extend(usable_jobs(wave))
            
            num_workers = len(all_jobs)
            log_line("Starting %s concurrent flow%s with %s max active at once" % (
                num_workers, "" if num_workers == 1 else "s", thread_count))
            
            started = time.time()
            worker_results = {}
            worker_results_lock = threading.Lock()
            
            # Live telemetry counters for UI status tracking
            telemetry_lock = threading.Lock()
            telemetry = {
                "total_flows": num_workers,
                "active_flows": 0,           # Currently transmitting
                "completed_cycles": 0,        # Total refresh cycles completed
                "successful_cycles": 0,       # Cycles without errors
                "failed_cycles": 0,           # Cycles with errors
                "total_bytes_sent": 0,        # Cumulative traffic sent
                "total_bytes_received": 0,    # Cumulative traffic received
                "last_update": time.time()
            }
            
            def update_telemetry(**kwargs):
                """Thread-safe telemetry update"""
                with telemetry_lock:
                    for key, value in kwargs.items():
                        if key.startswith("increment_"):
                            actual_key = key.replace("increment_", "")
                            telemetry[actual_key] = telemetry.get(actual_key, 0) + value
                        else:
                            telemetry[key] = value
                    telemetry["last_update"] = time.time()
            
            def report_telemetry():
                """Log current telemetry for UI consumption"""
                with telemetry_lock:
                    elapsed = time.time() - started
                    completion_rate = (telemetry["successful_cycles"] / telemetry["completed_cycles"] * 100) if telemetry["completed_cycles"] > 0 else 0
                    log_line("[TELEMETRY] Active=%d/%d | Completed=%d cycles | Success=%d | Failed=%d | Rate=%.1f%% | Elapsed=%.0fs" % (
                        telemetry["active_flows"], telemetry["total_flows"],
                        telemetry["completed_cycles"], telemetry["successful_cycles"],
                        telemetry["failed_cycles"], completion_rate, elapsed))
            
            # Periodic telemetry reporter thread
            telemetry_stop = threading.Event()
            def telemetry_reporter():
                """Reports telemetry every 30 seconds for UI updates"""
                while not telemetry_stop.is_set() and not _TEARDOWN_REQUESTED.is_set():
                    time.sleep(30)
                    if not telemetry_stop.is_set():
                        report_telemetry()
            
            telemetry_thread = threading.Thread(target=telemetry_reporter, daemon=True)
            telemetry_thread.start()
            
            # Semaphore to limit concurrent ACTIVE flows (not total threads)
            # Workers acquire only during traffic, release during sleep
            active_flow_semaphore = threading.Semaphore(thread_count)
            
            def autonomous_worker(job_id, job):
                """
                Autonomous worker with TRUE persistent connection.
                Maintains a single connection for the lifetime of the worker.
                Streams traffic for --duration, pauses for --keepalive-interval, repeats.
                """
                src_item, dst_item, proto, port, sport = job
                refresh_count = 0
                worker_start = time.time()
                last_result = None
                connection_established = False
                
                # Continuous autonomous loop - maintains persistent connection
                while not _TEARDOWN_REQUESTED.is_set():
                    # Check duration limit
                    if args.duration_limit and (time.time() - started) >= args.duration_limit:
                        break
                    
                    # Acquire semaphore to limit concurrent active flows
                    active_flow_semaphore.acquire()
                    update_telemetry(increment_active_flows=1)
                    
                    try:
                        # Execute traffic flow for configured --duration (e.g., 30s)
                        # In keep-alive mode, connections should persist across cycles
                        refresh_count += 1
                        
                        # Use persistent connection flag to indicate this is a refresh
                        last_result = _flow_once_persistent(
                            src_item, dst_item, python_bins, iperf_ok, proto, port,
                            args.duration, args.payload_mode, payload_min, payload_max, 
                            args.traffic, sport, refresh_count, args.keepalive_interval)
                        
                        connection_established = True
                        
                        # Update telemetry with results
                        if last_result and not last_result.get("error"):
                            update_telemetry(
                                increment_completed_cycles=1,
                                increment_successful_cycles=1,
                                increment_total_bytes_sent=last_result.get("bytes_sent", 0),
                                increment_total_bytes_received=last_result.get("bytes_received", 0)
                            )
                        else:
                            update_telemetry(
                                increment_completed_cycles=1,
                                increment_failed_cycles=1
                            )
                            connection_established = False  # Reset on error
                    except Exception as e:
                        last_result = {
                            "error": str(e),
                            "finished": False,
                            "src_ip": src_item.get("ip"),
                            "dst_ip": dst_item.get("ip"),
                            "proto": proto
                        }
                        update_telemetry(
                            increment_completed_cycles=1,
                            increment_failed_cycles=1
                        )
                        connection_established = False  # Reset on exception
                    finally:
                        # CRITICAL: Release semaphore immediately after traffic completes
                        update_telemetry(increment_active_flows=-1)
                        active_flow_semaphore.release()
                    
                    # Update results (thread-safe, brief lock)
                    with worker_results_lock:
                        worker_results[job_id] = {
                            "result": last_result,
                            "refresh_count": refresh_count,
                            "elapsed": time.time() - worker_start
                        }
                    
                    # Check if we should continue
                    if not args.keep_alive or _TEARDOWN_REQUESTED.is_set():
                        break
                    
                    # Sleep for keepalive-interval WITHOUT holding semaphore
                    # During sleep, the remote processes keep sockets alive
                    for _ in range(args.keepalive_interval):
                        if _TEARDOWN_REQUESTED.is_set():
                            break
                        time.sleep(1)
            
            # Launch all workers as independent daemon threads
            # Each flow gets its own thread, but semaphore limits concurrent active flows
            worker_threads = []
            log_line("Launching %s independent worker thread%s" % (
                num_workers, "" if num_workers == 1 else "s"))
            
            for idx, job in enumerate(all_jobs):
                t = threading.Thread(target=autonomous_worker, args=(idx, job), daemon=True)
                t.start()
                worker_threads.append(t)
            
            log_line("All %s worker threads launched and running autonomously" % len(worker_threads))
            
            # Initial telemetry report
            report_telemetry()
            
            # Wait for all workers to complete or shutdown signal
            for t in worker_threads:
                t.join()
            
            # Stop telemetry reporter
            telemetry_stop.set()
            if telemetry_thread.is_alive():
                telemetry_thread.join(timeout=2)
            
            # Final telemetry report
            log_line("All autonomous workers completed")
            report_telemetry()
            
            # Collect results
            results = []
            for job_id in sorted(worker_results.keys()):
                info = worker_results[job_id]
                if info["result"]:
                    results.append(info["result"])
                if info["refresh_count"] > 1:
                    log_line("Flow %s: %s refresh cycle%s over %.1fs" % (
                        job_id, info["refresh_count"], "" if info["refresh_count"] == 1 else "s",
                        info["elapsed"]))
            
            return results

        def execute_one_shot_mode():
            """
            One-shot mode: wave-oriented execution.

            When --rate > 0, flow starts are paced by FlowStartRateController
            independently of batch completion (smooth start scheduling).
            When --rate is 0, preserve legacy per-batch ThreadPool launch.
            """
            if args.rate > 0:
                return _execute_rate_controlled()
            results = []
            for batch_index, wave in enumerate(waves, 1):
                if _TEARDOWN_REQUESTED.is_set():
                    log_line("Stop requested, leaving remaining batches")
                    break
                pending = usable_jobs(wave)
                if not pending:
                    log_line("Batch %s/%s skipped, every VM in it was removed" % (batch_index, batch_total))
                    continue
                use_sessions(sessions_for(pending))
                pending = usable_jobs(pending)
                if not pending:
                    log_line("Batch %s/%s skipped after authentication failure" % (batch_index, batch_total))
                    use_sessions([])
                    continue
                needed = sessions_for(pending)
                use_sessions(needed)
                slots = min(thread_count, len(pending))
                log_line("Batch %s/%s  mode=%s  thread_count=%s  starting %s flow%s  vms=%s" % (
                    batch_index, batch_total, mode, thread_count, len(pending),
                    "" if len(pending) == 1 else "s", len(needed)))
                if slots <= 1:
                    for job in pending:
                        results.append(run_job(job))
                else:
                    with ThreadPoolExecutor(max_workers=slots) as pool:
                        futures = [pool.submit(run_job, job) for job in pending]
                        for future in as_completed(futures):
                            results.append(future.result())
                log_line("Batch %s/%s done" % (batch_index, batch_total))
            return results

        def _execute_rate_controlled():
            """Pace individual flow starts at --rate; feedback actual starts separately."""
            rate_ctrl = FlowStartRateController(
                target_rate=args.rate,
                burst=args.rate_burst,
            )
            log_line(
                "[RATE] flow-start controller enabled: requested=%.3f/s burst=%s "
                "global_concurrency=%s per_vm=%s" % (
                    args.rate,
                    rate_ctrl.burst,
                    dist_scheduler.global_concurrency,
                    args.per_vm_concurrency,
                ))

            # Flatten waves into a start queue (order preserved); connect VMs lazily.
            work = []
            for wave in waves:
                work.extend(usable_jobs(wave))
            if not work:
                return []

            # Pre-connect all VMs used by the job list so start pacing is not
            # stalled by SSH/agent connect storms mid-rate.
            use_sessions(sessions_for(work))
            work = usable_jobs(work)
            if not work:
                return []

            slots = max(1, min(thread_count, dist_scheduler.global_concurrency, len(work)))
            results = []
            results_lock = threading.Lock()
            in_flight = set()
            in_flight_lock = threading.Lock()

            def _on_done(fut):
                with in_flight_lock:
                    in_flight.discard(fut)
                try:
                    result = fut.result()
                except Exception as exc:
                    result = {
                        "src": "?", "dst": "?", "proto": "?", "tool": "python",
                        "port": 0, "src_port": None, "payload": "",
                        "duration": args.duration, "client_log": "", "server_log": "",
                        "finished": False, "error": str(exc),
                    }
                    rate_ctrl.record_failure()
                with results_lock:
                    results.append(result)

            all_futures = []
            with ThreadPoolExecutor(max_workers=slots) as pool:
                for job in work:
                    if _TEARDOWN_REQUESTED.is_set():
                        log_line("[RATE] Stop requested; not scheduling remaining flows")
                        break
                    # Bound in-flight to global concurrency (backpressure).
                    while True:
                        with in_flight_lock:
                            inflight_n = len(in_flight)
                        if inflight_n < slots:
                            break
                        if _TEARDOWN_REQUESTED.is_set():
                            break
                        rate_ctrl.record_backpressure("global_concurrency")
                        time.sleep(0.005)
                    if _TEARDOWN_REQUESTED.is_set():
                        break

                    # Independent of batch completion: wait for next start token.
                    if not rate_ctrl.acquire_schedule_slot(timeout_sec=max(
                            30.0, args.scheduler_admit_timeout)):
                        rate_ctrl.record_backpressure("schedule_slot_timeout")
                        log_line("[RATE] schedule slot timeout; deferring remaining flows")
                        break

                    fut = pool.submit(run_job, job, rate_ctrl)
                    with in_flight_lock:
                        in_flight.add(fut)
                    all_futures.append(fut)
                    fut.add_done_callback(_on_done)

                for _fut in as_completed(all_futures):
                    pass

            snap = rate_ctrl.snapshot()
            bottleneck = rate_ctrl.detect_bottleneck()
            # Rate-paced runs skip per-batch barriers; emit one synthetic "done"
            # so the UI batch counter can advance for this injection cycle.
            log_line("Batch 1/1 done (rate-paced, %s flows)" % len(results))
            log_line(
                "[RATE] requested=%.3f/s scheduled=%.3f/s accepted=%.3f/s "
                "actual_start=%.3f/s completion=%.3f/s failure=%.3f/s "
                "counts scheduled=%s accepted=%s starts=%s done=%s fail=%s" % (
                    snap["requested_flow_start_rate"],
                    snap["scheduled_flow_start_rate"],
                    snap["accepted_job_rate"],
                    snap["actual_confirmed_flow_start_rate"],
                    snap["completion_rate"],
                    snap["failure_rate"],
                    snap["scheduled_count"],
                    snap["accepted_count"],
                    snap["actual_start_count"],
                    snap["completion_count"],
                    snap["failure_count"],
                ))
            log_line("[RATE] bottleneck=%s (%s)" % (
                bottleneck["bottleneck"], bottleneck["detail"]))
            # Stash for tests / callers
            execute_one_shot_mode.last_rate_snapshot = snap
            execute_one_shot_mode.last_rate_bottleneck = bottleneck
            return results

        # ===================================================================
        # EXECUTION ROUTING: Keep-Alive vs One-Shot Mode
        # ===================================================================
        
        if args.keep_alive:
            # Route to dedicated keep-alive execution path
            results = execute_keep_alive_mode()
        else:
            # Route to original one-shot sequential batch execution
            results = execute_one_shot_mode()

            # ── Recurring mode: re-inject from scratch N times ───────────────
            if args.loop_count > 1:
                signal.signal(signal.SIGUSR1, _request_teardown)
                signal.signal(signal.SIGTERM, _request_teardown)
                log_line("[RECURRING] %d total loops, %ds gap between injections" % (
                    args.loop_count, args.loop_interval))
                for loop_num in range(2, args.loop_count + 1):
                    if _TEARDOWN_REQUESTED.is_set():
                        log_line("[RECURRING] Stop signal received, ending after loop %d" % (loop_num - 1))
                        break
                    log_line("[LOOP %d/%d] Waiting %ds before next injection …" % (
                        loop_num, args.loop_count, args.loop_interval))
                    for _ in range(args.loop_interval):
                        if _TEARDOWN_REQUESTED.is_set():
                            break
                        time.sleep(1)
                    if _TEARDOWN_REQUESTED.is_set():
                        log_line("[RECURRING] Stop signal received during gap, ending")
                        break
                    loop_start = time.time()
                    # Count total flows from waves (each wave contains jobs)
                    total_flows = sum(len(wave) for wave in waves)
                    log_line("[LOOP %d/%d] Starting injection cycle (%d flows)" % (
                        loop_num, args.loop_count, total_flows))
                    loop_results = execute_one_shot_mode()
                    results.extend(loop_results)
                    log_line("[LOOP %d/%d] Done in %.1fs" % (
                        loop_num, args.loop_count, time.time() - loop_start))
                log_line("[RECURRING] All %d loops completed" % args.loop_count)
        
        # ===================================================================
        # POST-EXECUTION: Common cleanup and reporting (both modes)
        # ===================================================================
        
        if skipped_vm_reasons:
            reasons_count = {}
            for ip, reason in skipped_vm_reasons.items():
                reasons_count[reason] = reasons_count.get(reason, 0) + 1
            
            log_line("Removed %s VM%s after connection failures:" % (
                len(skipped_vm_reasons), "" if len(skipped_vm_reasons) == 1 else "s"))
            for reason, count in reasons_count.items():
                log_line("  - %s VM%s due to %s" % (count, "" if count == 1 else "s", reason))
        print_summary(results)
        if ssh_manager is not None:
            try:
                snap = ssh_manager.metrics_snapshot()
                log_line(
                    "SSH pool metrics: new=%s reused=%s failures=%s reconnects=%s "
                    "channels=%s avg_channel_open_sec=%s active=%s" % (
                        snap["new_connections"],
                        snap["reused_connections"],
                        snap["connection_failures"],
                        snap["reconnection_count"],
                        snap["channel_create_count"],
                        snap["avg_channel_create_latency_sec"],
                        snap["active_channels_by_host"],
                    ))
            except Exception as exc:
                log_line("SSH pool metrics unavailable: %s" % exc)
        if _BACKEND_METRICS is not None:
            try:
                if agent_pool is not None:
                    agent_pool.refresh_availability([s["ip"] for s in sessions])
                bsnap = _BACKEND_METRICS.snapshot()
                log_line(
                    "Backend metrics (%s): submitted=%s accepted=%s flows_started=%s "
                    "completed=%s failed=%s submit_lat=%.4fs resp_lat=%.4fs "
                    "start_rate=%.3f/s complete_rate=%.3f/s agents=%s/%s queue_avg=%.2f" % (
                        bsnap["backend"],
                        bsnap["jobs_submitted"],
                        bsnap["jobs_accepted"],
                        bsnap["flows_started"],
                        bsnap["flows_completed"],
                        bsnap["flows_failed"],
                        bsnap["avg_job_submission_latency_sec"],
                        bsnap["avg_agent_response_latency_sec"],
                        bsnap["actual_flow_start_rate_per_sec"],
                        bsnap["completion_rate_per_sec"],
                        bsnap["agent_availability"]["healthy"],
                        bsnap["agent_availability"]["total"],
                        bsnap["queue_depth"]["avg"],
                    ))
            except Exception as exc:
                log_line("Backend metrics unavailable: %s" % exc)
        if dist_scheduler is not None:
            try:
                dsnap = dist_scheduler.snapshot()
                log_line(
                    "Distributed scheduler: scheduled=%s accepted=%s starts=%s "
                    "completions=%s failures=%s deferred=%s port_deferrals=%s "
                    "capacity_deferrals=%s unavailable_deferrals=%s "
                    "queue_peak=%s global_inflight=%s agents=%s/%s" % (
                        dsnap["jobs_scheduled"],
                        dsnap["jobs_accepted"],
                        dsnap["actual_starts"],
                        dsnap["completions"],
                        dsnap["failures"],
                        dsnap["deferred_jobs"],
                        dsnap["port_conflict_deferrals"],
                        dsnap["capacity_deferrals"],
                        dsnap["unavailable_deferrals"],
                        dsnap["queue_depth"]["peak"],
                        dsnap["global_inflight"],
                        dsnap["agents_available"],
                        dsnap["agents_total"],
                    ))
            except Exception as exc:
                log_line("Distributed scheduler metrics unavailable: %s" % exc)
        failures = [item for item in results if item["error"] or not item["finished"]]
        # Per-flow / per-VM failures are reported in metrics and the log, but do
        # not fail the whole job — the UI treats exit 0 as "run finished".
        if failures:
            log_line(
                "Completed with %s/%s flow failure(s); exiting 0 (partial success)."
                % (len(failures), len(results))
            )
        return 0
    finally:
        for session in sessions:
            close_session(session)
        if ssh_manager is not None:
            try:
                ssh_manager.close_all()
            except Exception:
                pass
        if agent_pool is not None:
            try:
                agent_pool.close_all()
            except Exception:
                pass
        _SSH_MANAGER = None
        _AGENT_POOL = None
        _BACKEND_METRICS = None
        _DIST_SCHEDULER = None
        _EXECUTION_BACKEND = "ssh"


if __name__ == "__main__":
    sys.exit(main())
