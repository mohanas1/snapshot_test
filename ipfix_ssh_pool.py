"""
Reusable Paramiko SSH connection pool for IPFIX live traffic.

Design notes:
- Keyed by VM IP (host identity).
- One or more SSHClient connections per VM (max_connections_per_vm).
- Bounded concurrent channels per connection (max_channels_per_connection),
  staying under typical sshd MaxSessions defaults.
- Connection/channel open is locked briefly; callers wait on channel I/O
  without holding the per-VM pool lock for the full flow lifetime.
- Transport failures trigger reconnect with a bounded retry count.
"""

from __future__ import annotations

import threading
import time
from dataclasses import dataclass, field
from typing import Callable, Optional

try:
    import paramiko
except ImportError:  # pragma: no cover
    paramiko = None  # type: ignore


@dataclass
class SSHPoolMetrics:
    new_connections: int = 0
    reused_connections: int = 0
    channel_create_latency_sum: float = 0.0
    channel_create_count: int = 0
    connection_failures: int = 0
    reconnection_count: int = 0
    # host -> current in-flight channels
    active_channels_by_host: dict = field(default_factory=dict)

    def record_channel_latency(self, seconds: float) -> None:
        self.channel_create_latency_sum += float(seconds)
        self.channel_create_count += 1

    @property
    def avg_channel_create_latency(self) -> float:
        if self.channel_create_count <= 0:
            return 0.0
        return self.channel_create_latency_sum / self.channel_create_count

    def snapshot(self) -> dict:
        return {
            "new_connections": self.new_connections,
            "reused_connections": self.reused_connections,
            "channel_create_count": self.channel_create_count,
            "avg_channel_create_latency_sec": round(self.avg_channel_create_latency, 4),
            "connection_failures": self.connection_failures,
            "reconnection_count": self.reconnection_count,
            "active_channels_by_host": dict(self.active_channels_by_host),
            "total_active_channels": sum(self.active_channels_by_host.values()),
        }


class ManagedChannel:
    """Wraps a Paramiko channel and releases the pool slot on completion/close."""

    def __init__(self, channel, release_cb: Callable[[], None]):
        self._channel = channel
        self._release_cb = release_cb
        self._released = False
        self._release_lock = threading.Lock()

    def _release(self) -> None:
        with self._release_lock:
            if self._released:
                return
            self._released = True
        try:
            self._release_cb()
        except Exception:
            pass

    def settimeout(self, timeout) -> None:
        self._channel.settimeout(timeout)

    def exit_status_ready(self) -> bool:
        return self._channel.exit_status_ready()

    def recv_exit_status(self) -> int:
        try:
            return self._channel.recv_exit_status()
        finally:
            self._release()

    def recv(self, n: int) -> bytes:
        return self._channel.recv(n)

    def recv_stderr(self, n: int) -> bytes:
        return self._channel.recv_stderr(n)

    def recv_ready(self) -> bool:
        return self._channel.recv_ready()

    def recv_stderr_ready(self) -> bool:
        return self._channel.recv_stderr_ready()

    def close(self) -> None:
        try:
            self._channel.close()
        finally:
            self._release()


class ManagedSSHHandle:
    """
    Session-facing handle keyed by VM host.

    Stored in session['client'] so existing call sites keep working. It is not
    a raw Paramiko SSHClient; run()/_open_exec_channel detect this type.
    """

    def __init__(self, manager: "SSHConnectionManager", host: str):
        self.manager = manager
        self.host = host

    def __repr__(self) -> str:
        return "ManagedSSHHandle(%s)" % self.host


class _PooledConnection:
    def __init__(self, client, max_channels: int):
        self.client = client
        self.lock = threading.Lock()  # serialize open_session on this transport
        self.channel_sema = threading.BoundedSemaphore(max(1, max_channels))
        self.max_channels = max(1, max_channels)
        self.created_at = time.time()
        self.last_used = time.time()
        self.last_health_ok = time.time()

    def transport_active(self) -> bool:
        try:
            transport = self.client.get_transport()
            return transport is not None and transport.is_active()
        except Exception:
            return False

    def close(self) -> None:
        try:
            self.client.close()
        except Exception:
            pass


class _HostPool:
    def __init__(self, host: str, max_connections: int, max_channels_per_conn: int):
        self.host = host
        self.max_connections = max(1, max_connections)
        self.max_channels_per_conn = max(1, max_channels_per_conn)
        self.lock = threading.Lock()
        self.connections: list = []
        # Cap total in-flight channels for this VM across all connections.
        total = self.max_connections * self.max_channels_per_conn
        self.total_channel_sema = threading.BoundedSemaphore(total)


def _sema_value(sema: threading.Semaphore) -> int:
    """Best-effort readable value for balancing (CPython _value)."""
    return int(getattr(sema, "_value", 0))


class SSHConnectionManager:
    """Thread-safe Paramiko connection pool keyed by VM IP."""

    def __init__(
        self,
        username: str,
        password: Optional[str] = None,
        key_file: Optional[str] = None,
        connect_timeout: float = 10.0,
        max_connections_per_vm: int = 1,
        max_channels_per_connection: int = 4,
        reconnect_attempts: int = 2,
        health_check_interval_sec: float = 30.0,
        connect_factory=None,
    ):
        if paramiko is None and connect_factory is None:
            raise RuntimeError("paramiko is required")
        self.username = username
        self.password = password
        self.key_file = key_file
        self.connect_timeout = float(connect_timeout)
        self.max_connections_per_vm = max(1, int(max_connections_per_vm))
        self.max_channels_per_connection = max(1, int(max_channels_per_connection))
        self.reconnect_attempts = max(0, int(reconnect_attempts))
        self.health_check_interval_sec = float(health_check_interval_sec)
        # Optional injectable factory for unit tests: (host) -> SSHClient-like
        self._connect_factory = connect_factory

        self._hosts = {}
        self._hosts_lock = threading.Lock()
        self.metrics = SSHPoolMetrics()
        self._metrics_lock = threading.Lock()
        self._closed = False

    def get_handle(self, host: str) -> ManagedSSHHandle:
        if self._closed:
            raise RuntimeError("SSHConnectionManager is closed")
        host = str(host)
        with self._hosts_lock:
            if host not in self._hosts:
                self._hosts[host] = _HostPool(
                    host, self.max_connections_per_vm, self.max_channels_per_connection)
                with self._metrics_lock:
                    self.metrics.active_channels_by_host.setdefault(host, 0)
        return ManagedSSHHandle(self, host)

    def _new_client(self, host: str):
        if self._connect_factory is not None:
            try:
                client = self._connect_factory(host)
            except Exception:
                with self._metrics_lock:
                    self.metrics.connection_failures += 1
                raise
            with self._metrics_lock:
                self.metrics.new_connections += 1
            return client

        client = paramiko.SSHClient()
        client.set_missing_host_key_policy(paramiko.AutoAddPolicy())
        kwargs = {
            "hostname": host,
            "username": self.username,
            "timeout": self.connect_timeout,
            "banner_timeout": self.connect_timeout,
            "allow_agent": False,
            "look_for_keys": False,
        }
        if self.key_file:
            kwargs["key_filename"] = self.key_file
            kwargs["look_for_keys"] = True
        if self.password:
            kwargs["password"] = self.password
        try:
            client.connect(**kwargs)
        except Exception:
            try:
                client.close()
            except Exception:
                pass
            with self._metrics_lock:
                self.metrics.connection_failures += 1
            raise
        with self._metrics_lock:
            self.metrics.new_connections += 1
        return client

    def _health_ok(self, pooled: _PooledConnection, force: bool = False) -> bool:
        if not pooled.transport_active():
            return False
        now = time.time()
        if not force and (now - pooled.last_health_ok) < self.health_check_interval_sec:
            return True
        try:
            transport = pooled.client.get_transport()
            if transport is None or not transport.is_active():
                return False
            if hasattr(transport, "send_ignore"):
                try:
                    transport.send_ignore()
                except Exception:
                    return False
            pooled.last_health_ok = now
            return True
        except Exception:
            return False

    def _discard_connection(self, host_pool: _HostPool, pooled: _PooledConnection,
                            count_reconnect: bool = True) -> None:
        with host_pool.lock:
            if pooled in host_pool.connections:
                host_pool.connections.remove(pooled)
        pooled.close()
        if count_reconnect:
            with self._metrics_lock:
                self.metrics.reconnection_count += 1

    def _create_and_append(self, host: str, host_pool: _HostPool) -> _PooledConnection:
        client = self._new_client(host)
        pooled = _PooledConnection(client, host_pool.max_channels_per_conn)
        with host_pool.lock:
            host_pool.connections.append(pooled)
        return pooled

    def _try_reserve_existing(self, host_pool: _HostPool):
        """Non-blocking: return pooled conn with channel slot reserved, or None."""
        with host_pool.lock:
            survivors = []
            chosen = None
            for pooled in host_pool.connections:
                if not self._health_ok(pooled):
                    pooled.close()
                    with self._metrics_lock:
                        self.metrics.reconnection_count += 1
                    continue
                survivors.append(pooled)
                if chosen is None and pooled.channel_sema.acquire(blocking=False):
                    chosen = pooled
                    pooled.last_used = time.time()
            host_pool.connections[:] = survivors
            return chosen

    def _acquire_pooled_connection(self, host: str, host_pool: _HostPool) -> _PooledConnection:
        """Return a healthy pooled connection with one channel slot reserved."""
        chosen = self._try_reserve_existing(host_pool)
        if chosen is not None:
            with self._metrics_lock:
                self.metrics.reused_connections += 1
            return chosen

        # Create a new connection if under the per-VM cap.
        with host_pool.lock:
            can_create = len(host_pool.connections) < host_pool.max_connections
        if can_create:
            pooled = self._create_and_append(host, host_pool)
            # Brand-new connection: reserve one channel slot.
            if not pooled.channel_sema.acquire(blocking=False):
                # Should not happen on a fresh BoundedSemaphore.
                pooled.channel_sema.acquire(blocking=True)
            return pooled

        # Cap reached: block on the least-loaded healthy connection.
        while True:
            with host_pool.lock:
                if not host_pool.connections:
                    break
                candidates = [p for p in host_pool.connections if self._health_ok(p)]
                if not candidates:
                    # Drop dead ones and recreate outside lock.
                    dead = list(host_pool.connections)
                    host_pool.connections.clear()
                    for d in dead:
                        d.close()
                    with self._metrics_lock:
                        self.metrics.reconnection_count += len(dead)
                    break
                pooled = max(candidates, key=lambda p: _sema_value(p.channel_sema))
            pooled.channel_sema.acquire(blocking=True)
            if self._health_ok(pooled, force=True):
                with self._metrics_lock:
                    self.metrics.reused_connections += 1
                pooled.last_used = time.time()
                return pooled
            # Got a slot on a now-dead connection — discard and retry.
            try:
                pooled.channel_sema.release()
            except ValueError:
                pass
            self._discard_connection(host_pool, pooled, count_reconnect=True)

        pooled = self._create_and_append(host, host_pool)
        if not pooled.channel_sema.acquire(blocking=False):
            pooled.channel_sema.acquire(blocking=True)
        return pooled

    def _host_pool(self, host: str) -> _HostPool:
        with self._hosts_lock:
            pool = self._hosts.get(host)
            if pool is None:
                pool = _HostPool(
                    host, self.max_connections_per_vm, self.max_channels_per_connection)
                self._hosts[host] = pool
                with self._metrics_lock:
                    self.metrics.active_channels_by_host.setdefault(host, 0)
            return pool

    def _track_active(self, host: str, delta: int) -> None:
        with self._metrics_lock:
            cur = self.metrics.active_channels_by_host.get(host, 0) + delta
            self.metrics.active_channels_by_host[host] = max(0, cur)

    def open_exec_channel(self, host: str, command: str, channel_timeout: float):
        """
        Open an exec channel on a pooled connection.

        Acquires bounded channel slots; releases them when the returned
        ManagedChannel is closed or recv_exit_status() completes.
        Does not hold the host pool lock while the remote command runs.
        """
        if self._closed:
            raise RuntimeError("SSHConnectionManager is closed")
        host = str(host)
        host_pool = self._host_pool(host)

        host_pool.total_channel_sema.acquire(blocking=True)
        self._track_active(host, +1)
        total_slot_held = True

        attempts = self.reconnect_attempts + 1
        last_exc = None

        for attempt in range(attempts):
            pooled = None
            channel_slot_held = False
            try:
                pooled = self._acquire_pooled_connection(host, host_pool)
                channel_slot_held = True

                t0 = time.time()
                with pooled.lock:
                    transport = pooled.client.get_transport()
                    if transport is None or not transport.is_active():
                        raise RuntimeError("SSH transport inactive for %s" % host)
                    channel = transport.open_session()
                    channel.settimeout(channel_timeout)
                    channel.exec_command(command)
                with self._metrics_lock:
                    self.metrics.record_channel_latency(time.time() - t0)

                # Capture slot ownership by value so later loop iterations cannot
                # flip the closed-over channel_slot_held flag.
                def make_release(p=pooled):
                    released = {"done": False}

                    def release():
                        if released["done"]:
                            return
                        released["done"] = True
                        try:
                            p.channel_sema.release()
                        except ValueError:
                            pass
                        try:
                            host_pool.total_channel_sema.release()
                        except ValueError:
                            pass
                        self._track_active(host, -1)

                    return release

                # Ownership of both slots transfers to ManagedChannel.
                channel_slot_held = False
                total_slot_held = False
                return ManagedChannel(channel, make_release())
            except Exception as exc:
                last_exc = exc
                with self._metrics_lock:
                    self.metrics.connection_failures += 1
                if channel_slot_held and pooled is not None:
                    try:
                        pooled.channel_sema.release()
                    except ValueError:
                        pass
                    channel_slot_held = False
                    self._discard_connection(host_pool, pooled, count_reconnect=True)
                if attempt >= attempts - 1:
                    break
                # Another reconnect attempt will follow.
                with self._metrics_lock:
                    self.metrics.reconnection_count += 1

        if total_slot_held:
            try:
                host_pool.total_channel_sema.release()
            except ValueError:
                pass
            self._track_active(host, -1)
        if isinstance(last_exc, Exception) and type(last_exc).__name__ == "AuthenticationException":
            raise last_exc
        if paramiko is not None and isinstance(last_exc, paramiko.AuthenticationException):
            raise last_exc
        raise RuntimeError("SSH exec failed for %s: %s" % (host, last_exc)) from last_exc

    def ensure_connected(self, host: str) -> None:
        """Open (or reuse) one healthy connection for host; raise on auth/connect failure."""
        if self._closed:
            raise RuntimeError("SSHConnectionManager is closed")
        host = str(host)
        host_pool = self._host_pool(host)
        pooled = self._acquire_pooled_connection(host, host_pool)
        try:
            if not self._health_ok(pooled, force=True):
                self._discard_connection(host_pool, pooled, count_reconnect=True)
                pooled = self._acquire_pooled_connection(host, host_pool)
        finally:
            try:
                pooled.channel_sema.release()
            except ValueError:
                pass

    def exec_command(self, host: str, command: str, timeout: float):
        """Run a remote command to completion; return (exit_code, stdout, stderr)."""
        managed = self.open_exec_channel(host, command, timeout)
        try:
            chan = managed._channel
            # Read output while command runs; exit status after EOF.
            stdout_chunks = []
            stderr_chunks = []
            while not chan.exit_status_ready():
                if chan.recv_ready():
                    stdout_chunks.append(chan.recv(65535))
                if chan.recv_stderr_ready():
                    stderr_chunks.append(chan.recv_stderr(65535))
                if not chan.recv_ready() and not chan.recv_stderr_ready():
                    time.sleep(0.01)
            while chan.recv_ready():
                stdout_chunks.append(chan.recv(65535))
            while chan.recv_stderr_ready():
                stderr_chunks.append(chan.recv_stderr(65535))
            exit_code = managed.recv_exit_status()
            out = b"".join(stdout_chunks).decode("utf-8", "replace")
            err = b"".join(stderr_chunks).decode("utf-8", "replace")
            return exit_code, out, err
        except Exception:
            try:
                managed.close()
            except Exception:
                pass
            raise

    def close_host(self, host: str) -> None:
        host_pool = None
        with self._hosts_lock:
            host_pool = self._hosts.pop(str(host), None)
        if not host_pool:
            return
        with host_pool.lock:
            for pooled in host_pool.connections:
                pooled.close()
            host_pool.connections.clear()
        with self._metrics_lock:
            self.metrics.active_channels_by_host.pop(str(host), None)

    def close_all(self) -> None:
        self._closed = True
        with self._hosts_lock:
            hosts = list(self._hosts.keys())
        for host in hosts:
            self.close_host(host)

    def metrics_snapshot(self) -> dict:
        with self._metrics_lock:
            return self.metrics.snapshot()

    def connection_count(self, host: str) -> int:
        host_pool = self._hosts.get(str(host))
        if not host_pool:
            return 0
        with host_pool.lock:
            return len(host_pool.connections)
