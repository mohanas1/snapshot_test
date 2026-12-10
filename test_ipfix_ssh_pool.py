#!/usr/bin/env python3
"""Tests for reusable Paramiko SSH connection pooling."""

import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor, as_completed
from unittest import mock

import ipfix_live as live
from ipfix_ssh_pool import ManagedSSHHandle, SSHConnectionManager


class FakeChannel(object):
    def __init__(self, exit_status=0, stdout=b"", stderr=b"", hang=False):
        self._exit_status = exit_status
        self._stdout = stdout
        self._stderr = stderr
        self._ready = not hang
        self.closed = False
        self.exec_commands = []

    def settimeout(self, _timeout):
        return None

    def exec_command(self, command):
        self.exec_commands.append(command)

    def exit_status_ready(self):
        return self._ready

    def recv_exit_status(self):
        self._ready = True
        return self._exit_status

    def recv_ready(self):
        return bool(self._stdout)

    def recv_stderr_ready(self):
        return bool(self._stderr)

    def recv(self, n):
        data, self._stdout = self._stdout[:n], self._stdout[n:]
        return data

    def recv_stderr(self, n):
        data, self._stderr = self._stderr[:n], self._stderr[n:]
        return data

    def close(self):
        self.closed = True


class FakeTransport(object):
    def __init__(self):
        self.active = True
        self.channels = []
        self.open_calls = 0
        self._fail_open = False

    def is_active(self):
        return self.active

    def send_ignore(self):
        if not self.active:
            raise OSError("transport dead")

    def open_session(self):
        self.open_calls += 1
        if self._fail_open:
            raise OSError("open_session failed")
        ch = FakeChannel(exit_status=0, stdout=b"ok\n")
        self.channels.append(ch)
        return ch


class FakeClient(object):
    instances = []

    def __init__(self, host):
        self.host = host
        self._transport = FakeTransport()
        self.closed = False
        FakeClient.instances.append(self)

    def get_transport(self):
        return None if self.closed else self._transport

    def close(self):
        self.closed = True
        self._transport.active = False

    def exec_command(self, command, timeout=None):
        # Legacy path for old-behavior comparison tests.
        ch = self._transport.open_session()
        ch.exec_command(command)

        class _File(object):
            def __init__(self, channel, data=b"ok\n"):
                self.channel = channel
                self._data = data

            def read(self):
                return self._data

        return None, _File(ch), _File(ch, b"")


def _factory(host):
    return FakeClient(host)


class SSHPoolReuseTests(unittest.TestCase):
    def setUp(self):
        FakeClient.instances = []
        self.mgr = SSHConnectionManager(
            username="root",
            password="x",
            connect_timeout=5,
            max_connections_per_vm=1,
            max_channels_per_connection=4,
            reconnect_attempts=2,
            health_check_interval_sec=60.0,
            connect_factory=_factory,
        )

    def tearDown(self):
        self.mgr.close_all()

    def test_reuses_single_connection_for_repeated_exec(self):
        handle = self.mgr.get_handle("10.0.0.1")
        for _ in range(5):
            code, out, _ = live.run(handle, "true", timeout=5)
            self.assertEqual(code, 0)
            self.assertIn("ok", out)
        snap = self.mgr.metrics_snapshot()
        self.assertEqual(snap["new_connections"], 1)
        self.assertGreaterEqual(snap["reused_connections"], 4)
        self.assertEqual(snap["channel_create_count"], 5)
        self.assertEqual(len(FakeClient.instances), 1)

    def test_old_vs_new_connection_behavior(self):
        """Legacy path opens via CLIENT_LOCKS; pool path reuses one TCP client."""
        # Legacy: each connect() would create a new FakeClient in production;
        # here compare metrics shape for pooled reuse vs raw client exec count.
        raw = FakeClient("10.0.0.2")
        live.CLIENT_LOCKS[raw] = threading.Lock()
        try:
            for _ in range(3):
                live.run(raw, "echo legacy", timeout=5)
            legacy_opens = raw._transport.open_calls
        finally:
            live.CLIENT_LOCKS.pop(raw, None)

        handle = self.mgr.get_handle("10.0.0.3")
        for _ in range(3):
            live.run(handle, "echo pooled", timeout=5)
        snap = self.mgr.metrics_snapshot()

        self.assertEqual(legacy_opens, 3)
        self.assertEqual(snap["new_connections"], 1)
        self.assertEqual(snap["channel_create_count"], 3)
        self.assertEqual(self.mgr.connection_count("10.0.0.3"), 1)

    def test_concurrent_ops_same_vm(self):
        handle = self.mgr.get_handle("10.0.0.4")
        errors = []
        barrier = threading.Barrier(8)

        def worker():
            try:
                barrier.wait(timeout=5)
                code, _, _ = live.run(handle, "echo concurrent", timeout=5)
                if code != 0:
                    errors.append("bad code %s" % code)
            except Exception as exc:
                errors.append(str(exc))

        threads = [threading.Thread(target=worker) for _ in range(8)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=10)
        self.assertEqual(errors, [])
        snap = self.mgr.metrics_snapshot()
        self.assertEqual(snap["new_connections"], 1)
        self.assertEqual(snap["channel_create_count"], 8)
        self.assertEqual(snap["total_active_channels"], 0)

    def test_broken_transport_recovery(self):
        handle = self.mgr.get_handle("10.0.0.5")
        live.run(handle, "true", timeout=5)
        self.assertEqual(self.mgr.metrics_snapshot()["new_connections"], 1)

        # Kill the transport under the pooled client.
        pooled_client = FakeClient.instances[0]
        pooled_client._transport.active = False

        code, _, _ = live.run(handle, "true", timeout=5)
        self.assertEqual(code, 0)
        snap = self.mgr.metrics_snapshot()
        self.assertGreaterEqual(snap["new_connections"], 2)
        self.assertGreaterEqual(snap["reconnection_count"], 1)

    def test_fifty_thread_execution(self):
        handle = self.mgr.get_handle("10.0.0.6")
        # Allow enough channel concurrency for 50 threads across 2 conns × 8 channels.
        self.mgr.close_all()
        FakeClient.instances = []
        self.mgr = SSHConnectionManager(
            username="root",
            password="x",
            max_connections_per_vm=2,
            max_channels_per_connection=8,
            reconnect_attempts=2,
            health_check_interval_sec=60.0,
            connect_factory=_factory,
        )
        handle = self.mgr.get_handle("10.0.0.6")

        def one(_i):
            return live.run(handle, "echo t", timeout=5)

        with ThreadPoolExecutor(max_workers=50) as pool:
            futures = [pool.submit(one, i) for i in range(50)]
            results = [f.result(timeout=30) for f in as_completed(futures)]
        self.assertEqual(len(results), 50)
        self.assertTrue(all(r[0] == 0 for r in results))
        snap = self.mgr.metrics_snapshot()
        self.assertLessEqual(snap["new_connections"], 2)
        self.assertEqual(snap["channel_create_count"], 50)
        self.assertEqual(snap["total_active_channels"], 0)
        self.assertLessEqual(self.mgr.connection_count("10.0.0.6"), 2)

    def test_channel_bound_respected(self):
        self.mgr.close_all()
        FakeClient.instances = []
        self.mgr = SSHConnectionManager(
            username="root",
            password="x",
            max_connections_per_vm=1,
            max_channels_per_connection=2,
            reconnect_attempts=1,
            health_check_interval_sec=60.0,
            connect_factory=_factory,
        )
        handle = self.mgr.get_handle("10.0.0.7")
        # Hold two long-lived channels; a third open should block until release.
        ch1 = live._open_exec_channel(handle, "sleep1", 5)
        ch2 = live._open_exec_channel(handle, "sleep2", 5)
        entered = threading.Event()
        done = threading.Event()

        def third():
            entered.set()
            live._open_exec_channel(handle, "sleep3", 5).close()
            done.set()

        t = threading.Thread(target=third)
        t.start()
        self.assertTrue(entered.wait(2))
        time.sleep(0.1)
        self.assertFalse(done.is_set())
        ch1.close()
        ch2.close()
        self.assertTrue(done.wait(2))
        t.join(timeout=2)

    def test_close_all_cleans_up(self):
        handle = self.mgr.get_handle("10.0.0.8")
        live.run(handle, "true", timeout=5)
        self.mgr.close_all()
        self.assertEqual(self.mgr.connection_count("10.0.0.8"), 0)
        with self.assertRaises(RuntimeError):
            live.run(handle, "true", timeout=5)

    def test_open_channel_does_not_hold_pool_lock_during_wait(self):
        """Ensure wait_pid-style wait happens outside host_pool.lock."""
        handle = self.mgr.get_handle("10.0.0.9")
        # Patch open_session to return a slow-to-ready channel.
        client = None

        def factory(host):
            nonlocal client
            client = FakeClient(host)
            slow = FakeChannel(hang=True)
            client._transport.open_session = lambda: slow
            return client

        self.mgr.close_all()
        FakeClient.instances = []
        self.mgr = SSHConnectionManager(
            username="root",
            password="x",
            max_connections_per_vm=1,
            max_channels_per_connection=4,
            connect_factory=factory,
        )
        handle = self.mgr.get_handle("10.0.0.9")
        ch = live._open_exec_channel(handle, "wait", 5)
        host_pool = self.mgr._hosts["10.0.0.9"]
        # Pool lock must be free while channel is in flight.
        self.assertTrue(host_pool.lock.acquire(blocking=False))
        host_pool.lock.release()
        # Unblock and finish.
        ch._channel._ready = True
        self.assertEqual(ch.recv_exit_status(), 0)


class ManagedHandleRoutingTests(unittest.TestCase):
    def test_isinstance_routing(self):
        mgr = SSHConnectionManager(
            username="root", password="x", connect_factory=_factory)
        try:
            handle = mgr.get_handle("10.1.1.1")
            self.assertIsInstance(handle, ManagedSSHHandle)
            with mock.patch.object(mgr, "exec_command", return_value=(0, "x", "")) as ex:
                live.run(handle, "cmd", timeout=3)
                ex.assert_called_once_with("10.1.1.1", "cmd", 3)
        finally:
            mgr.close_all()


if __name__ == "__main__":
    unittest.main()
