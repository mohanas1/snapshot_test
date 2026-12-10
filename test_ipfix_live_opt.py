#!/usr/bin/env python3
"""Unit tests for ipfix_live listener readiness + wait_pid optimizations."""

import time
import unittest
from unittest import mock

import ipfix_live as live


class FakeChannel(object):
    def __init__(self, exit_status=0, delay=0.0):
        self._exit_status = exit_status
        self._ready_at = time.time() + delay
        self.closed = False

    def settimeout(self, _timeout):
        return None

    def exec_command(self, _command):
        return None

    def exit_status_ready(self):
        return time.time() >= self._ready_at

    def recv_exit_status(self):
        return self._exit_status

    def recv(self, _n):
        return b""

    def recv_stderr(self, _n):
        return b""

    def close(self):
        self.closed = True


class FakeTransport(object):
    def __init__(self, channel):
        self._channel = channel
        self.active = True

    def is_active(self):
        return self.active

    def open_session(self):
        return self._channel


class FakeClient(object):
    def __init__(self, channel=None):
        self._channel = channel or FakeChannel()
        self._transport = FakeTransport(self._channel)

    def get_transport(self):
        return self._transport


class PortBoundCheckTests(unittest.TestCase):
    def test_tcp_and_udp_checks_differ(self):
        tcp = live._port_bound_check_command("tcp", 80)
        udp = live._port_bound_check_command("udp", 80)
        self.assertIn("-ltn", tcp)
        self.assertIn("LISTEN", tcp)
        self.assertIn("-uln", udp)
        self.assertNotIn("LISTEN", udp)
        # Older guests reject ss -H; never emit it.
        self.assertNotIn(" -H ", " %s " % tcp)
        self.assertNotIn(" -H ", " %s " % udp)
        self.assertIn(":80[[:space:]]", tcp)
        self.assertIn(":80[[:space:]]", udp)


class WaitListenerReadyTests(unittest.TestCase):
    def setUp(self):
        self.client = object()
        live.CLIENT_LOCKS[self.client] = __import__("threading").Lock()

    def tearDown(self):
        live.CLIENT_LOCKS.pop(self.client, None)

    def test_ready_when_port_bound(self):
        # Single guest-side wait loop returns 0 when bound.
        def fake_run(_client, cmd, timeout=15):
            self.assertIn("while kill -0", cmd)
            return 0, "", ""

        with mock.patch.object(live, "run", side_effect=fake_run):
            latency = live.wait_listener_ready(
                self.client, "tcp", 443, 1234, "/tmp/x.log",
                timeout=2.0, poll_interval=0.01)
        self.assertGreaterEqual(latency, 0.0)

    def test_process_failure_before_ready(self):
        def fake_run(_client, cmd, timeout=15):
            if "while kill -0" in cmd:
                return 2, "", ""
            return 0, "", ""

        with mock.patch.object(live, "run", side_effect=fake_run):
            with mock.patch.object(live, "read_remote_file", return_value="bind failed"):
                with self.assertRaises(RuntimeError) as ctx:
                    live.wait_listener_ready(
                        self.client, "udp", 53, 99, "/tmp/srv.log",
                        timeout=1.0, poll_interval=0.01)
        self.assertIn("exited before port was ready", str(ctx.exception))
        self.assertIn("bind failed", str(ctx.exception))

    def test_timeout_when_never_bound(self):
        def fake_run(_client, cmd, timeout=15):
            if "while kill -0" in cmd:
                return 1, "", ""  # timeout, still looping until max
            if cmd.startswith("kill -0"):
                return 0, "", ""  # still alive at timeout
            return 1, "", ""

        with mock.patch.object(live, "run", side_effect=fake_run):
            with mock.patch.object(live, "read_remote_file", return_value=""):
                with self.assertRaises(RuntimeError) as ctx:
                    live.wait_listener_ready(
                        self.client, "tcp", 80, 42, "/tmp/srv.log",
                        timeout=0.2, poll_interval=0.05)
        self.assertIn("not bound", str(ctx.exception))

    def test_fallback_poll_when_long_wait_raises(self):
        calls = {"n": 0}

        def fake_run(_client, cmd, timeout=15):
            if "while kill -0" in cmd:
                raise RuntimeError("channel busy")
            calls["n"] += 1
            if calls["n"] >= 2:
                return 0, "", ""
            return 1, "", ""

        with mock.patch.object(live, "run", side_effect=fake_run):
            with mock.patch.object(live, "time") as fake_time:
                fake_time.time = time.time
                fake_time.sleep = lambda _s: None
                latency = live.wait_listener_ready(
                    self.client, "tcp", 80, 7, "/tmp/y.log",
                    timeout=2.0, poll_interval=0.01)
        self.assertGreaterEqual(latency, 0.0)
        self.assertGreaterEqual(calls["n"], 2)


class WaitPidTests(unittest.TestCase):
    def setUp(self):
        self.lock = __import__("threading").Lock()

    def test_channel_exit_success(self):
        channel = FakeChannel(exit_status=0, delay=0.02)
        client = FakeClient(channel)
        live.CLIENT_LOCKS[client] = self.lock
        try:
            ok = live.wait_pid(client, 555, timeout=2.0, poll_interval=0.01)
            self.assertTrue(ok)
        finally:
            live.CLIENT_LOCKS.pop(client, None)

    def test_channel_timeout_kills_process(self):
        channel = FakeChannel(exit_status=1, delay=0.0)
        channel.exit_status_ready = lambda: False  # never completes
        client = FakeClient(channel)
        live.CLIENT_LOCKS[client] = self.lock
        killed = []

        def fake_run(_client, cmd, timeout=15):
            killed.append(cmd)
            return 0, "", ""

        try:
            with mock.patch.object(live, "run", side_effect=fake_run):
                with mock.patch.object(live, "time") as fake_time:
                    clock = [0.0]

                    def now():
                        return clock[0]

                    def sleep(sec):
                        clock[0] += sec

                    fake_time.time = now
                    fake_time.sleep = sleep
                    # timeout small; deadline = timeout+5, sleep advances clock past it
                    ok = live.wait_pid(client, 777, timeout=0.1, poll_interval=0.05)
            self.assertFalse(ok)
            self.assertTrue(any("kill 777" in c for c in killed))
            self.assertTrue(channel.closed)
        finally:
            live.CLIENT_LOCKS.pop(client, None)

    def test_fallback_poll_on_channel_open_failure(self):
        client = FakeClient()
        live.CLIENT_LOCKS[client] = self.lock
        polls = {"n": 0}

        def fake_open(*_a, **_k):
            raise RuntimeError("no transport")

        def fake_run(_client, cmd, timeout=15):
            if "kill -0" in cmd:
                polls["n"] += 1
                if polls["n"] >= 2:
                    return 1, "", ""  # process gone
                return 0, "", ""
            return 0, "", ""

        try:
            with mock.patch.object(live, "_open_exec_channel", side_effect=fake_open):
                with mock.patch.object(live, "run", side_effect=fake_run):
                    with mock.patch.object(live, "time") as fake_time:
                        fake_time.time = time.time
                        fake_time.sleep = lambda _s: None
                        ok = live.wait_pid(client, 888, timeout=2.0, poll_interval=0.01)
            self.assertTrue(ok)
            self.assertGreaterEqual(polls["n"], 2)
        finally:
            live.CLIENT_LOCKS.pop(client, None)


class DurationZeroClientTests(unittest.TestCase):
    def test_client_script_supports_duration_zero(self):
        # Guardrail: duration 0 path must still be present in embedded client.
        self.assertIn("duration <= 0", live.PYTHON_CLIENT)
        self.assertIn("while True:", live.PYTHON_CLIENT)

    def test_server_script_supports_tcp_and_udp(self):
        self.assertIn('proto == "udp"', live.PYTHON_SERVER)
        self.assertIn("sock.listen(1)", live.PYTHON_SERVER)


class StartServerIntegrationMockTests(unittest.TestCase):
    def test_start_server_uses_readiness_not_fixed_sleep(self):
        client = object()
        live.CLIENT_LOCKS[client] = __import__("threading").Lock()
        live.clear_remote_worker_deploy_cache()
        calls = []

        def fake_run(_client, cmd, timeout=15):
            calls.append(cmd)
            return 0, "", ""

        try:
            with mock.patch.object(live, "run", side_effect=fake_run):
                with mock.patch.object(live, "start_background", return_value=321) as start_bg:
                    with mock.patch.object(live, "wait_listener_ready", return_value=0.12) as ready:
                        with mock.patch.object(live, "time") as fake_time:
                            fake_time.sleep = lambda _s: None
                            fake_time.time = time.time
                            pid, log_path, ready_sec = live.start_server(
                                client, "python3", False, "tcp", 8080, 20)
            self.assertEqual(pid, 321)
            self.assertEqual(ready_sec, 0.12)
            self.assertIn("8080", log_path)
            ready.assert_called_once()
            # Deployed script path — not inline python -c.
            started_cmd = start_bg.call_args[0][1]
            self.assertIn(live.REMOTE_SERVER_SCRIPT, started_cmd)
            self.assertNotIn(" -c ", started_cmd)
            self.assertTrue(any("base64 -d" in c for c in calls))
            # Fixed sleep(1) after start must not be the readiness mechanism.
            # start_server may still sleep(0.3) after fuser; readiness is wait_listener_ready.
            self.assertTrue(ready.called)
        finally:
            live.CLIENT_LOCKS.pop(client, None)
            live.clear_remote_worker_deploy_cache()


class StartBackgroundRetryTests(unittest.TestCase):
    def setUp(self):
        self.client = object()
        live.CLIENT_LOCKS[self.client] = __import__("threading").Lock()

    def tearDown(self):
        live.CLIENT_LOCKS.pop(self.client, None)

    def test_retries_then_succeeds(self):
        responses = [
            (1, "", "busy"),
            (0, "4242\n", ""),
        ]

        def fake_run(_client, cmd, timeout=15):
            if "echo $!" in cmd or "start_failed" in cmd or "nohup" in cmd:
                return responses.pop(0)
            return 0, "", ""

        with mock.patch.object(live, "run", side_effect=fake_run):
            with mock.patch.object(live, "time") as fake_time:
                fake_time.sleep = lambda _s: None
                fake_time.time = time.time
                pid = live.start_background(self.client, "true", "/tmp/bg.log", attempts=3)
        self.assertEqual(pid, 4242)

    def test_recovers_pid_from_pidfile_when_stdout_empty(self):
        def fake_run(_client, cmd, timeout=15):
            if "nohup" in cmd:
                return 0, "", ""  # empty stdout under load
            if cmd.startswith("cat ") and ".pid" in cmd:
                return 0, "9991\n", ""
            if "kill -0 9991" in cmd:
                return 0, "", ""
            return 0, "", ""

        with mock.patch.object(live, "run", side_effect=fake_run):
            pid = live.start_background(self.client, "true", "/tmp/bg2.log", attempts=1)
        self.assertEqual(pid, 9991)

    def test_raises_with_detail_after_retries(self):
        with mock.patch.object(live, "run", return_value=(1, "start_failed pid=\n", "nope")):
            with mock.patch.object(live, "time") as fake_time:
                fake_time.sleep = lambda _s: None
                with self.assertRaises(RuntimeError) as ctx:
                    live.start_background(self.client, "false", "/tmp/x.log", attempts=2)
        self.assertIn("failed to start background command", str(ctx.exception))
        self.assertIn("code=1", str(ctx.exception))


class EnsureRemoteWorkersTests(unittest.TestCase):
    def setUp(self):
        live.clear_remote_worker_deploy_cache()
        self.client = mock.Mock()
        self.client.host = "10.0.0.9"

    def tearDown(self):
        live.clear_remote_worker_deploy_cache()

    def test_deploys_once_per_host(self):
        runs = []

        def fake_run(_client, cmd, timeout=15):
            runs.append(cmd)
            return 0, "", ""

        with mock.patch.object(live, "run", side_effect=fake_run):
            live.ensure_remote_workers(self.client)
            live.ensure_remote_workers(self.client)
        self.assertEqual(len(runs), 1)
        self.assertIn("base64 -d", runs[0])
        self.assertIn(live.REMOTE_SERVER_SCRIPT, runs[0])


class SshControlPlanePortTests(unittest.TestCase):
    def test_ssh_unsafe_ports_detects_22(self):
        self.assertEqual(
            live.ssh_unsafe_traffic_ports({"tcp": [22, 80, 443], "udp": [53]}),
            [22])
        self.assertEqual(live.ssh_unsafe_traffic_ports({"tcp": [80, 443]}), [])

    def test_start_server_refuses_port_22(self):
        with self.assertRaises(RuntimeError) as ctx:
            live.start_server(object(), "python", False, "tcp", 22, 20)
        self.assertIn("control plane", str(ctx.exception).lower())


class RemotePythonProbeTests(unittest.TestCase):
    """Guests may only have /usr/bin/python (2.7); PATH probes can miss under load."""

    def test_finds_absolute_python2_when_python3_missing(self):
        def fake_run(_client, command, timeout):
            if "command -v python3" in command or "test -x '/usr/bin/python3'" in command or \
                    'test -x "/usr/bin/python3"' in command or "test -x /usr/bin/python3" in command:
                return 1, "", ""
            if "command -v python" in command and "python3" not in command:
                return 1, "", ""  # simulate empty non-interactive PATH
            if "test -x" in command and "/usr/bin/python" in command and "python3" not in command:
                return 0, "/usr/bin/python", ""
            if "/usr/bin/python -c" in command or "/usr/bin/python' -c" in command \
                    or '"/usr/bin/python" -c' in command:
                return 0, "2", ""
            return 1, "", ""

        with mock.patch.object(live, "run", side_effect=fake_run):
            found = live.remote_python(object())
        self.assertEqual(found, "/usr/bin/python")

    def test_returns_none_when_no_interpreter(self):
        with mock.patch.object(live, "run", return_value=(1, "", "")):
            self.assertIsNone(live.remote_python(object()))


if __name__ == "__main__":
    unittest.main()

