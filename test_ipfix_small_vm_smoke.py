#!/usr/bin/env python3
"""
Temporary small-VM smoke test for SSH live traffic after start/ready fixes.

Uses a tiny IP list (default: first 4 from a selected list) with low
thread/rate settings. Skips when guests are unreachable.
"""

from __future__ import print_function

import os
import subprocess
import sys
import tempfile
import unittest


ROOT = os.path.dirname(os.path.abspath(__file__))
DEFAULT_SOURCE_LIST = os.path.join(
    ROOT, "data", "ipfix_vm_lists",
    "selected_e6fbe27593894d5ea70e23ac71bd1d66.txt")
IPFIX_LIVE = os.path.join(ROOT, "ipfix_live.py")


def _first_n_ips(path, n=4):
    with open(path) as handle:
        tokens = handle.read().replace(",", " ").split()
    ips = []
    seen = set()
    for token in tokens:
        if token in seen:
            continue
        # Prefer lab guest subnets used by prior successful runs; skip odd
        # management/other ranges that often time out in smoke.
        if not token.startswith("10.124."):
            continue
        seen.add(token)
        ips.append(token)
        if len(ips) >= n:
            break
    return ips


class SmallVmSmokeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        src = os.environ.get("IPFIX_SMOKE_IP_FILE", DEFAULT_SOURCE_LIST)
        if not os.path.isfile(src):
            raise unittest.SkipTest("no IP list at %s" % src)
        cls.ips = _first_n_ips(src, int(os.environ.get("IPFIX_SMOKE_VM_COUNT", "4")))
        if len(cls.ips) < 2:
            raise unittest.SkipTest("need at least 2 IPs")
        cls.password = os.environ.get("VM_SSH_PASSWORD", "nutanix/4u")
        cls.user = os.environ.get("VM_SSH_USER", "root")

    def test_small_vm_tcp_udp_smoke(self):
        with tempfile.NamedTemporaryFile(
                mode="w", suffix="_small_vms.txt", delete=False,
                dir=os.path.join(ROOT, "data", "ipfix_vm_lists")) as handle:
            handle.write(" ".join(self.ips) + "\n")
            ip_file = handle.name
        self.addCleanup(lambda: os.path.exists(ip_file) and os.unlink(ip_file))

        cmd = [
            sys.executable, IPFIX_LIVE,
            "--ip-file", ip_file,
            "--proto", "both",
            "--ports", "5201,123",
            "--parallel-mode", "spread",
            "--parallel",
            "--pattern", "1:1",
            "--duration", "0",
            "--timeout", "15",
            "--ssh-user", self.user,
            "--ssh-password", self.password,
            "--thread-count", "4",
            "--rate", "2",
            "--loop-count", "1",
            "--ssh-max-connections-per-vm", "2",
            "--ssh-max-channels-per-connection", "4",
        ]
        print("Running:", " ".join(cmd[:8]), "... (--ssh-password ***)")
        print("VMs:", ", ".join(self.ips))
        proc = subprocess.run(
            cmd, cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
            universal_newlines=True, timeout=300)
        out = proc.stdout or ""
        # Persist for local debugging.
        log_path = os.path.join(ROOT, "logs", "runs", "temp_small_vm_smoke.log")
        try:
            os.makedirs(os.path.dirname(log_path), exist_ok=True)
            with open(log_path, "w") as logf:
                logf.write(out)
        except OSError:
            pass

        if proc.returncode != 0:
            # Soft-skip when the lab is down; fail hard on logic regressions
            # when at least one VM connected and flows were attempted.
            connected = "python=" in out or "agent=ready" in out
            if not connected:
                raise unittest.SkipTest(
                    "no VMs reachable (exit=%s). Tail:\n%s" % (
                        proc.returncode, "\n".join(out.splitlines()[-40:])))
            self.fail(
                "ipfix_live failed (exit=%s). Tail:\n%s" % (
                    proc.returncode, "\n".join(out.splitlines()[-60:])))

        # Prefer real starts over mere submits.
        if "[RATE]" in out:
            self.assertRegex(
                out,
                r"actual_start=[1-9]|starts=[1-9]|finished=True|TIMING .* listener=[1-9]",
                msg="expected at least one actual flow start under rate control")
        else:
            self.assertIn("TIMING", out)


if __name__ == "__main__":
    unittest.main(verbosity=2)
