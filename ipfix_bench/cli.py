#!/usr/bin/env python3
"""
CLI for the IPFIX performance benchmarking framework.

Examples:
  # Full matrix against guest agents (10/30/60 min × rates 5..100)
  python3 -m ipfix_bench --vm-ips 10.0.0.1,10.0.0.2 --agent-token "$TOKEN" \\
      --execution-backend agent

  # Smoke / CI (short wall, real local traffic when --local-agents)
  python3 -m ipfix_bench --smoke --local-agents

  # Profile A only, custom walls
  python3 -m ipfix_bench --profiles A --rates 5,10,20 --walls 60,300 \\
      --vm-ips ... --agent-token ...
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import socket
import sys
import threading
from typing import Dict, List, Sequence

from ipfix_agent.config import AgentConfig
from ipfix_agent.job_manager import JobManager
from ipfix_agent.server import create_server

from .executor import AgentFlowExecutor
from .profiles import (
    DEFAULT_RUN_DURATIONS_SEC,
    DEFAULT_TARGET_RATES,
    PROFILE_A,
    PROFILE_B,
    PROFILE_C,
    BenchProfile,
    build_run_matrix,
    smoke_matrix,
)
from .report import write_outputs
from .runner import BenchmarkRunner


def _parse_csv_floats(text: str) -> List[float]:
    return [float(x.strip()) for x in text.split(",") if x.strip()]


def _parse_csv_ints(text: str) -> List[int]:
    return [int(float(x.strip())) for x in text.split(",") if x.strip()]


def _free_port() -> int:
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


def _start_local_agents(token: str, count: int = 2):
    agents = []
    url_map: Dict[str, str] = {}
    ips = []
    for i in range(count):
        port = _free_port()
        cfg = AgentConfig(
            bind_host="127.0.0.1",
            bind_port=port,
            auth_token=token,
            require_auth=True,
            max_workers=16,
            max_queue_size=256,
            default_job_timeout_sec=30,
            heartbeat_interval_sec=0.5,
            log_json=False,
            log_level="WARNING",
        )
        mgr = JobManager(cfg)
        mgr.start()
        httpd = create_server(cfg, manager=mgr)
        thread = threading.Thread(target=httpd.serve_forever, daemon=True)
        thread.start()
        # 127.0.0.0/8 is loopback — peer_ip must be reachable for real traffic.
        ip = "127.0.0.%d" % (i + 1)
        ips.append(ip)
        url_map[ip] = "http://127.0.0.1:%s" % port
        agents.append((cfg, mgr, httpd))
    return ips, url_map, agents


def _stop_local_agents(agents) -> None:
    for _cfg, mgr, httpd in agents:
        try:
            httpd.shutdown()
        except Exception:
            pass
        try:
            mgr.shutdown(wait_timeout=5)
        except Exception:
            pass
        try:
            httpd.server_close()
        except Exception:
            pass


def _select_profiles(names: Sequence[str]) -> List[BenchProfile]:
    selected: List[BenchProfile] = []
    wanted = {n.strip().upper() for n in names if n.strip()}
    if not wanted or "ALL" in wanted:
        return list(PROFILE_A) + list(PROFILE_B) + list(PROFILE_C)
    if "A" in wanted:
        selected.extend(PROFILE_A)
    if "B" in wanted:
        selected.extend(PROFILE_B)
    if "C" in wanted:
        selected.extend(PROFILE_C)
    # Allow specific ids
    all_profiles = list(PROFILE_A) + list(PROFILE_B) + list(PROFILE_C)
    by_id = {p.profile_id.upper(): p for p in all_profiles}
    for w in wanted:
        if w in by_id and by_id[w] not in selected:
            selected.append(by_id[w])
    if not selected:
        raise SystemExit("No profiles matched %r (use A,B,C or profile ids)" % names)
    return selected


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description="IPFIX traffic generator performance benchmark framework")
    p.add_argument("--vm-ips", default="",
                   help="Comma-separated guest IPs (agent endpoints)")
    p.add_argument("--agent-token", default=os.environ.get("IPFIX_AGENT_TOKEN", ""),
                   help="Bearer token for guest agents")
    p.add_argument("--agent-port", type=int,
                   default=int(os.environ.get("IPFIX_AGENT_PORT", "8743")))
    p.add_argument("--agent-url-map", default="",
                   help="Optional JSON file mapping VM IP -> agent base URL")
    p.add_argument("--agent-comm", choices=("asyncio", "threads"), default="asyncio")
    p.add_argument("--profiles", default="ALL",
                   help="Comma list: A,B,C and/or profile ids (A_tcp, B_concurrent, …)")
    p.add_argument("--rates", default=",".join(str(x) for x in DEFAULT_TARGET_RATES),
                   help="Target flow-start rates (flows/sec)")
    p.add_argument("--walls", default=",".join(str(x) for x in DEFAULT_RUN_DURATIONS_SEC),
                   help="Run wall durations in seconds (default 600,1800,3600)")
    p.add_argument("--concurrency", type=int, default=None,
                   help="Override Profile B concurrency / worker slots")
    p.add_argument("--flow-duration", type=int, default=None,
                   help="Override per-flow duration seconds")
    p.add_argument("--payload-bytes", type=int, default=None,
                   help="Override payload size (Profile C / all)")
    p.add_argument("--thread-count", type=int, default=64)
    p.add_argument("--per-vm-concurrency", type=int, default=4)
    p.add_argument("--sample-interval", type=float, default=1.0,
                   help="Host metric sample interval seconds")
    p.add_argument("--out-dir", default=os.path.join("logs", "bench"),
                   help="Output directory for CSV/JSON/summary")
    p.add_argument("--smoke", action="store_true",
                   help="Tiny matrix (short wall, rate=5) for validation")
    p.add_argument("--local-agents", action="store_true",
                   help="Spin up in-process agents on localhost (lab/CI)")
    p.add_argument("--local-agent-count", type=int, default=2)
    p.add_argument("-v", "--verbose", action="store_true")
    return p


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )

    local_agents = []
    url_map: Dict[str, str] = {}
    vm_ips: List[str] = []

    try:
        if args.local_agents or (args.smoke and not args.vm_ips):
            token = args.agent_token or "bench-local-token"
            vm_ips, url_map, local_agents = _start_local_agents(
                token, count=max(2, args.local_agent_count))
            args.agent_token = token
            logging.info("local agents: %s", url_map)
        else:
            if not args.vm_ips:
                sys.exit("Pass --vm-ips or --local-agents")
            if not args.agent_token:
                sys.exit("Pass --agent-token (or set $IPFIX_AGENT_TOKEN)")
            vm_ips = [x.strip() for x in args.vm_ips.split(",") if x.strip()]
            if len(vm_ips) < 2:
                sys.exit("Need at least 2 VM IPs for guest-to-guest flows")
            if args.agent_url_map:
                with open(args.agent_url_map, "r", encoding="utf-8") as fh:
                    loaded = json.load(fh)
                if not isinstance(loaded, dict):
                    sys.exit("--agent-url-map must be a JSON object")
                url_map = {str(k): str(v) for k, v in loaded.items()}
            else:
                url_map = {
                    ip: "http://%s:%s" % (ip, args.agent_port) for ip in vm_ips
                }

        if args.smoke:
            configs = smoke_matrix(wall_sec=3.0)
        else:
            profiles = _select_profiles(args.profiles.split(","))
            configs = build_run_matrix(
                profiles=profiles,
                target_rates=_parse_csv_floats(args.rates),
                run_durations_sec=_parse_csv_floats(args.walls),
                concurrency=args.concurrency,
                flow_duration_sec=args.flow_duration,
                payload_bytes=args.payload_bytes,
                thread_count=args.thread_count,
                per_vm_concurrency=args.per_vm_concurrency,
            )

        executor = AgentFlowExecutor(
            token=args.agent_token,
            url_map=url_map,
            timeout=20.0,
            agent_comm=args.agent_comm,
        )
        try:
            total, healthy = executor.health_all(vm_ips)
            logging.info("agent health: %s/%s", healthy, total)
            if healthy < 2:
                sys.exit("Need at least 2 healthy agents; got %s/%s" % (healthy, total))

            runner = BenchmarkRunner(
                executor=executor,
                vm_ips=vm_ips,
                sample_interval_sec=args.sample_interval,
                local_unique_ports=bool(local_agents),
            )
            reports = runner.run_many(configs)
        finally:
            executor.close()

        paths = write_outputs(
            reports,
            out_dir=args.out_dir,
            meta={
                "vm_ips": vm_ips,
                "local_agents": bool(local_agents),
                "smoke": bool(args.smoke),
                "agent_comm": args.agent_comm,
                "config_count": len(configs),
            },
        )
        print("Wrote:")
        for k, v in paths.items():
            print("  %s: %s" % (k, v))
        summary = reports and True
        return 0 if summary else 1
    finally:
        if local_agents:
            _stop_local_agents(local_agents)


if __name__ == "__main__":
    sys.exit(main())
