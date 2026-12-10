"""
Real flow executors for the benchmark harness.

AgentFlowExecutor drives guest agents via the controller AgentPool API.
Submissions are tracked separately from actual traffic starts.
"""

from __future__ import annotations

import time
from typing import Any, Dict, Optional, Protocol, Sequence

from ipfix_controller import AgentPool, AgentUnavailableError, create_agent_pool
from ipfix_controller.agent_client import AgentClientError
from ipfix_controller.backend_metrics import BackendMetrics


class FlowExecutor(Protocol):
    def run_flow(
        self,
        src_ip: str,
        dst_ip: str,
        proto: str,
        port: int,
        duration_sec: int,
        payload_mode: str,
        payload_min: int,
        payload_max: int,
        sport: int = 0,
    ) -> dict:
        ...

    def close(self) -> None:
        ...


class AgentFlowExecutor:
    """Execute one listen+send pair through persistent guest agents."""

    def __init__(
        self,
        token: str,
        url_map: Dict[str, str],
        timeout: float = 20.0,
        agent_comm: str = "asyncio",
        metrics: Optional[BackendMetrics] = None,
    ):
        self.metrics = metrics or BackendMetrics(backend="bench-agent")
        self.pool = create_agent_pool(
            comm=agent_comm,
            token=token,
            timeout=timeout,
            url_map=url_map,
            metrics=self.metrics,
        )
        self.timeout = float(timeout)

    def health_all(self, ips: Sequence[str]) -> tuple:
        return self.pool.refresh_availability(ips)

    def run_flow(
        self,
        src_ip: str,
        dst_ip: str,
        proto: str,
        port: int,
        duration_sec: int,
        payload_mode: str,
        payload_min: int,
        payload_max: int,
        sport: int = 0,
    ) -> dict:
        pool = self.pool
        metrics = self.metrics
        timeout_sec = float(max(duration_sec, 0) + max(10.0, self.timeout))
        listen_id = AgentPool.new_job_id("listen")
        send_id = AgentPool.new_job_id("send")
        flow_start_recorded = False
        result: Dict[str, Any] = {
            "src": src_ip,
            "dst": dst_ip,
            "proto": proto.upper(),
            "port": port,
            "src_port": None,
            "duration": duration_sec,
            "finished": False,
            "error": "",
            "client_log": "",
            "server_log": "",
            "execution_backend": "agent",
            "lifecycle": {
                "listen_submitted": False,
                "listen_accepted": False,
                "send_submitted": False,
                "send_accepted": False,
                "flow_started": False,
                "flow_completed": False,
                "flow_failed": False,
            },
            "_bench_started_at": None,
            "_bench_finished_at": None,
        }
        try:
            listen_body = {
                "job_id": listen_id,
                "role": "listen",
                "proto": proto,
                "port": int(port),
                "duration_sec": 0,
                "payload_mode": payload_mode,
                "payload_min": int(payload_min),
                "payload_max": int(payload_max),
                "timeout_sec": timeout_sec,
                "bind_ip": "0.0.0.0",
            }
            listen_job, _c, _lat = pool.submit_job(dst_ip, listen_body)
            result["lifecycle"]["listen_submitted"] = True
            if str(listen_job.get("state", "")).upper() in (
                    "CREATED", "ACCEPTED", "RUNNING", "COMPLETED"):
                result["lifecycle"]["listen_accepted"] = True

            listen_job = pool.wait_job(
                dst_ip, listen_id,
                ("RUNNING", "COMPLETED", "FAILED", "TIMED_OUT", "CANCELLED"),
                timeout_sec=min(15.0, timeout_sec))
            if str(listen_job.get("state", "")).upper() not in ("RUNNING", "COMPLETED"):
                raise RuntimeError("listen not ready: %s" % listen_job.get("state"))

            send_body = {
                "job_id": send_id,
                "role": "send",
                "proto": proto,
                "port": int(port),
                "peer_ip": dst_ip,
                "duration_sec": int(duration_sec),
                "payload_mode": payload_mode,
                "payload_min": int(payload_min),
                "payload_max": int(payload_max),
                "timeout_sec": timeout_sec,
                "sport": int(sport or 0),
                "bind_ip": "0.0.0.0",
            }
            send_job, _c, _lat = pool.submit_job(src_ip, send_body)
            result["lifecycle"]["send_submitted"] = True
            if str(send_job.get("state", "")).upper() in (
                    "CREATED", "ACCEPTED", "RUNNING", "COMPLETED"):
                result["lifecycle"]["send_accepted"] = True

            send_job = pool.wait_job(
                src_ip, send_id,
                ("RUNNING", "COMPLETED", "FAILED", "TIMED_OUT", "CANCELLED"),
                timeout_sec=min(15.0, timeout_sec))
            state = str(send_job.get("state", "")).upper()
            if state in ("RUNNING", "COMPLETED"):
                result["lifecycle"]["flow_started"] = True
                flow_start_recorded = True
                result["_bench_started_at"] = time.time()
                metrics.record_flow_started()

            send_job = pool.wait_job(
                src_ip, send_id,
                ("COMPLETED", "FAILED", "TIMED_OUT", "CANCELLED"),
                timeout_sec=timeout_sec)
            try:
                listen_job = pool.wait_job(
                    dst_ip, listen_id,
                    ("COMPLETED", "FAILED", "TIMED_OUT", "CANCELLED"),
                    timeout_sec=min(10.0, timeout_sec))
            except Exception:
                listen_job = pool.get_job(dst_ip, listen_id)

            send_state = str(send_job.get("state", "")).upper()
            listen_state = str((listen_job or {}).get("state", "")).upper()
            send_result = send_job.get("result") or {}
            listen_result = (listen_job or {}).get("result") or {}
            result["src_port"] = send_result.get("src_port")
            result["bytes_sent"] = send_result.get("bytes_sent")
            result["packets_sent"] = send_result.get("packets_sent")
            result["bytes_received"] = listen_result.get("bytes_received")
            result["packets_received"] = listen_result.get("packets_received")
            result["client_log"] = (
                "agent_send state=%s bytes_sent=%s packets_sent=%s" % (
                    send_state, send_result.get("bytes_sent"),
                    send_result.get("packets_sent")))
            result["server_log"] = (
                "agent_listen state=%s bytes_received=%s packets_received=%s" % (
                    listen_state, listen_result.get("bytes_received"),
                    listen_result.get("packets_received")))

            if send_state == "COMPLETED":
                result["finished"] = True
                result["lifecycle"]["flow_completed"] = True
                metrics.record_flow_completed()
            else:
                result["error"] = "send job %s" % send_state
                result["lifecycle"]["flow_failed"] = True
                metrics.record_flow_failed()
        except (AgentUnavailableError, AgentClientError, Exception) as exc:
            result["error"] = str(exc)
            result["lifecycle"]["flow_failed"] = True
            if not result["lifecycle"].get("flow_completed"):
                metrics.record_flow_failed()
        finally:
            result["_bench_finished_at"] = time.time()
            for ip, jid in ((dst_ip, listen_id), (src_ip, send_id)):
                try:
                    st = pool.get_job(ip, jid)
                    if str(st.get("state", "")).upper() not in (
                            "COMPLETED", "FAILED", "CANCELLED", "TIMED_OUT"):
                        pool.cancel_job(ip, jid)
                except Exception:
                    pass
            # Ensure started flag consistency if COMPLETED without earlier RUNNING observe
            if (not flow_start_recorded and result.get("finished")
                    and not result.get("error")):
                result["lifecycle"]["flow_started"] = True
        return result

    def close(self) -> None:
        try:
            self.pool.close_all()
        except Exception:
            pass
