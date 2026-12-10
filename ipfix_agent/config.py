"""Agent configuration loading (JSON; no third-party deps)."""

from __future__ import annotations

import json
import os
from copy import deepcopy
from dataclasses import asdict, dataclass, field
from typing import Any, Dict, Optional


DEFAULT_CONFIG_PATHS = (
    os.environ.get("IPFIX_AGENT_CONFIG", ""),
    "/etc/ipfix-agent/config.json",
    os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "config", "ipfix-agent.json"),
)


@dataclass
class AgentConfig:
    bind_host: str = "0.0.0.0"
    bind_port: int = 8743
    auth_token: str = ""
    require_auth: bool = True
    max_queue_size: int = 128
    max_workers: int = 8
    default_job_timeout_sec: float = 120.0
    job_retention_sec: float = 3600.0
    heartbeat_interval_sec: float = 2.0
    log_level: str = "INFO"
    log_json: bool = True
    log_file: str = ""
    # Optional: restrict listen bind addresses (empty = allow validated bind_ip)
    allowed_bind_ips: list = field(default_factory=list)

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


def _merge(base: Dict[str, Any], overlay: Dict[str, Any]) -> Dict[str, Any]:
    out = deepcopy(base)
    for key, value in overlay.items():
        if key in out:
            out[key] = value
    return out


def load_config(path: Optional[str] = None) -> AgentConfig:
    cfg = AgentConfig()
    data: Dict[str, Any] = {}

    candidates = []
    if path:
        candidates.append(path)
    candidates.extend([p for p in DEFAULT_CONFIG_PATHS if p])

    for candidate in candidates:
        candidate = os.path.abspath(candidate)
        if os.path.isfile(candidate):
            with open(candidate, "r", encoding="utf-8") as fh:
                loaded = json.load(fh)
            if not isinstance(loaded, dict):
                raise ValueError("config root must be a JSON object: %s" % candidate)
            data = _merge(cfg.to_dict(), loaded)
            break
    else:
        data = cfg.to_dict()

    # Environment overrides for secrets / bind
    if os.environ.get("IPFIX_AGENT_TOKEN"):
        data["auth_token"] = os.environ["IPFIX_AGENT_TOKEN"]
    if os.environ.get("IPFIX_AGENT_BIND_HOST"):
        data["bind_host"] = os.environ["IPFIX_AGENT_BIND_HOST"]
    if os.environ.get("IPFIX_AGENT_BIND_PORT"):
        data["bind_port"] = int(os.environ["IPFIX_AGENT_BIND_PORT"])
    if os.environ.get("IPFIX_AGENT_REQUIRE_AUTH"):
        data["require_auth"] = os.environ["IPFIX_AGENT_REQUIRE_AUTH"].lower() in (
            "1", "true", "yes", "on")

    return AgentConfig(
        bind_host=str(data.get("bind_host", cfg.bind_host)),
        bind_port=int(data.get("bind_port", cfg.bind_port)),
        auth_token=str(data.get("auth_token", "") or ""),
        require_auth=bool(data.get("require_auth", True)),
        max_queue_size=max(1, int(data.get("max_queue_size", cfg.max_queue_size))),
        max_workers=max(1, int(data.get("max_workers", cfg.max_workers))),
        default_job_timeout_sec=float(
            data.get("default_job_timeout_sec", cfg.default_job_timeout_sec)),
        job_retention_sec=float(data.get("job_retention_sec", cfg.job_retention_sec)),
        heartbeat_interval_sec=float(
            data.get("heartbeat_interval_sec", cfg.heartbeat_interval_sec)),
        log_level=str(data.get("log_level", cfg.log_level)).upper(),
        log_json=bool(data.get("log_json", True)),
        log_file=str(data.get("log_file", "") or ""),
        allowed_bind_ips=list(data.get("allowed_bind_ips") or []),
    )
