"""Strict job parameter validation — no shell / arbitrary command fields."""

from __future__ import annotations

import ipaddress
import re
from typing import Any, Dict, Tuple

from .models import JobSpec

_JOB_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")

ALLOWED_FIELDS = frozenset({
    "job_id",
    "role",
    "proto",
    "port",
    "duration_sec",
    "payload_mode",
    "payload_min",
    "payload_max",
    "peer_ip",
    "bind_ip",
    "sport",
    "timeout_sec",
})


class ValidationError(ValueError):
    pass


def _require_str(data: Dict[str, Any], key: str) -> str:
    if key not in data:
        raise ValidationError("missing field: %s" % key)
    val = data[key]
    if not isinstance(val, str) or not val:
        raise ValidationError("%s must be a non-empty string" % key)
    return val


def _optional_str(data: Dict[str, Any], key: str, default: str) -> str:
    if key not in data or data[key] is None:
        return default
    val = data[key]
    if not isinstance(val, str) or not val:
        raise ValidationError("%s must be a non-empty string" % key)
    return val


def _int_field(data: Dict[str, Any], key: str, default: int, lo: int, hi: int) -> int:
    if key not in data or data[key] is None:
        return default
    val = data[key]
    if isinstance(val, bool) or not isinstance(val, (int, float)):
        raise ValidationError("%s must be an integer" % key)
    ival = int(val)
    if ival != val and isinstance(val, float):
        raise ValidationError("%s must be an integer" % key)
    if not lo <= ival <= hi:
        raise ValidationError("%s must be between %s and %s" % (key, lo, hi))
    return ival


def _float_field(data: Dict[str, Any], key: str, default: float, lo: float, hi: float) -> float:
    if key not in data or data[key] is None:
        return default
    val = data[key]
    if isinstance(val, bool) or not isinstance(val, (int, float)):
        raise ValidationError("%s must be a number" % key)
    fval = float(val)
    if not lo <= fval <= hi:
        raise ValidationError("%s must be between %s and %s" % (key, lo, hi))
    return fval


def _parse_ipv4(value: str, field_name: str, allow_unspecified: bool = False) -> str:
    try:
        addr = ipaddress.IPv4Address(value)
    except Exception as exc:
        raise ValidationError("%s must be a valid IPv4 address" % field_name) from exc
    if not allow_unspecified and str(addr) == "0.0.0.0":
        raise ValidationError("%s must not be 0.0.0.0" % field_name)
    return str(addr)


def validate_job_payload(data: Any, default_timeout_sec: float = 120.0) -> JobSpec:
    """Validate and return a JobSpec. Rejects unknown fields."""
    if not isinstance(data, dict):
        raise ValidationError("body must be a JSON object")

    unknown = set(data.keys()) - ALLOWED_FIELDS
    if unknown:
        raise ValidationError("unknown fields: %s" % ", ".join(sorted(unknown)))

    job_id = _require_str(data, "job_id")
    if not _JOB_ID_RE.match(job_id):
        raise ValidationError("job_id has invalid characters or length")

    role = _require_str(data, "role").lower()
    if role not in ("listen", "send"):
        raise ValidationError("role must be listen or send")

    proto = _require_str(data, "proto").lower()
    if proto not in ("tcp", "udp"):
        raise ValidationError("proto must be tcp or udp")

    port = _int_field(data, "port", default=-1, lo=1, hi=65535)
    if "port" not in data:
        raise ValidationError("missing field: port")

    duration_sec = _int_field(data, "duration_sec", default=0, lo=0, hi=600)
    payload_mode = _optional_str(data, "payload_mode", "fixed").lower()
    if payload_mode not in ("fixed", "random"):
        raise ValidationError("payload_mode must be fixed or random")

    payload_min = _int_field(data, "payload_min", default=64, lo=1, hi=1048576)
    payload_max = _int_field(data, "payload_max", default=payload_min, lo=1, hi=1048576)
    if payload_min > payload_max:
        raise ValidationError("payload_min must be <= payload_max")

    bind_ip = _optional_str(data, "bind_ip", "0.0.0.0")
    bind_ip = _parse_ipv4(bind_ip, "bind_ip", allow_unspecified=True)

    sport = _int_field(data, "sport", default=0, lo=0, hi=65535)
    timeout_sec = _float_field(
        data, "timeout_sec", default=float(default_timeout_sec), lo=0.1, hi=3600.0)

    peer_ip = None
    if role == "send":
        peer_ip = _require_str(data, "peer_ip")
        peer_ip = _parse_ipv4(peer_ip, "peer_ip", allow_unspecified=False)
    elif "peer_ip" in data and data["peer_ip"] is not None:
        # Allow optional peer for listen (ignored) only if valid when present.
        peer_ip = _parse_ipv4(str(data["peer_ip"]), "peer_ip", allow_unspecified=False)

    return JobSpec(
        job_id=job_id,
        role=role,
        proto=proto,
        port=port,
        duration_sec=duration_sec,
        payload_mode=payload_mode,
        payload_min=payload_min,
        payload_max=payload_max,
        peer_ip=peer_ip,
        bind_ip=bind_ip,
        sport=sport,
        timeout_sec=timeout_sec,
    )


def specs_equivalent(a: JobSpec, b: JobSpec) -> bool:
    return a.fingerprint() == b.fingerprint()
